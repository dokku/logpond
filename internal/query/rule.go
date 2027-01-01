package query

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A rule says whether a compiled WHERE fragment can match any row of a
// sealed file, from the file's column statistics (#305). The compiler
// records one beside every predicate it writes, so a rule describes
// exactly the SQL it came with. It is three-valued: a file is ruled out
// only when no row can match; anything the rule cannot decide is
// unknown, a nil *rule, which never rules a file out.
type rule struct {
	kind ruleKind
	// col is the stored column the node tests.
	col string
	op  Op // ranges: OpGt, OpGte, OpLt, OpLte
	s   string
	us  int64 // time nodes: microseconds since the epoch
	f   float64
	b   bool
	// isNull: a null test's IS NULL (true) or IS NOT NULL (false).
	isNull bool
	kids   []*rule
}

type ruleKind uint8

const (
	ruleAnd ruleKind = iota + 1
	ruleOr
	ruleFalse
	ruleNull      // col IS [NOT] NULL
	ruleStrEq     // col = s
	ruleStrEqCI   // LOWER(col) = LOWER(s), s ASCII lowercase
	ruleStrRange  // col op s
	ruleTimeEq    // CAST(col AS TIMESTAMPTZ) = us
	ruleTimeRange // col op us
	ruleDoubleEq  // col = f
	ruleDoubleRange
	ruleBoolEq // col = b
)

var falseRule = &rule{kind: ruleFalse}

// ruleAndOf is the AND of rules: ruled out when any is. Unknown parts
// are dropped; with none left it is unknown.
func ruleAndOf(rs ...*rule) *rule {
	var kids []*rule
	for _, r := range rs {
		if r != nil {
			kids = append(kids, r)
		}
	}
	switch len(kids) {
	case 0:
		return nil
	case 1:
		return kids[0]
	}
	return &rule{kind: ruleAnd, kids: kids}
}

// ruleOrOf is the OR of rules: ruled out when every one is, so one
// unknown part makes it unknown.
func ruleOrOf(rs ...*rule) *rule {
	if len(rs) == 0 {
		return nil
	}
	for _, r := range rs {
		if r == nil {
			return nil
		}
	}
	if len(rs) == 1 {
		return rs[0]
	}
	return &rule{kind: ruleOr, kids: rs}
}

// minTimeRuleUs is the earliest bound a time node is decided for from a
// string value: before 1970 Go's floor and DuckDB's cast need not agree.
const minTimeRuleUs = 0

// ruleTimeValue parses v as the rule does: RFC 3339 as Go reads it,
// except that a comma before the fraction of a second, which Go accepts
// and DuckDB rejects, is not decided.
func ruleTimeValue(v string) (time.Time, bool) {
	if strings.Contains(v, ",") {
		return time.Time{}, false
	}
	return parseTimeValue(v)
}

// timeStringRule is the node for CAST(col AS TIMESTAMPTZ) op v with v a
// string DuckDB casts: v parsed as RFC 3339 and floored to the
// microsecond, as DuckDB drops the digits past it. A value Go does not
// parse, one DuckDB may not (see ruleTimeValue), or one before 1970, is
// unknown.
func timeStringRule(op Op, v string) *rule {
	t, ok := ruleTimeValue(v)
	if !ok {
		return nil
	}
	us := t.Truncate(time.Microsecond).UnixMicro()
	if us < minTimeRuleUs {
		return nil
	}
	if op == OpEq {
		return &rule{kind: ruleTimeEq, col: colTimestamp, us: us}
	}
	return &rule{kind: ruleTimeRange, col: colTimestamp, op: op, us: us}
}

// timeBoundRule is the node for "timestamp" op t with t a time.Time
// argument, which the driver binds as t.UnixMicro().
func timeBoundRule(op Op, t time.Time) *rule {
	return &rule{kind: ruleTimeRange, col: colTimestamp, op: op, us: t.UnixMicro()}
}

// timeCmp is `"timestamp" op ?` with t bound, and its rule.
func timeCmp(op Op, t time.Time) Compiled {
	return Compiled{SQL: `"timestamp" ` + sqlRangeOp(op) + ` ?`, Args: []any{t}, rule: timeBoundRule(op, t)}
}

// timeSpan is a request's time range: from and to, both inclusive.
func timeSpan(from, to time.Time) Compiled {
	return Compiled{
		SQL:  `"timestamp" >= ? AND "timestamp" <= ?`,
		Args: []any{from, to},
		rule: ruleAndOf(timeBoundRule(OpGte, from), timeBoundRule(OpLte, to)),
	}
}

// CanRuleOut reports whether some file's statistics could rule c out,
// so a caller that reads them only for that can skip reading them.
func (c Compiled) CanRuleOut() bool {
	return c.SQL != "" && !c.noSkip && c.rule != nil
}

// RuledOut reports whether no row of a file with statistics fs can
// match c. Unsure is false.
func (c Compiled) RuledOut(fs *FileStats) bool {
	if fs == nil || c.SQL == "" || c.noSkip {
		return false
	}
	return c.rule.ruledOut(fs)
}

func (r *rule) ruledOut(fs *FileStats) bool {
	if r == nil {
		return false
	}
	switch r.kind {
	case ruleAnd:
		for _, k := range r.kids {
			if k.ruledOut(fs) {
				return true
			}
		}
		return false
	case ruleOr:
		for _, k := range r.kids {
			if !k.ruledOut(fs) {
				return false
			}
		}
		return len(r.kids) > 0
	case ruleFalse:
		return true
	}
	cs, ok := fs.Columns[r.col]
	if !ok {
		// A column the file does not have, or whose statistics were not
		// kept: the statement decides (R3.2).
		return false
	}
	if r.kind == ruleNull {
		if !cs.NullsKnown {
			return false
		}
		if r.isNull {
			return cs.Nulls == 0
		}
		return cs.Nulls == cs.Rows
	}
	switch r.kind {
	case ruleStrEq, ruleStrEqCI, ruleStrRange:
		if cs.Kind != KindString || !cs.StatsOK {
			return false
		}
		if !cs.HasMinMax {
			// Every value is NULL: no comparison holds.
			return true
		}
		switch r.kind {
		case ruleStrEq:
			return r.s < cs.MinStr || r.s > cs.MaxStr
		case ruleStrEqCI:
			if cs.MaxStr < strings.ToUpper(r.s) {
				return true
			}
			return !strings.ContainsAny(r.s, "ik") && cs.MinStr > r.s
		}
		return rangeOut(r.op, strings.Compare(cs.MinStr, r.s), strings.Compare(cs.MaxStr, r.s))
	case ruleTimeEq, ruleTimeRange:
		if cs.Kind != KindTime || !cs.StatsOK {
			return false
		}
		if !cs.HasMinMax {
			return true
		}
		if r.kind == ruleTimeEq {
			return r.us < cs.MinUs || r.us > cs.MaxUs
		}
		return rangeOut(r.op, cmpInt(cs.MinUs, r.us), cmpInt(cs.MaxUs, r.us))
	case ruleDoubleEq, ruleDoubleRange:
		if cs.Kind != KindDouble || !cs.StatsOK || !trustedNumbers[fs.CreatedBy] || math.IsNaN(r.f) {
			return false
		}
		if !cs.HasMinMax {
			return true
		}
		if r.kind == ruleDoubleEq {
			return r.f < cs.MinF || r.f > cs.MaxF
		}
		return rangeOut(r.op, cmpFloat(cs.MinF, r.f), cmpFloat(cs.MaxF, r.f))
	case ruleBoolEq:
		if cs.Kind != KindBool || !cs.StatsOK {
			return false
		}
		if !cs.HasMinMax {
			return true
		}
		if r.b {
			return !cs.MaxB
		}
		return cs.MinB
	}
	return false
}

// rangeOut decides col op v from the sign of min - v and max - v.
func rangeOut(op Op, minCmp, maxCmp int) bool {
	switch op {
	case OpGt:
		return maxCmp <= 0
	case OpGte:
		return maxCmp < 0
	case OpLt:
		return minCmp >= 0
	case OpLte:
		return minCmp > 0
	}
	return false
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// DuckDBCreatedBy is the writer string of every Parquet file Logpond
// seals, with the DuckDB its bindings pin (v2.0.1).
const DuckDBCreatedBy = "DuckDB version v2.0.1 (build 8d78114e90)"

// trustedNumbers are the writers whose number statistics are trusted:
// the DuckDB versions Logpond has sealed with. None writes min/max for a
// chunk holding NaN, and promotion stores no NaN (#305). An upgrade adds
// its version and keeps the others, or the files sealed before it lose
// their skipping (#449), and each has a file in testdata that goes through
// the rule's tests.
var trustedNumbers = map[string]bool{
	"DuckDB version v1.4.1 (build b390a7c376)": true,
	"DuckDB version v1.5.6 (build 069cc9f9b5)": true,
	DuckDBCreatedBy: true,
}

// ColumnKind is the type a column's statistics are read as.
type ColumnKind uint8

const (
	KindOther ColumnKind = iota
	KindString
	KindTime
	KindDouble
	KindBool
)

// ColumnStats is one column's statistics, merged over a file's row
// groups.
type ColumnStats struct {
	Kind ColumnKind
	Rows int64
	// Nulls is the null count, known only when every row group has one.
	Nulls      int64
	NullsKnown bool
	// StatsOK: every row group with a non-null value has min and max,
	// exact for strings. HasMinMax: some group has a non-null value.
	StatsOK, HasMinMax bool
	MinStr, MaxStr     string
	MinUs, MaxUs       int64
	MinF, MaxF         float64
	MinB, MaxB         bool
}

// FileStats is what a sealed file's footer says about its values.
type FileStats struct {
	CreatedBy string
	Columns   map[string]ColumnStats
}

// statsStringMax bounds a footer's kept string statistics, and
// statsValueMax one value; past either a column keeps none.
const (
	statsStringMax = 2048
	statsValueMax  = 256
)

// statsColumn reports whether a rule can use column name's statistics.
func statsColumn(name string) bool {
	switch name {
	case colTimestamp, "service", "level", "host", "source":
		return true
	}
	return strings.HasPrefix(name, AttributePrefix)
}

// allNullGroup is a row group whose every row is NULL in the column: no
// min or max, and a null count equal to its rows.
const allNullGroup = `(stats_min_value IS NULL AND stats_max_value IS NULL AND coalesce(stats_null_count = row_group_num_rows, false))`

// fileStatsAggs is the per-column aggregate over parquet_metadata's
// rows, grouped by column_id. A group whose min and max are NULL
// with every row NULL is all-null: it adds to the null count and
// nothing to min/max. Any other group without both is missing them.
// The typed aggregates read only the groups of their physical type, the
// only kind they are used for: a CASE, which DuckDB evaluates on the
// selected rows only, so the casts don't run on the string columns'
// statistics (a FILTER clause still casts every row).
const fileStatsAggs = `sum(row_group_num_rows)::BIGINT,
	sum(stats_null_count)::BIGINT, bool_and(stats_null_count IS NOT NULL),
	count_if(NOT ` + allNullGroup + `),
	count_if(NOT ` + allNullGroup + `
		AND (stats_min_value IS NULL OR stats_max_value IS NULL)),
	count_if(NOT ` + allNullGroup + `
		AND NOT (coalesce(min_is_exact, false) AND coalesce(max_is_exact, false))),
	min(type), max(type),
	min(stats_min_value), max(stats_max_value),
	epoch_us(min(CASE WHEN type = 'INT64' THEN TRY_CAST(stats_min_value AS TIMESTAMPTZ) END)),
	epoch_us(max(CASE WHEN type = 'INT64' THEN TRY_CAST(stats_max_value AS TIMESTAMPTZ) END)),
	count_if(CASE WHEN type = 'INT64' THEN stats_min_value IS NOT NULL AND TRY_CAST(stats_min_value AS TIMESTAMPTZ) IS NULL
		OR stats_max_value IS NOT NULL AND TRY_CAST(stats_max_value AS TIMESTAMPTZ) IS NULL ELSE false END),
	min(CASE WHEN type = 'DOUBLE' THEN TRY_CAST(stats_min_value AS DOUBLE) END),
	max(CASE WHEN type = 'DOUBLE' THEN TRY_CAST(stats_max_value AS DOUBLE) END),
	count_if(CASE WHEN type = 'DOUBLE' THEN stats_min_value IS NOT NULL AND TRY_CAST(stats_min_value AS DOUBLE) IS NULL
		OR stats_max_value IS NOT NULL AND TRY_CAST(stats_max_value AS DOUBLE) IS NULL ELSE false END),
	bool_and(CASE WHEN type = 'BOOLEAN' THEN TRY_CAST(stats_min_value AS BOOLEAN) END),
	bool_or(CASE WHEN type = 'BOOLEAN' THEN TRY_CAST(stats_max_value AS BOOLEAN) END),
	count_if(CASE WHEN type = 'BOOLEAN' THEN stats_min_value IS NOT NULL AND TRY_CAST(stats_min_value AS BOOLEAN) IS NULL
		OR stats_max_value IS NOT NULL AND TRY_CAST(stats_max_value AS BOOLEAN) IS NULL ELSE false END)`

// fileStatsRow is one column's scanned aggregate.
type fileStatsRow struct {
	rows, nulls              sql.NullInt64
	nullsKnown               sql.NullBool
	valued, missing, inexact int64
	typeMin, typeMax         sql.NullString
	minStr, maxStr           sql.NullString
	minUs, maxUs             sql.NullInt64
	timeBad                  int64
	minF, maxF               sql.NullFloat64
	doubleBad                int64
	minB, maxB               sql.NullBool
	boolBad                  int64
}

func (r *fileStatsRow) dest() []any {
	return []any{&r.rows, &r.nulls, &r.nullsKnown, &r.valued, &r.missing, &r.inexact,
		&r.typeMin, &r.typeMax, &r.minStr, &r.maxStr, &r.minUs, &r.maxUs, &r.timeBad,
		&r.minF, &r.maxF, &r.doubleBad, &r.minB, &r.maxB, &r.boolBad}
}

// nanosTypes are the types DuckDB gives a timestamp stored in
// nanoseconds, without a zone and with one.
var nanosTypes = map[string]bool{"TIMESTAMP_NS": true, "TIMESTAMPTZ_NS": true}

// MicrosSQL is the "timestamp" column, of DuckDB type typ, floored to the
// microsecond, or "" for one that needs no cut. Every statement reads a
// nanosecond column through it: since DuckDB 2.0 a cast to TIMESTAMPTZ
// rounds, while the text of the file's statistics is still floored, so
// that a rule from them could leave out a row the statement matches
// (#453).
func MicrosSQL(typ string) string {
	if !nanosTypes[typ] {
		return ""
	}
	return duckdb.FloorNanosSQL
}

// columnKind is the kind of a column of DuckDB type duckType stored as
// Parquet physical type physical. A timestamp is decided only when
// stored as INT64 (never INT96, which DuckDB also reads as TIMESTAMP).
func columnKind(duckType, physical string) ColumnKind {
	switch {
	case physical == "BYTE_ARRAY" && duckType == "VARCHAR":
		return KindString
	case physical == "INT64" && (duckType == "TIMESTAMP WITH TIME ZONE" || duckType == "TIMESTAMP" ||
		duckType == "TIMESTAMP_MS" || nanosTypes[duckType]):
		return KindTime
	case physical == "DOUBLE" && duckType == "DOUBLE":
		return KindDouble
	case physical == "BOOLEAN" && duckType == "BOOLEAN":
		return KindBool
	}
	return KindOther
}

// statsBuilder merges scanned aggregates into a FileStats.
type statsBuilder struct {
	fs       *FileStats
	types    map[string]string
	strBytes int
	strs     map[string]fileStatsRow
}

func newStatsBuilder(types map[string]string) *statsBuilder {
	return &statsBuilder{fs: &FileStats{Columns: map[string]ColumnStats{}}, types: types, strs: map[string]fileStatsRow{}}
}

// addLeaves takes the statistics of the file's leaves, whose columns are
// columns (leafColumns). A leaf that is a part of its column says nothing
// of it, and neither does a list's.
func (b *statsBuilder) addLeaves(columns []string, leaves []fileStatsRow) {
	for i, name := range columns {
		if !holdsOthers(b.types[name]) {
			b.add(name, leaves[i])
		}
	}
}

func (b *statsBuilder) add(name string, r fileStatsRow) {
	if !statsColumn(name) {
		return
	}
	duckType, ok := b.types[name]
	if !ok || !r.typeMin.Valid || r.typeMin.String != r.typeMax.String {
		return
	}
	cs := ColumnStats{Kind: columnKind(duckType, r.typeMin.String), Rows: r.rows.Int64}
	if r.nullsKnown.Valid && r.nullsKnown.Bool && r.nulls.Valid {
		cs.Nulls, cs.NullsKnown = r.nulls.Int64, true
	}
	// A group counts as all-null only with a known null count; without
	// one it is counted as valued, and its missing min/max as missing.
	cs.HasMinMax = r.valued > 0
	ok = r.missing == 0
	switch cs.Kind {
	case KindString:
		if r.inexact > 0 {
			ok = false
		}
		if cs.HasMinMax {
			if !r.minStr.Valid || !r.maxStr.Valid || len(r.minStr.String) > statsValueMax || len(r.maxStr.String) > statsValueMax {
				ok = false
			}
		}
		if ok && cs.HasMinMax {
			// Kept at the end, core columns first, under the footer's cap.
			cs.StatsOK = true
			b.fs.Columns[name] = cs
			b.strs[name] = r
			return
		}
	case KindTime:
		if r.timeBad > 0 || (cs.HasMinMax && (!r.minUs.Valid || !r.maxUs.Valid)) {
			ok = false
		}
		// Before 1970 nothing is decided, as with minTimeRuleUs.
		if cs.HasMinMax && r.minUs.Int64 < 0 {
			ok = false
		}
		cs.MinUs, cs.MaxUs = r.minUs.Int64, r.maxUs.Int64
	case KindDouble:
		if r.doubleBad > 0 || (cs.HasMinMax && (!r.minF.Valid || !r.maxF.Valid)) {
			ok = false
		}
		cs.MinF, cs.MaxF = r.minF.Float64, r.maxF.Float64
	case KindBool:
		if r.boolBad > 0 || (cs.HasMinMax && (!r.minB.Valid || !r.maxB.Valid)) {
			ok = false
		}
		cs.MinB, cs.MaxB = r.minB.Bool, r.maxB.Bool
	default:
		ok = false
	}
	cs.StatsOK = ok
	b.fs.Columns[name] = cs
}

// done keeps string min/max under statsStringMax, core columns first,
// then promoted columns by name; a column past the cap keeps its null
// count only.
func (b *statsBuilder) done(createdBy string) *FileStats {
	names := make([]string, 0, len(b.strs))
	for n := range b.strs {
		names = append(names, n)
	}
	sortStatsNames(names)
	for _, n := range names {
		r := b.strs[n]
		cs := b.fs.Columns[n]
		size := len(r.minStr.String) + len(r.maxStr.String)
		if b.strBytes+size > statsStringMax {
			cs.StatsOK = false
		} else {
			b.strBytes += size
			cs.MinStr, cs.MaxStr = r.minStr.String, r.maxStr.String
		}
		b.fs.Columns[n] = cs
	}
	b.fs.CreatedBy = createdBy
	return b.fs
}

func sortStatsNames(names []string) {
	rank := func(n string) int {
		if strings.HasPrefix(n, AttributePrefix) {
			return 1
		}
		return 0
	}
	for i := 1; i < len(names); i++ {
		for j := i; j > 0; j-- {
			a, b := names[j-1], names[j]
			if rank(a) < rank(b) || (rank(a) == rank(b) && a <= b) {
				break
			}
			names[j-1], names[j] = b, a
		}
	}
}

// hasDouble reports whether any column the rule can use is a DOUBLE.
func hasDouble(types map[string]string) bool {
	for name, t := range types {
		if t == "DOUBLE" && statsColumn(name) {
			return true
		}
	}
	return false
}

// Queryer is a *sql.DB or *sql.Conn.
type Queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// readCreatedBy reads the file's writer, only needed for number
// statistics.
func readCreatedBy(ctx context.Context, db Queryer, src string) (string, error) {
	var by sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT created_by FROM parquet_file_metadata('"+src+"')").Scan(&by); err != nil {
		return "", fmt.Errorf("reading segment writer: %w", err)
	}
	return by.String, nil
}

// ReadFileStats reads the statistics of the Parquet file at path, whose
// columns are columns (all of DESCRIBE's, in order), on db. logpond
// read uses it; the executor reads the same aggregate with its footer.
func ReadFileStats(ctx context.Context, db Queryer, path string, columns []FileColumn) (*FileStats, error) {
	src := escapeSingleQuotes(path)
	rows, err := db.QueryContext(ctx, "SELECT path_in_schema, "+fileStatsAggs+" FROM parquet_metadata('"+src+"') GROUP BY path_in_schema, column_id ORDER BY column_id")
	if err != nil {
		return nil, fmt.Errorf("reading segment statistics: %w", err)
	}
	defer rows.Close()
	var paths []string
	var leaves []fileStatsRow
	for rows.Next() {
		var name string
		var r fileStatsRow
		if err := rows.Scan(append([]any{&name}, r.dest()...)...); err != nil {
			return nil, fmt.Errorf("scanning segment statistics: %w", err)
		}
		paths, leaves = append(paths, name), append(leaves, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	of, err := leafColumns(ctx, db, src, columns, paths)
	if err != nil {
		return nil, err
	}
	types := columnTypes(columns)
	b := newStatsBuilder(types)
	b.addLeaves(of, leaves)
	createdBy := ""
	if hasDouble(types) {
		if createdBy, err = readCreatedBy(ctx, db, src); err != nil {
			return nil, err
		}
	}
	return b.done(createdBy), nil
}

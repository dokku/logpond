package query

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// ruleFixture is a sealed-like file of 6,144 rows in three row groups:
// timestamps from 10:00:00 a second apart, service api/web/worker,
// level info/warn, host NULL in the first group, and promoted columns
// of each type, one of them all NULL.
type ruleFixture struct {
	t        *testing.T
	ctx      context.Context
	db       *duckdb.Connection
	path     string
	f        *footer
	promoted promote.Snapshot
}

var rulePromoted = promote.NewSnapshot([]promote.Field{
	{Name: "attributes.n", Type: promote.TypeNumber},
	{Name: "attributes.b", Type: promote.TypeBool},
	{Name: "attributes.s", Type: promote.TypeString},
	{Name: "attributes.z", Type: promote.TypeString},
})

func newRuleFixture(t *testing.T) *ruleFixture { return ruleFixtureOf(t, "") }

// olderRuleVersions are the DuckDB versions of earlier releases: 1.4.1
// before #449, and 1.5.6 before #453.
var olderRuleVersions = []string{"1.4.1", "1.5.6"}

// olderRuleFixture is the same file as an older DuckDB wrote it.
func olderRuleFixture(t *testing.T, version string) *ruleFixture {
	return ruleFixtureOf(t, "testdata/rule-duckdb-"+version+".parquet")
}

// ruleFixtureOf is the fixture in the file at path, or in a new one.
func ruleFixtureOf(t *testing.T, path string) *ruleFixture {
	t.Helper()
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if path == "" {
		path = filepath.Join(t.TempDir(), "seg.parquet")
		writeRuleFixture(t, db, path)
	}
	f, err := readFooter(ctx, db.DB(), path)
	if err != nil {
		t.Fatal(err)
	}
	if f.rowGroups != 3 {
		t.Fatalf("fixture has %d row groups, want 3", f.rowGroups)
	}
	return &ruleFixture{t: t, ctx: ctx, db: db, path: path, f: f, promoted: rulePromoted}
}

func writeRuleFixture(t *testing.T, db *duckdb.Connection, path string) {
	t.Helper()
	q := `COPY (SELECT TIMESTAMPTZ '2026-05-12 10:00:00+00' + to_seconds(i) AS "timestamp",
		['api', 'web', 'worker'][i % 3 + 1] AS service,
		CASE WHEN i % 2 = 0 THEN 'info' ELSE 'warn' END AS level,
		CASE WHEN i < 2048 THEN NULL ELSE 'h' || (i % 10) END AS host,
		'default' AS source, 'msg ' || i AS message, '{"k":"v' || (i % 3) || '"}' AS attributes, 'msg ' || i AS raw,
		CASE WHEN i % 5 = 0 THEN NULL ELSE i::DOUBLE END AS "attributes.n",
		i % 2 = 0 AS "attributes.b",
		's' || (i % 4) AS "attributes.s",
		NULL::VARCHAR AS "attributes.z"
		FROM range(6144) r(i) ORDER BY i) TO '` + path + `' (FORMAT parquet, ROW_GROUP_SIZE 2048)`
	if _, err := db.DB().ExecContext(context.Background(), q); err != nil {
		t.Fatal(err)
	}
}

// count is DuckDB's count of the file's rows matching c.
func (x *ruleFixture) count(c Compiled) int64 {
	x.t.Helper()
	return countWhere(x.t, x.db, x.path, c)
}

func countWhere(t *testing.T, db *duckdb.Connection, path string, c Compiled) int64 {
	t.Helper()
	q := "SELECT count(*) FROM read_parquet('" + escapeSingleQuotes(path) + "')"
	if c.SQL != "" {
		q += " WHERE " + c.SQL
	}
	var n int64
	if err := db.DB().QueryRowContext(context.Background(), q, c.Args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func leaf(field string, op Op, v any) Leaf { return Leaf{Field: field, Op: op, Value: v} }

func csLeaf(field string, op Op, v any) Leaf {
	return Leaf{Field: field, Op: op, Value: v, CaseSensitive: true}
}

// Every shape the compiler emits, compiled for the fixture's layout:
// the rule rules the file out exactly where expected, and DuckDB finds
// no row wherever it does.
// A file from an older DuckDB is decided as one from the pinned version.
func TestRule_Emission(t *testing.T) {
	t.Run("sealed now", func(t *testing.T) { testRuleEmission(t, newRuleFixture(t)) })
	for _, v := range olderRuleVersions {
		t.Run("sealed by "+v, func(t *testing.T) { testRuleEmission(t, olderRuleFixture(t, v)) })
	}
}

func testRuleEmission(t *testing.T, x *ruleFixture) {
	for _, c := range []struct {
		name string
		node Node
		out  bool
	}{
		{"ci eq absent", leaf("level", OpEq, "error"), true},
		{"ci eq absent above", leaf("level", OpEq, "zzz"), false}, // only bounds 'warn' from above by its uppercase
		{"ci eq present", leaf("level", OpEq, "INFO"), false},
		{"ci eq below", leaf("level", OpEq, "abc"), true},
		{"ci eq kelvin lowers to k, unbounded above", leaf("service", OpEq, "K"), false},
		{"ci eq dotted I is not ASCII", leaf("service", OpEq, "İ"), false},
		{"cs eq case differs", csLeaf("level", OpEq, "Info"), true},
		{"cs eq present", csLeaf("level", OpEq, "info"), false},
		{"ci in absent", leaf("level", OpIn, []any{"error", "debug"}), true},
		{"ci in one present", leaf("level", OpIn, []any{"error", "warn"}), false},
		{"ci in absent or null", leaf("level", OpIn, []any{"error", nil}), true},
		{"in null with nulls", leaf("host", OpIn, []any{"zzz", nil}), false},
		{"exists some", leaf("host", OpExists, nil), false},
		{"eq null with nulls", leaf("host", OpEq, nil), false},
		{"eq null without nulls", leaf("service", OpEq, nil), true},
		{"exists all null", leaf("attributes.z", OpExists, nil), true},
		{"eq all null", leaf("attributes.z", OpEq, "a"), true},
		{"cs range above max", csLeaf("service", OpGt, "zzz"), true},
		{"range below min", leaf("service", OpLt, "aaa"), true},
		{"range at max", leaf("service", OpGte, "worker"), false},
		{"range past max", leaf("service", OpGt, "worker"), true},
		{"range number on text", leaf("service", OpGt, 5), false},
		{"time after", leaf("timestamp", OpGte, "2026-05-12T12:00:00Z"), true},
		{"time before", leaf("timestamp", OpLt, "2026-05-12T10:00:00Z"), true},
		{"time at min", leaf("timestamp", OpLte, "2026-05-12T10:00:00Z"), false},
		{"time at min offset", leaf("timestamp", OpLte, "2026-05-12T15:30:00+05:30"), false},
		{"time eq absent", csLeaf("timestamp", OpEq, "2026-05-12T09:00:00Z"), true},
		{"time eq present offset", csLeaf("timestamp", OpEq, "2026-05-12T03:00:00-07:00"), false},
		{"time eq sub-microsecond floors", csLeaf("timestamp", OpEq, "2026-05-12T10:00:00.0000009Z"), false},
		{"time in absent", csLeaf("timestamp", OpIn, []any{"2026-05-12T09:00:00Z", "2026-05-12T13:00:00Z"}), true},
		{"time before 1970 unknown", leaf("timestamp", OpLt, "1969-12-31T00:00:00Z"), false},
		{"time exists", leaf("timestamp", OpExists, nil), false},
		{"number above", leaf("attributes.n", OpGt, 1e9), true},
		{"number below", leaf("attributes.n", OpLt, 1), true},
		{"number eq absent", leaf("attributes.n", OpEq, 0.5), true},
		{"number eq present", leaf("attributes.n", OpEq, "7"), false},
		{"number does not coerce", leaf("attributes.n", OpEq, "abc"), true},
		{"number in absent", leaf("attributes.n", OpIn, []any{-1, 1e9}), true},
		{"number in nothing usable", leaf("attributes.n", OpIn, []any{"x"}), true},
		{"bool eq present", leaf("attributes.b", OpEq, true), false},
		{"bool does not coerce", leaf("attributes.b", OpEq, "nope"), true},
		{"bool range is text", leaf("attributes.b", OpGt, "zzz"), false},
		{"promoted string numeric range", leaf("attributes.s", OpGt, 5), false},
		{"promoted string cs eq absent", csLeaf("attributes.s", OpEq, "s9"), true},
		{"promoted string ci eq absent", leaf("attributes.s", OpEq, "A9"), true},
		{"promoted string ci eq above is unbounded", leaf("attributes.s", OpEq, "S9"), false},
		{"unpromoted attribute", leaf("attributes.k", OpEq, "zzz"), false},
		{"contains", leaf("level", OpContains, "zzz"), false},
		{"starts_with", leaf("level", OpStartsWith, "zzz"), false},
		{"message eq", leaf("message", OpEq, "zzz"), false},
		{"neq", leaf("level", OpNeq, "info"), false},
		{"not_in", leaf("level", OpNotIn, []any{"info", "warn"}), false},
		{"negated group", Group{Op: OpAnd, Not: true, Children: []Node{leaf("level", OpEq, "info")}}, false},
		{"and with one out", Group{Op: OpAnd, Children: []Node{leaf("level", OpEq, "error"), leaf("service", OpEq, "api")}}, true},
		{"and with search-like unknown", Group{Op: OpAnd, Children: []Node{leaf("message", OpContains, "x"), leaf("level", OpEq, "error")}}, true},
		{"or with one in", Group{Op: OpOr, Children: []Node{leaf("level", OpEq, "error"), leaf("service", OpEq, "api")}}, false},
		{"or all out", Group{Op: OpOr, Children: []Node{leaf("level", OpEq, "error"), leaf("service", OpEq, "aaa")}}, true},
		{"or with unknown", Group{Op: OpOr, Children: []Node{leaf("level", OpEq, "error"), leaf("message", OpContains, "zzz")}}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cc, err := CompileWith(c.node, x.promoted, x.f.layout)
			if err != nil {
				t.Fatal(err)
			}
			got := cc.RuledOut(x.f.stats)
			if got != c.out {
				t.Errorf("ruled out %v, want %v (SQL %s, %v)", got, c.out, cc.SQL, cc.Args)
			}
			if !got {
				return
			}
			if n := x.count(cc); n != 0 {
				t.Errorf("ruled out, but %d rows match %s %v", n, cc.SQL, cc.Args)
			}
		})
	}
}

// The request's time span, cursor and bound clauses carry rules too.
func TestRule_SpansAndCursors(t *testing.T) {
	x := newRuleFixture(t)
	at := func(h, m, s int) Compiled {
		return timeSpan(tm(h, m, s), tm(h, m, s+1))
	}
	cases := []struct {
		name string
		c    Compiled
		out  bool
	}{
		{"span before", at(9, 0, 0), true},
		{"span at the first row", timeSpan(tm(9, 0, 0), tm(10, 0, 0)), false},
		{"span after", at(12, 0, 0), true},
		{"span over the last row", timeSpan(tm(11, 42, 23), tm(12, 0, 0)), false},
		{"bound before min", timeCmp(OpLt, tm(10, 0, 0)), true},
		{"bound at min", timeCmp(OpLte, tm(10, 0, 0)), false},
	}
	desc := []SortKey{{Field: "timestamp", Order: "desc"}}
	asc := []SortKey{{Field: "timestamp", Order: "asc"}}
	cur := func(keys []SortKey, h, m, s int) *cursorState {
		return &cursorState{keys: keys, vals: []any{tm(h, m, s)}, seg: "other", kind: rowParquet, row: 3}
	}
	cases = append(cases,
		struct {
			name string
			c    Compiled
			out  bool
		}{"desc cursor before the file", cur(desc, 9, 0, 0).clause("seg", rowParquet), true},
		struct {
			name string
			c    Compiled
			out  bool
		}{"desc cursor in the file", cur(desc, 10, 30, 0).clause("seg", rowParquet), false},
		struct {
			name string
			c    Compiled
			out  bool
		}{"asc cursor after the file", cur(asc, 12, 0, 0).clause("seg", rowParquet), true},
		struct {
			name string
			c    Compiled
			out  bool
		}{"desc bound after the file", cur(desc, 12, 0, 0).beforeClause("seg", rowParquet), true},
	)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.c.RuledOut(x.f.stats); got != c.out {
				t.Errorf("ruled out %v, want %v (%s %v)", got, c.out, c.c.SQL, c.c.Args)
			}
			if c.out {
				q := c.c
				q.SQL = strings.ReplaceAll(q.SQL, `"`+"file_row_number"+`"`, "file_row_number")
				if n := countWhere(t, x.db, x.path, q); n != 0 {
					t.Errorf("ruled out, but %d rows match", n)
				}
			}
		})
	}
}

// A timestamp leaf DuckDB may fail on, or whose value Go can't decide,
// keeps every file read, through any AND: whether the request fails
// can't depend on a skipped file (#305 review r4). Each leaf is ANDed
// with a level the fixture doesn't have.
func TestRule_TimestampNoSkip(t *testing.T) {
	x := newRuleFixture(t)
	absent := leaf("level", OpEq, "error")
	for _, c := range []struct {
		name string
		l    Leaf
		skip bool
	}{
		{"cs eq", csLeaf("timestamp", OpEq, "2026-05-12T10:00:00Z"), true},
		{"cs in with null", csLeaf("timestamp", OpIn, []any{"2026-05-12T10:00:00Z", nil}), true},
		{"range with offset", leaf("timestamp", OpGte, "2026-05-12T10:00:00.123456789+05:30"), true},
		{"exists", leaf("timestamp", OpExists, nil), true},
		{"ci eq null", leaf("timestamp", OpEq, nil), true},
		{"cs neq", csLeaf("timestamp", OpNeq, "2026-05-12T10:00:00Z"), true},
		{"cs eq unparsable", csLeaf("timestamp", OpEq, "nope"), false},
		{"range without a zone", leaf("timestamp", OpLt, "2026-05-12 13:25:00"), false},
		{"cs eq comma fraction", csLeaf("timestamp", OpEq, "2026-05-12T11:00:00,5Z"), false},
		{"range comma fraction", leaf("timestamp", OpGt, "2026-05-12T11:00:00,5Z"), false},
		{"cs in unparsable after a match", csLeaf("timestamp", OpIn, []any{"2026-05-12T10:00:00Z", "x"}), false},
		{"range number", leaf("timestamp", OpGt, 5), false},
		{"ci eq", leaf("timestamp", OpEq, "2026-05-12T10:00:00Z"), false},
		{"ci in", leaf("timestamp", OpIn, []any{"2026-05-12T10:00:00Z"}), false},
		{"ci not_in", leaf("timestamp", OpNotIn, []any{"2026-05-12T10:00:00Z"}), false},
		{"contains", leaf("timestamp", OpContains, "2026"), false},
		{"starts_with", leaf("timestamp", OpStartsWith, "2026"), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cc, err := CompileWith(Group{Op: OpAnd, Children: []Node{c.l, absent}}, x.promoted, x.f.layout)
			if err != nil {
				t.Fatal(err)
			}
			// Through the request's other clauses too.
			full := CombineAnd(timeSpan(tm(9, 0, 0), tm(12, 0, 0)), cc, CompileSearch("msg"))
			if got := full.RuledOut(x.f.stats); got != c.skip {
				t.Errorf("ruled out %v, want %v", got, c.skip)
			}
			if c.skip {
				if n := x.count(cc); n != 0 {
					t.Errorf("ruled out, but %d rows match", n)
				}
			}
		})
	}
}

// DuckDB stops at an IN's first matching member, so a row matching it
// never meets the unparsable one after it: whether the statement fails
// depends on the file's rows, which is why such a leaf skips nothing.
func TestRule_TimestampInShortCircuit(t *testing.T) {
	x := newRuleFixture(t)
	c, err := Compile(csLeaf("timestamp", OpIn, []any{"2026-05-12T10:00:00Z", "x"}))
	if err != nil {
		t.Fatal(err)
	}
	q := func(h, m, s int) error {
		w := CombineAnd(timeSpan(tm(h, m, s), tm(h, m, s)), c)
		var n int64
		return x.db.DB().QueryRowContext(x.ctx, "SELECT count(*) FROM read_parquet('"+x.path+"') WHERE "+w.SQL, w.Args...).Scan(&n)
	}
	if err := q(10, 0, 0); err != nil {
		t.Errorf("the matching row: %v, want the IN to stop at its first member", err)
	}
	if err := q(10, 0, 1); err == nil {
		t.Logf("a row past the first member ran without a conversion error")
	}
}

// Only U+0130 and U+212A lowercase into ASCII from outside it in
// DuckDB, which the case-insensitive bounds rely on.
func TestRule_LowerIntoASCII(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "256MB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.DB().QueryContext(ctx, `SELECT c FROM range(128, 1114112) t(c)
		WHERE (c < 55296 OR c > 57343) AND regexp_matches(lower(chr(c::INTEGER)), '^[\x00-\x7f]+$') ORDER BY c`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []int64
	for rows.Next() {
		var c int64
		if err := rows.Scan(&c); err != nil {
			t.Fatal(err)
		}
		got = append(got, c)
	}
	if fmt.Sprint(got) != "[304 8490]" {
		t.Errorf("codepoints lowering into ASCII: %v, want [304 8490]", got)
	}
}

// A file Logpond seals names the writer the number rules trust.
func TestRule_CreatedBy(t *testing.T) {
	x := newRuleFixture(t)
	if x.f.stats.CreatedBy != DuckDBCreatedBy {
		t.Errorf("created_by %q, want %q", x.f.stats.CreatedBy, DuckDBCreatedBy)
	}
	for _, v := range olderRuleVersions {
		if by := olderRuleFixture(t, v).f.stats.CreatedBy; !strings.Contains(by, " v"+v+" ") || !trustedNumbers[by] {
			t.Errorf("created_by %q of the file from %s, want it trusted", by, v)
		}
	}
}

// #449: the pinned DuckDB writes no min and max for a chunk that holds a
// NaN, which it sorts above every number, whatever else is in the chunk.
func TestRule_NaNHasNoStatistics(t *testing.T) {
	x := newRuleFixture(t)
	for name, v := range map[string]string{"nan": "'nan'", "-nan": "'-nan'", "all nan": "NULL"} {
		path := filepath.Join(t.TempDir(), "nan.parquet")
		q := "COPY (SELECT CASE WHEN i = 1000 THEN " + v + "::DOUBLE ELSE i END AS n FROM range(2048) r(i)) TO '" + path + "' (FORMAT parquet)"
		if name == "all nan" {
			q = "COPY (SELECT 'nan'::DOUBLE AS n FROM range(2048)) TO '" + path + "' (FORMAT parquet)"
		}
		if _, err := x.db.DB().ExecContext(x.ctx, q); err != nil {
			t.Fatal(err)
		}
		var n int64
		if err := x.db.DB().QueryRowContext(x.ctx, "SELECT count(*) FROM parquet_metadata('"+path+"') WHERE coalesce(stats_min, stats_min_value, stats_max, stats_max_value) IS NOT NULL").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("%s: %d chunks have a min or max", name, n)
		}
	}
}

// The statistics merge all-null groups and keep exactness.
func TestFileStats_Merge(t *testing.T) {
	x := newRuleFixture(t)
	s := x.f.stats.Columns
	host := s["host"]
	if !host.StatsOK || !host.HasMinMax || !host.NullsKnown || host.Nulls != 2048 || host.MinStr != "h0" || host.MaxStr != "h9" {
		t.Errorf("host %+v", host)
	}
	z := s["attributes.z"]
	if !z.StatsOK || z.HasMinMax || z.Nulls != z.Rows || z.Rows != 6144 {
		t.Errorf("attributes.z %+v", z)
	}
	ts := s["timestamp"]
	if ts.Kind != KindTime || !ts.StatsOK || ts.MinUs != tm(10, 0, 0).UnixMicro() || ts.MaxUs != tm(11, 42, 23).UnixMicro() {
		t.Errorf("timestamp %+v", ts)
	}
	n := s["attributes.n"]
	if n.Kind != KindDouble || !n.StatsOK || n.MinF != 1 || n.MaxF != 6143 {
		t.Errorf("attributes.n %+v", n)
	}
	b := s["attributes.b"]
	if b.Kind != KindBool || !b.StatsOK || b.MinB || !b.MaxB {
		t.Errorf("attributes.b %+v", b)
	}
	for _, c := range []string{"message", "raw", "attributes"} {
		if _, ok := s[c]; ok {
			t.Errorf("%s has statistics kept", c)
		}
	}
}

// Past the footer's string cap a column keeps no min/max, core columns
// first; a value over 256 bytes keeps none.
func TestFileStats_StringCap(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(t.TempDir(), "wide.parquet")
	long := strings.Repeat("a", 300)
	var cols []string
	for i := 0; i < 10; i++ {
		cols = append(cols, fmt.Sprintf(`repeat('x', 200) || '%d' AS "attributes.p%d"`, i, i))
	}
	q := `COPY (SELECT TIMESTAMPTZ '2026-05-12 10:00:00+00' AS "timestamp", '` + long + `' AS service, 'info' AS level,
		'h' AS host, 'default' AS source, ` + strings.Join(cols, ", ") + ` FROM range(10)) TO '` + path + `' (FORMAT parquet)`
	if _, err := db.DB().ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
	f, err := readFooter(ctx, db.DB(), path)
	if err != nil {
		t.Fatal(err)
	}
	s := f.stats.Columns
	if s["service"].StatsOK {
		t.Errorf("a 300-byte service kept its statistics")
	}
	if !s["level"].StatsOK || !s["host"].StatsOK {
		t.Errorf("core columns lost their statistics: %+v %+v", s["level"], s["host"])
	}
	kept := 0
	for i := 0; i < 10; i++ {
		if s[fmt.Sprintf("attributes.p%d", i)].StatsOK {
			kept++
		}
	}
	// Each promoted column's min and max are 201 bytes each.
	if want := (statsStringMax - len("info")*2 - len("h")*2) / 402; kept != want {
		t.Errorf("%d promoted columns kept, want %d", kept, want)
	}
	if !s["attributes.p0"].StatsOK || s["attributes.p9"].StatsOK {
		t.Errorf("promoted columns kept out of name order")
	}
	if !s["attributes.p9"].NullsKnown {
		t.Errorf("a column past the cap lost its null count")
	}
}

// A nanosecond timestamp before 1970 is floored in the statements
// (MicrosSQL) as in the statistics. A file with one is never ruled out on
// time.
func TestFileStats_TimeBefore1970(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(t.TempDir(), "ns.parquet")
	q := `COPY (SELECT make_timestamp_ns(-500) AS "timestamp", 'api' AS service, 'info' AS level, 'h' AS host,
		'default' AS source, 'm' AS message, '{}' AS attributes, 'r' AS raw) TO '` + path + `' (FORMAT parquet)`
	if _, err := db.DB().ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
	f, err := readFooter(ctx, db.DB(), path)
	if err != nil {
		t.Fatal(err)
	}
	if ts := f.stats.Columns["timestamp"]; ts.Kind != KindTime || ts.StatsOK {
		t.Errorf("timestamp %+v, want a time column without usable statistics", ts)
	}
	// The row is read as the last microsecond of 1969.
	for i, c := range []Compiled{
		mustCompile(t, leaf("timestamp", OpGte, "1970-01-01T00:00:00Z"), f.layout),
		timeCmp(OpGte, time.Unix(0, 0).UTC()),
		timeCmp(OpLt, time.Unix(0, 0).UTC()),
	} {
		var n int
		if err := db.DB().QueryRowContext(ctx, "SELECT count(*) FROM "+f.source(path)+" WHERE "+c.SQL, c.Args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if want := i / 2; n != want {
			t.Fatalf("%s matches %d rows, want %d", c.SQL, n, want)
		}
		if n > 0 && c.RuledOut(f.stats) {
			t.Errorf("%s matches %d rows but ruled the file out", c.SQL, n)
		}
	}
}

func mustCompile(t *testing.T, n Node, layout Layout) Compiled {
	t.Helper()
	c, err := CompileWith(n, promote.Snapshot{}, layout)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// tm is 2026-05-12 at h:m:s UTC.
func tm(h, m, s int) time.Time { return time.Date(2026, 5, 12, h, m, s, 0, time.UTC) }

package query

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	mbits "math/bits"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
)

// A request's first facet pass in one statement per segment (#240).
// Today's first pass scans a segment once for the exact set and once
// per approximate facet, and each scan evaluates the search's filter
// again; with a term that is the whole cost. facet_scan evaluates the
// filter once: a materialized CTE m holds the matching rows' facet
// values, at most B + 1 of them, and the exact set, every approximate
// facet's first pass, and each approximate facet's exact counts (all of
// its values when its estimate is at most facetExactMaxDistinct, else
// the counts of its own top list) are computed over m, their rows
// tagged in one result.
//
// B bounds m to about a share of the statement's memory limit:
// B = floor(L / facetScanShare / w), with w the facet values' estimated
// width a row. A filter that matches more than B rows gives B + 1 rows,
// which are discarded, and today's statements run. A request whose
// filter reads nothing but time runs today's statements, which read no
// body and cost as little. So do a sealed try that may not spill, and a
// facet_scan that runs out of memory, which is logged and not counted.

// facetScanShare is the share of the memory limit m may take: L / 8.
// The calibration in docs/internals/notes/240-facets-one-scan.md found
// twice that share (L / 4) still fits at 1, 3, 5 and 7 threads with no
// spill, and 0.30 of L already failing at 5 and 7 threads with 4KB
// values.
var facetScanShare int64 = 8

// facetScanRowsHook, when set, replaces B (tests).
var facetScanRowsHook func(b int64) int64

// facetScanOff, when set, runs today's statements everywhere (tests).
var facetScanOff bool

// The statements facet_scan turns insertion order off and back on with
// on a sealed request's instance: a LIMIT then runs on every thread.
// Variables so tests can make them fail.
var (
	facetUnorderedSQL      = "SET SESSION preserve_insertion_order=false"
	facetResetUnorderedSQL = "RESET SESSION preserve_insertion_order"
)

// facetResetTimeout bounds the reset, which runs even when the request's
// context has ended.
const facetResetTimeout = 5 * time.Second

// errFacetScanReset: turning insertion order off or back on failed on a
// sealed request's instance, which was closed; today's statements run
// on a new one.
var errFacetScanReset = errors.New("resetting insertion order failed")

// formFacetScan is the facet hook's name for the statement.
const formFacetScan stmtForm = "facet_scan"

// activeUnorderedQuerier is implemented by an ActiveSegmentSource that
// can run a statement with insertion order off (segments.Manager).
// Without it the open segment runs today's statements.
type activeUnorderedQuerier interface {
	QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error)
}

// scanState is where a facet's first pass on a segment came from.
type scanState uint8

const (
	// stateNone: no first pass (the segment was skipped).
	stateNone scanState = iota
	// statePlain: today's first-pass statement.
	statePlain
	// stateFull: facet_scan with an estimate at most the threshold, so
	// every value of the segment was counted.
	stateFull
	// stateTop: facet_scan with an estimate over it, so the segment's
	// own top list was counted.
	stateTop
	// stateDone: a top segment whose counts covered every candidate.
	stateDone
)

// scanCol is one facet's column of m: its value and render
// expressions, and K for an approximate facet.
type scanCol struct {
	value  string
	render func(string) string
	k      int
}

// facetScanSQL is the statement over src WHERE where (" WHERE ..." or
// ""), m holding at most limit rows. Its arguments are the clause's,
// then the threshold twice for each approximate facet, then, with keys,
// their cursor and bound clause's. Every row is (t, f, r, c, e, top):
// t 0 is m's row count (c); t 1 an exact facet f's value r and count c;
// t 2 approximate facet f's non-NULL count c, estimate e and top list;
// t 3 its full counts; t 4 its top list's counts; t 5, with keys (the
// fold, #269), the search's k-th row (f) of the segment, at position c
// in file e (the open segment's; NULL on a sealed one); t 6, when match
// is positive and m holds at most match rows, each of m's rows' time
// in epoch milliseconds (c) and position (e), for the match cache
// (#269). With match, src reads file_row_number.
func facetScanSQL(src, where string, exact, approx []scanCol, limit int64, keys *foldKeys, match int64) string {
	var cols []string
	for i, c := range exact {
		cols = append(cols, fmt.Sprintf("%s AS v%d", c.value, i))
	}
	for i, c := range approx {
		cols = append(cols, fmt.Sprintf("%s AS p%d", c.value, i))
	}
	if keys != nil {
		cols = append(cols, keys.cols...)
	}
	if match > 0 {
		cols = append(cols, `file_row_number AS lp_pos`, `epoch_ms("timestamp") AS lp_ms`)
	}
	var b strings.Builder
	// Concatenated rather than formatted: the WHERE clause can hold a
	// literal %.
	b.WriteString("WITH m AS MATERIALIZED (SELECT " + strings.Join(cols, ", ") + " FROM " + src + where + " LIMIT " + strconv.FormatInt(limit, 10) + ")")
	if len(exact) > 0 {
		var fs, rs, sets []string
		for i, c := range exact {
			v := fmt.Sprintf("v%d", i)
			fs = append(fs, fmt.Sprintf("WHEN GROUPING(%s) = 0 THEN %d", v, i))
			rs = append(rs, fmt.Sprintf("WHEN GROUPING(%s) = 0 THEN %s", v, c.render(v)))
			sets = append(sets, "("+v+")")
		}
		b.WriteString(", x AS (SELECT CASE " + strings.Join(fs, " ") + " END AS f, CASE " + strings.Join(rs, " ") +
			" END AS r, COUNT(*) AS c FROM m GROUP BY GROUPING SETS (" + strings.Join(sets, ", ") + "))")
	}
	for i, c := range approx {
		p := fmt.Sprintf("p%d", i)
		vals := "SELECT " + c.render(p) + " AS r FROM m WHERE " + p + " IS NOT NULL"
		fmt.Fprintf(&b, ", a%d AS MATERIALIZED (SELECT COUNT(%s) AS n, approx_count_distinct(%s) AS e, approx_top_k(r, %d) AS top FROM (SELECT %s, %s AS r FROM m WHERE %s IS NOT NULL))",
			i, p, p, c.k, p, c.render(p), p)
		fmt.Fprintf(&b, ", g%d AS (SELECT r, COUNT(*) AS c FROM (%s AND (SELECT e FROM a%d) <= ?) GROUP BY r)", i, vals, i)
		fmt.Fprintf(&b, ", k%d AS (SELECT r, COUNT(*) AS c FROM (%s AND (SELECT e FROM a%d) > ?) WHERE r IN (SELECT unnest(top) FROM a%d) GROUP BY r)", i, vals, i, i)
	}
	if keys != nil {
		// The page's rows: TOP_N over m, then the rank over at most
		// needed rows. The window has the same order, since insertion
		// order is off and only an ORDER BY orders the rank.
		b.WriteString(", s AS (SELECT row_number() OVER (ORDER BY " + keys.order + ") AS k, " + keys.pos)
		if keys.file != "" {
			b.WriteString(", " + keys.file)
		}
		b.WriteString(" FROM (SELECT " + strings.Join(keys.names, ", ") + " FROM m")
		if keys.places.SQL != "" {
			b.WriteString(" WHERE " + keys.places.SQL)
		}
		b.WriteString(" ORDER BY " + keys.order + " LIMIT " + strconv.Itoa(keys.needed) + "))")
	}
	b.WriteString(" SELECT 0 AS t, 0 AS f, NULL::VARCHAR AS r, COUNT(*) AS c, NULL::BIGINT AS e, NULL::VARCHAR[] AS top FROM m")
	if len(exact) > 0 {
		b.WriteString(" UNION ALL SELECT 1, f, r, c, NULL, NULL FROM x")
	}
	for i := range approx {
		fmt.Fprintf(&b, " UNION ALL SELECT 2, %d, NULL, n, e, top FROM a%d", i, i)
		fmt.Fprintf(&b, " UNION ALL SELECT 3, %d, r, c, NULL, NULL FROM g%d", i, i)
		fmt.Fprintf(&b, " UNION ALL SELECT 4, %d, r, c, NULL, NULL FROM k%d", i, i)
	}
	if keys != nil {
		file := "NULL"
		if keys.file != "" {
			file = keys.file
		}
		b.WriteString(" UNION ALL SELECT 5, k, NULL, " + keys.pos + ", " + file + ", NULL FROM s")
	}
	if match > 0 {
		b.WriteString(" UNION ALL SELECT 6, 0, NULL, lp_ms, lp_pos, NULL FROM m WHERE (SELECT COUNT(*) FROM m) <= " + strconv.FormatInt(match, 10))
	}
	return b.String()
}

// facetScanBuf is one segment's facet_scan rows, merged into the jobs
// only once the statement has succeeded, so a failed or retried try adds
// nothing.
type facetScanBuf struct {
	rows  int64
	exact []map[string]int64
	pass  []phaseA
	full  []map[string]int64
	top   []map[string]int64
	// keys is the fold's page, in the search's order (#269).
	keys []foldRow
	// m is the matching rows' positions and times, for the match cache
	// (#269); matched is set when the statement returned them all. packed
	// is set when the rows the statement returned fit m (#332): facet_scan's
	// rows, packed after the scan, or facet_positions' text, which held as
	// many rows as it counted.
	m       matchRows
	matched bool
	packed  bool
}

func newFacetScanBuf(nExact, nApprox int) *facetScanBuf {
	b := &facetScanBuf{exact: make([]map[string]int64, nExact), pass: make([]phaseA, nApprox),
		full: make([]map[string]int64, nApprox), top: make([]map[string]int64, nApprox)}
	for i := range b.exact {
		b.exact[i] = map[string]int64{}
	}
	for i := range b.full {
		b.full[i] = map[string]int64{}
		b.top[i] = map[string]int64{}
	}
	return b
}

// scanFacetScan reads facet_scan's rows into a fresh buffer.
func scanFacetScan(rows *sql.Rows, nExact, nApprox int) (*facetScanBuf, error) {
	b := newFacetScanBuf(nExact, nApprox)
	// pos and ms are facet_scan's t 6 rows, packed into b.m after the scan.
	var pos, ms []int64
	var (
		offsets, bits                  sql.NullString
		offsetsN, bitsN, bitsLen, base int64
		haveOffsets, haveBits          bool
	)
	for rows.Next() {
		var t, f int64
		var r sql.NullString
		var c, e sql.NullInt64
		var top any
		if err := rows.Scan(&t, &f, &r, &c, &e, &top); err != nil {
			return nil, fmt.Errorf("scanning facet row: %w", err)
		}
		switch {
		case t == 0:
			b.rows = c.Int64
		case t == 1 && int(f) < nExact:
			if r.Valid {
				b.exact[f][r.String] += c.Int64
			}
		case t == 2 && int(f) < nApprox:
			p := phaseA{rows: c.Int64, est: e.Int64}
			if list, ok := top.([]any); ok {
				for _, v := range list {
					if s, ok := v.(string); ok {
						p.top = append(p.top, s)
					}
				}
			}
			b.pass[f] = p
		case t == 3 && int(f) < nApprox:
			if r.Valid {
				b.full[f][r.String] += c.Int64
			}
		case t == 4 && int(f) < nApprox:
			if r.Valid {
				b.top[f][r.String] += c.Int64
			}
		case t == 5:
			b.keys = append(b.keys, foldRow{k: f, pos: c.Int64, file: e.Int64})
		case t == 6 && f == 1:
			// facet_positions' times (#332).
			offsets, offsetsN, base, haveOffsets = r, c.Int64, e.Int64, true
		case t == 7:
			// facet_positions' bitmap (#332).
			bits, bitsN, bitsLen, haveBits = r, c.Int64, e.Int64, true
		case t == 6:
			ms = append(ms, c.Int64)
			pos = append(pos, e.Int64)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if haveOffsets {
		b.packed = haveBits && bitsN == offsetsN && b.parseMatches(bits, bitsLen, offsets, base, offsetsN)
	} else {
		b.m, b.packed = packMatches(pos, ms)
	}
	sort.Slice(b.keys, func(i, j int) bool { return b.keys[i].k < b.keys[j].k })
	return b, nil
}

// parseMatches reads facet_positions' matches (#332) into b.m: bits,
// the file's bitmap of bitsLen bits as base64 of its bytes, the first
// (8 - bitsLen%8) % 8 bits padding, so that bit i after them marks
// position i; and offsets, each marked row's time in epoch milliseconds
// less base, in position order joined with ",". ok is false, and nothing
// is kept, unless the bitmap marks exactly n rows, its padding none, the
// offsets are n numbers that fit an int32, and every position fits a
// uint32. No bitmap with n 0 is none marked.
func (b *facetScanBuf) parseMatches(bits sql.NullString, bitsLen int64, offsets sql.NullString, base, n int64) (ok bool) {
	b.m = matchRows{}
	if n < 0 || bitsLen < 0 || bitsLen-1 > math.MaxUint32 {
		return false
	}
	if !bits.Valid {
		return n == 0 && (!offsets.Valid || offsets.String == "")
	}
	raw, err := base64.StdEncoding.DecodeString(bits.String)
	if err != nil || int64(len(raw)) != (bitsLen+7)/8 {
		return false
	}
	pad := (8 - bitsLen%8) % 8
	// Exactly n, so an entry's 8 bytes a row are its slices' size.
	pos, ms := make([]uint32, 0, n), make([]int32, 0, n)
	s := ""
	if offsets.Valid {
		s = offsets.String
	}
	for k, by := range raw {
		for by != 0 {
			j := mbits.LeadingZeros8(by)
			by &^= 0x80 >> j
			i := int64(k)*8 + int64(j) - pad
			if i < 0 || int64(len(pos)) == n || s == "" {
				return false
			}
			v := s
			if c := strings.IndexByte(s, ','); c >= 0 {
				v, s = s[:c], s[c+1:]
			} else {
				s = ""
			}
			d, err := strconv.ParseInt(v, 10, 32)
			if err != nil || d < 0 {
				return false
			}
			pos, ms = append(pos, uint32(i)), append(ms, int32(d))
		}
	}
	if int64(len(pos)) != n || s != "" {
		return false
	}
	if n > 0 {
		b.m = matchRows{base: base, pos: pos, ms: ms}
	}
	return true
}

// merge adds the buffer to the jobs as the sample's i-th segment.
func (b *facetScanBuf) merge(i int, exact, approx []*facetJob) {
	for k, j := range exact {
		for v, c := range b.exact[k] {
			j.counts[v] += c
		}
		if len(b.exact[k]) > 0 {
			j.hit++
		}
	}
	for k, j := range approx {
		j.passes[i] = b.pass[k]
		if b.pass[k].est <= facetExactMaxDistinct {
			j.state[i] = stateFull
			j.addFull(i, b.full[k])
			continue
		}
		j.state[i] = stateTop
		j.tops[i] = b.top[k]
	}
}

// addFull adds segment i's full counts: each value is stored once for
// the facet, its counts summed, and the segment keeps the ids of the
// values it held.
func (j *facetJob) addFull(i int, counts map[string]int64) {
	if j.intern == nil {
		j.intern = map[string]int32{}
	}
	ids := make([]int32, 0, len(counts))
	for v, c := range counts {
		id, ok := j.intern[v]
		if !ok {
			id = int32(len(j.names))
			j.intern[v] = id
			j.names = append(j.names, v)
			j.sums = append(j.sums, 0)
		}
		j.sums[id] += c
		ids = append(ids, id)
	}
	j.fullIDs[i] = ids
}

// resolveScanned gives the facet's counts from its facet_scan segments
// once the first pass is decided: every value of the full segments
// when it is exact by estimate; otherwise each candidate's count on the
// full segments, and on the top segments whose counts hold every
// candidate (stateDone). The second pass reads the rest.
func (j *facetJob) resolveScanned() {
	if j.exactByEst {
		for id, v := range j.names {
			j.counts[v] += j.sums[id]
		}
		for i, st := range j.state {
			if st == stateFull && len(j.fullIDs[i]) > 0 {
				j.hit++
			}
		}
	} else if len(j.cands) > 0 {
		cand := map[int32]bool{}
		for _, c := range j.cands {
			if id, ok := j.intern[c]; ok {
				cand[id] = true
				j.counts[c] += j.sums[id]
			}
		}
		for i, st := range j.state {
			switch st {
			case stateFull:
				for _, id := range j.fullIDs[i] {
					if cand[id] {
						j.hit++
						break
					}
				}
			case stateTop:
				covered := true
				for _, c := range j.cands {
					if _, ok := j.tops[i][c]; !ok {
						covered = false
						break
					}
				}
				if !covered {
					continue
				}
				for _, c := range j.cands {
					j.counts[c] += j.tops[i][c]
				}
				j.hit++
				j.state[i] = stateDone
			}
		}
	}
	j.intern, j.names, j.sums = nil, nil, nil
	for i := range j.fullIDs {
		j.fullIDs[i] = nil
		j.tops[i] = nil
	}
}

// secondPassQuery is job's second-pass statement on the sample's i-th
// segment, or nil when that segment needs none.
func (e *Executor) secondPassQuery(j *facetJob, i int, promoted promote.Snapshot, base *segmentWhere) *facetQuery {
	switch j.state[i] {
	case statePlain:
		if j.exactByEst {
			return e.exactSetQuery([]*facetJob{j}, promoted, base)
		}
		if len(j.cands) > 0 {
			return e.candidateQuery(j, promoted, base)
		}
	case stateTop:
		if !j.exactByEst && len(j.cands) > 0 {
			return e.candidateQuery(j, promoted, base)
		}
	}
	return nil
}

// timeOnly reports whether base filters on nothing but time: no search
// and no filter.
func timeOnly(base *segmentWhere) bool {
	return !base.search && nodeEmpty(base.filter)
}

func nodeEmpty(n Node) bool {
	switch x := n.(type) {
	case nil:
		return true
	case Group:
		for _, c := range x.Children {
			if !nodeEmpty(c) {
				return false
			}
		}
		return true
	case *Group:
		return x == nil || nodeEmpty(*x)
	}
	return false
}

// scanSupported reports whether jobs can be computed by facet_scan: a
// facet on the timestamp column renders a non-text value, and runs
// today's statements.
func scanSupported(exact, approx []*facetJob) bool {
	if len(exact)+len(approx) == 0 {
		return false
	}
	for _, j := range append(append([]*facetJob{}, exact...), approx...) {
		if j.spec.Field == "timestamp" {
			return false
		}
	}
	return true
}

// facetScanRows is B = floor(L / facetScanShare / w), at least 0.
func facetScanRows(limit, width int64) int64 {
	if limit <= 0 || width <= 0 || facetScanShare <= 0 {
		return 0
	}
	b := limit / facetScanShare / width
	if facetScanRowsHook != nil {
		b = facetScanRowsHook(b)
	}
	return b
}

// stringSlot is the bytes DuckDB holds for a value before any string
// heap: a string_t or a number.
const stringSlot = 16

// openCoreWidth is the length term of a core column on the open
// segment, which has no footer.
const openCoreWidth = 32

// openFacetWidth is a facet's estimated width a row on the open
// segment: a core column 16 + 32, a promoted number or bool 16, and an
// attribute or promoted string 16 + 4 × S, S the expected event size.
func openFacetWidth(field string, promoted promote.Snapshot, eventSize int64) int64 {
	if f, ok := promoted.Lookup(field); ok && f.Type != promote.TypeString {
		return stringSlot
	}
	if strings.HasPrefix(field, AttributePrefix) {
		return stringSlot + 4*eventSize
	}
	return stringSlot + openCoreWidth
}

// sealedFacetWidth is a facet's estimated width a row on a sealed file:
// 16 plus its column's bytes a row from the footer, at least 32, the
// open segment's figure for a core column. The footer's figure is after
// dictionary encoding, so a column with few long values reads far
// smaller than the strings m holds. A promoted number or bool stored
// typed is 16; an attribute read from the attributes text takes that
// column's figure, which bounds any value extracted from it.
func sealedFacetWidth(field string, promoted promote.Snapshot, f *footer) int64 {
	col := field
	if strings.HasPrefix(field, AttributePrefix) {
		col = colAttributes
		if p, ok := promoted.Lookup(field); ok && f.layout[p.Name] == p.Type.SQLType() {
			if p.Type != promote.TypeString {
				return stringSlot
			}
			col = p.Name
		}
	}
	return stringSlot + max(f.perRow[col], openCoreWidth)
}

// parseDuckDBSize parses a size as current_setting('memory_limit')
// gives it ("122.0 MiB", "1.0 GiB", "976.5 KiB", "512 bytes"). A size of
// 0 or one that does not parse is an error.
func parseDuckDBSize(s string) (int64, error) {
	fields := strings.Fields(s)
	if len(fields) != 2 {
		return 0, fmt.Errorf("unrecognized size %q", s)
	}
	n, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return 0, fmt.Errorf("unrecognized size %q", s)
	}
	units := map[string]float64{
		"bytes": 1, "byte": 1, "B": 1,
		"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40,
		"KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
	}
	u, ok := units[fields[1]]
	if !ok {
		return 0, fmt.Errorf("unrecognized size %q", s)
	}
	v := int64(n * u)
	if v <= 0 {
		return 0, fmt.Errorf("size %q is not positive", s)
	}
	return v, nil
}

// scanCols is the jobs' columns of m for layout.
func scanCols(jobs []*facetJob, promoted promote.Snapshot, layout Layout) ([]scanCol, error) {
	cols := make([]scanCol, 0, len(jobs))
	for _, j := range jobs {
		value, render, err := facetValueSQL(j.spec.Field, promoted, layout)
		if err != nil {
			return nil, err
		}
		k := 0
		if !j.exact {
			k = j.k
		}
		cols = append(cols, scanCol{value: value, render: render, k: k})
	}
	return cols, nil
}

// buildFacetScan is facet_scan over src for layout, m holding at most
// limit rows, with the search's keys when keys is set (the fold), and
// its arguments.
func buildFacetScan(src string, layout Layout, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere, limit int64, keys *foldKeys, match int64) (string, []any, error) {
	ex, err := scanCols(exact, promoted, layout)
	if err != nil {
		return "", nil, err
	}
	ap, err := scanCols(approx, promoted, layout)
	if err != nil {
		return "", nil, err
	}
	where, args, err := facetWhere(base, layout)
	if err != nil {
		return "", nil, err
	}
	for range approx {
		args = append(args, facetExactMaxDistinct, facetExactMaxDistinct)
	}
	if keys != nil {
		args = append(args, keys.places.Args...)
	}
	return facetScanSQL(src, where, ex, ap, limit, keys, match), args, nil
}

// firstQueries is today's first pass on the sample's i-th segment.
func (e *Executor) firstQueries(i int, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere) []*facetQuery {
	var qs []*facetQuery
	if len(exact) > 0 {
		qs = append(qs, e.exactSetQuery(exact, promoted, base))
	}
	for _, j := range approx {
		qs = append(qs, e.phaseAQuery(j, i, promoted, base))
	}
	return qs
}

// firstPass runs the first pass on the sample's i-th segment: facet_scan
// when the filter reads more than time, else, or when facet_scan cannot
// hold the rows, today's statements.
func (e *Executor) firstPass(ctx context.Context, i int, s catalog.Segment, base *segmentWhere, promoted promote.Snapshot, exact, approx []*facetJob) error {
	if facetScanOff || timeOnly(base) || !scanSupported(exact, approx) {
		return e.runFacetQueries(ctx, s, base, e.firstQueries(i, exact, approx, promoted, base))
	}
	if s.State == catalog.StateActive {
		plain, err := e.openFacetScan(ctx, i, s, base, promoted, exact, approx)
		if err != nil || !plain {
			return err
		}
		return e.runFacetQueries(ctx, s, base, e.firstQueries(i, exact, approx, promoted, base))
	}
	return e.sealedFacetScan(ctx, i, s, base, promoted, exact, approx)
}

// openFacetScan runs facet_scan on the open segment, with insertion
// order off for it alone, or facet_positions when m would be over B
// (#329). plain reports that today's statements must run instead: the
// source cannot run facet_scan, the limit is unknown, or a statement
// ran out of memory.
func (e *Executor) openFacetScan(ctx context.Context, i int, s catalog.Segment, base *segmentWhere, promoted promote.Snapshot, exact, approx []*facetJob) (plain bool, err error) {
	release := e.acquireSegment(s.ID)
	defer release()
	if e.active == nil {
		return false, nil
	}
	uq, ok := e.active.(activeUnorderedQuerier)
	if !ok {
		return true, nil
	}
	limit, open, err := e.openLimit(ctx, s.ID)
	if err != nil {
		if skipUnavailable(ctx, s.ID, err) {
			return false, nil
		}
		e.logger.Debug("facet statement: open segment limit unknown; running the facet statements one by one", "segment", s.ID, "error", err)
		return true, nil
	}
	if !open {
		return false, nil
	}
	size := int64(1024)
	if e.sealed != nil && e.sealed.opts.EventSize > 0 {
		size = e.sealed.opts.EventSize
	}
	var w int64
	for _, j := range append(append([]*facetJob{}, exact...), approx...) {
		w += openFacetWidth(j.spec.Field, promoted, size)
	}
	b := facetScanRows(limit, w)
	if b < 1 {
		return e.openFacetPositions(ctx, i, s, base, promoted, exact, approx)
	}
	sqlText, args, err := buildFacetScan("events", nil, exact, approx, promoted, base, b+1, nil, 0)
	if err != nil {
		return false, err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(s.ID, string(formFacetScan)); err != nil {
			if isOOM(err) {
				e.logScanOOM(s.ID, err)
				return true, nil
			}
			return false, err
		}
	}
	var buf *facetScanBuf
	open, err = uq.QueryActiveUnordered(ctx, s.ID, func(rows *sql.Rows) error {
		buf = nil
		got, err := scanFacetScan(rows, len(exact), len(approx))
		if err == nil {
			buf = got
		}
		return err
	}, sqlText, args...)
	if err != nil {
		if skipUnavailable(ctx, s.ID, err) {
			return false, nil
		}
		if isOOM(err) {
			e.logScanOOM(s.ID, err)
			return true, nil
		}
		return false, err
	}
	if !open {
		return false, nil
	}
	if buf.rows > b {
		e.logger.Debug("facet statement over its row bound; counting the facets over the matching rows", "segment", s.ID, "bound", b)
		return e.openFacetPositions(ctx, i, s, base, promoted, exact, approx)
	}
	buf.merge(i, exact, approx)
	return false, nil
}

// openLimit is the open segment's memory_limit, in bytes.
func (e *Executor) openLimit(ctx context.Context, id string) (int64, bool, error) {
	rows, open, err := e.active.QueryActive(ctx, id, "SELECT current_setting('memory_limit')::VARCHAR")
	if err != nil || !open {
		return 0, open, err
	}
	defer rows.Close()
	var v string
	if rows.Next() {
		if err := rows.Scan(&v); err != nil {
			return 0, true, err
		}
	}
	if err := rows.Err(); err != nil {
		return 0, true, err
	}
	n, err := parseDuckDBSize(v)
	return n, true, err
}

func (e *Executor) logScanOOM(id string, err error) {
	e.logger.Warn("facet statement ran out of memory; running the facet statements one by one", "segment", id, "error", err)
}

// facetScanRoute is how a sealed facets try ended.
type facetScanRoute int

const (
	// routeScan: facet_scan's rows are in the buffer.
	routeScan facetScanRoute = iota
	// routePlain: today's statements ran in the same grant.
	routePlain
	// routeOOM: facet_scan ran out of memory; today's statements run
	// under a grant of their own.
	routeOOM
)

// sealedFacetScan runs the first pass on a sealed segment under one
// shared grant: facet_scan with insertion order off for it alone, or
// in the same grant facet_positions (#329), when the try may not spill
// or m would be over B. A facet_scan or facet_positions that runs out
// of memory is not retried with the whole pool: today's statements run
// under a grant of their own, with today's retry and split.
func (e *Executor) sealedFacetScan(ctx context.Context, i int, s catalog.Segment, base *segmentWhere, promoted promote.Snapshot, exact, approx []*facetJob) error {
	if !s.LocalPath.Valid {
		return nil
	}
	qs := e.firstQueries(i, exact, approx, promoted, base)
	var (
		shared       sharedTry
		route        facetScanRoute
		buf          *facetScanBuf
		bounded      bool
		limit, spill int64
	)
	mb := e.beginMatch(ctx, s, base)
	defer mb.end()
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formFacets, agg: true,
		reads:  queriesReads(qs),
		tried:  shared.record,
		limits: func(l, sp int64) { limit, spill, bounded = l, sp, true },
		keep:   mb.keep,
		// m is base's rows; the facet statements' WHERE is base's too.
		where: base.forLayout,
		// facet_scan's rows on no matching row: a count of 0 and empty
		// counts. The match cache gets no entry: there was no grant to
		// keep part of.
		skipped: func(*footer) {
			route, buf = routeScan, newFacetScanBuf(len(exact), len(approx))
		},
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			tryBounded, tryLimit := bounded, limit
			bounded = false
			route, buf = routeScan, nil
			mb.reset()
			runPlain := func() (bool, error) {
				route = routePlain
				return false, e.runSharedQueries(ctx, conn, seg, f, qs)
			}
			// runPositions counts the facets over the matching rows in
			// one statement in the same grant (#329): it holds no rows
			// in a CTE, so it needs neither B nor a spill. Out of
			// memory, today's statements run under a grant of their own.
			// In the bitmap form it also returns the matching rows for
			// the cache (#332), which replace facet_scan's over().
			runPositions := func() (bool, error) {
				if facetPositionsOff {
					return runPlain()
				}
				got, err := e.execFacetPositions(ctx, conn, seg, f, exact, approx, promoted, base, mb)
				switch {
				case isOOM(err):
					route = routeOOM
					e.logPositionsOOM(seg.ID, err)
					return false, nil
				case err != nil:
					return false, err
				}
				route, buf = routeScan, got
				mb.found(got)
				return false, nil
			}
			if tryBounded && spill == 0 {
				return runPositions()
			}
			if !tryBounded {
				// No pool: the instance's own limit.
				l, err := connLimit(ctx, conn)
				if err != nil {
					return runPositions()
				}
				tryLimit = l
			}
			var w int64
			for _, j := range append(append([]*facetJob{}, exact...), approx...) {
				w += sealedFacetWidth(j.spec.Field, promoted, f)
			}
			match := mb.cap(f)
			if match > 0 {
				w += matchScanRowBytes
			}
			b := facetScanRows(tryLimit, w)
			if b < 1 {
				return runPositions()
			}
			got, err := e.execFacetScan(ctx, conn, seg, f, exact, approx, promoted, base, b, nil, match)
			switch {
			case errors.Is(err, errFacetScanReset):
				return false, err
			case isOOM(err):
				route = routeOOM
				e.logScanOOM(seg.ID, err)
				return false, nil
			case err != nil:
				return false, err
			}
			if got.rows > b {
				e.logger.Debug("facet statement over its row bound; counting the facets over the matching rows", "segment", seg.ID, "bound", b)
				mb.over()
				return runPositions()
			}
			buf = got
			mb.found(got)
			return false, nil
		},
	})
	mb.done(err)
	if err != nil {
		if skipSealed(ctx, err) {
			return nil
		}
		if errors.Is(err, errFacetScanReset) {
			return e.runFacetQueries(ctx, s, base, e.firstQueries(i, exact, approx, promoted, base))
		}
		if errors.Is(err, ErrSealedReadOutOfMemory) {
			// Only a test hook gets here: run's own out-of-memory errors
			// do not reach runSealed.
			e.logScanOOM(s.ID, err)
			return e.runFacetQueries(ctx, s, base, e.firstQueries(i, exact, approx, promoted, base))
		}
		return err
	}
	switch route {
	case routeScan:
		if buf != nil {
			buf.merge(i, exact, approx)
		}
		return nil
	case routeOOM:
		return e.runFacetQueries(ctx, s, base, e.firstQueries(i, exact, approx, promoted, base))
	}
	return e.retryFailed(ctx, s, base, qs, shared)
}

// execFacetScan runs facet_scan, m holding at most b + 1 rows, on a
// sealed request's statement connection with insertion order off for
// it alone; with keys, the fold. A SET or reset that fails closes the
// session's instance (its lock is held) and gives errFacetScanReset;
// the rows are thrown away.
func (e *Executor) execFacetScan(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere, b int64, keys *foldKeys, match int64) (*facetScanBuf, error) {
	src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(seg.LocalPath.String))
	form := formFacetScan
	if keys != nil || match > 0 {
		src = parquetSource(seg.LocalPath.String)
	}
	if keys != nil {
		form = formFold
	}
	// Over B the rows are thrown away, so they are asked for only up to
	// B (#332).
	if match > b {
		match = b
	}
	sqlText, args, err := buildFacetScan(src, f.layout, exact, approx, promoted, base, b+1, keys, match)
	if err != nil {
		return nil, err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(seg.ID, string(form)); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sess := sessionFrom(ctx)
	if _, err := conn.ExecContext(ctx, facetUnorderedSQL); err != nil {
		if sess != nil {
			sess.closeLocked()
		}
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		e.logger.Warn("turning insertion order off failed; reopening the sealed reader", "segment", seg.ID, "error", err)
		return nil, errFacetScanReset
	}
	var buf *facetScanBuf
	qerr := ctx.Err()
	if qerr == nil {
		var rows *sql.Rows
		rows, qerr = conn.QueryContext(ctx, sqlText, args...)
		if qerr == nil {
			buf, qerr = scanFacetScan(rows, len(exact), len(approx))
			if cerr := rows.Close(); qerr == nil {
				qerr = cerr
			}
			if qerr == nil && match > 0 {
				buf.matched = buf.rows <= match && buf.packed
			}
		}
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), facetResetTimeout)
	defer cancel()
	if _, err := conn.ExecContext(rctx, facetResetUnorderedSQL); err != nil {
		if sess != nil {
			sess.closeLocked()
		}
		if qerr != nil && !isOOM(qerr) {
			return nil, qerr
		}
		if qerr != nil {
			e.logger.Warn("turning insertion order back on failed after the facet statement ran out of memory; reopening the sealed reader", "segment", seg.ID, "error", err, "statement_error", qerr)
		} else {
			e.logger.Warn("turning insertion order back on failed; reopening the sealed reader", "segment", seg.ID, "error", err)
		}
		return nil, errFacetScanReset
	}
	if qerr != nil {
		return nil, qerr
	}
	return buf, nil
}

// connLimit is the memory_limit of conn's instance, in bytes.
func connLimit(ctx context.Context, conn *sql.Conn) (int64, error) {
	var v string
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('memory_limit')::VARCHAR").Scan(&v); err != nil {
		return 0, err
	}
	return parseDuckDBSize(v)
}

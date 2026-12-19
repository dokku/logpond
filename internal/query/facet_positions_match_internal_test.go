package query

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #332, #349: facet_positions in the bitmap form returns the matching
// rows for the match cache: one t 6 row of "position:time" pairs in
// position order.

// With match positive, the bitmap form adds the first time to lp_k and
// lp_bm and t 6, gated on the matching rows' count, and no arguments:
// in ag with an approximate facet, else a pass of its own whose join's
// build side is gated (#360). The clause form adds nothing. No branch
// returns a bitmap (#349).
func TestFacetPositionsSQL_Match(t *testing.T) {
	where := " WHERE a = ? AND b = ?"
	wargs := []any{"x", 2}
	col := func(v string) scanCol { return scanCol{value: v, render: func(s string) string { return s }, k: 7} }
	for _, bitmap := range []bool{true, false} {
		for _, approx := range [][]scanCol{{col("host")}, nil} {
			base, baseArgs := facetPositionsSQL("src", where, wargs, bitmap, []scanCol{col("service")}, approx, 0)
			sqlText, args := facetPositionsSQL("src", where, wargs, bitmap, []scanCol{col("service")}, approx, 131072)
			label := fmt.Sprintf("bitmap %v, %d approximate", bitmap, len(approx))
			if !reflect.DeepEqual(args, baseArgs) {
				t.Errorf("%s: args %v, want %v", label, args, baseArgs)
			}
			if !bitmap {
				if sqlText != base {
					t.Errorf("%s: the clause form changed with match:\n%s", label, strings.TrimPrefix(sqlText, base))
				}
				continue
			}
			for _, want := range []string{`COUNT(*) AS lp_kn, MIN(epoch_ms("timestamp")) AS lp_kt0 FROM src WHERE`,
				"lp_bm AS MATERIALIZED (SELECT COALESCE(SUM(lp_kn), 0)::BIGINT AS lp_n, MIN(lp_kt0) AS lp_t0 FROM lp_k)"} {
				if !strings.Contains(sqlText, want) {
					t.Errorf("%s: no %q:\n%s", label, want, sqlText)
				}
			}
			for _, none := range []string{"lp_kt0", "lp_t0", "lp_r6", "lp_g", "SELECT 6"} {
				if strings.Contains(base, none) {
					t.Errorf("%s: match 0 holds %q:\n%s", label, none, base)
				}
			}
			i := strings.Index(sqlText, " UNION ALL SELECT 6, 1, ")
			if i < 0 {
				t.Fatalf("%s: no t 6:\n%s", label, sqlText)
			}
			branch := sqlText[i:]
			if strings.Contains(branch, "SELECT 7") || strings.Contains(branch, "to_base64") || strings.Contains(branch, "?") || strings.Contains(sqlText, "bitstring_agg(file_row_number,") {
				t.Errorf("%s: t 6 branch %q", label, branch)
			}
			if len(approx) > 0 {
				if branch != " UNION ALL SELECT 6, 1, lp_r6, lp_c6, lp_t6, NULL FROM ag" ||
					!strings.Contains(sqlText, "string_agg(lp_frn::VARCHAR || ':' || (lp_ms - lp_gt0)::VARCHAR, ',' ORDER BY lp_frn) FILTER (WHERE lp_gn <= 131072) AS lp_r6, COUNT(*) FILTER (WHERE lp_gn <= 131072) AS lp_c6, ANY_VALUE(lp_gt0) FILTER (WHERE lp_gn <= 131072) AS lp_t6 FROM (") ||
					!strings.Contains(sqlText, ") lp_g), gs AS") {
					t.Errorf("%s: t 6 not in ag:\n%s", label, sqlText)
				}
				continue
			}
			if !strings.HasPrefix(branch, " UNION ALL SELECT 6, 1, string_agg(lp_frn::VARCHAR || ':' || (lp_ms - lp_t0)::VARCHAR, ',' ORDER BY lp_frn), COUNT(*)") ||
				!strings.HasSuffix(branch, " FROM src JOIN (SELECT lp_k, lp_b FROM lp_k WHERE (SELECT lp_n FROM lp_bm) <= 131072) lp_k ON lp_k.lp_k = file_row_number >> 17 WHERE get_bit(lp_k.lp_b, (file_row_number & 131071)::INTEGER) = 1)") {
				t.Errorf("%s: t 6 branch %q", label, branch)
			}
		}
	}
}

// The pairs parse into exactly as many rows as counted, in strictly
// increasing positions; anything else keeps nothing, and never panics.
func TestParseMatches(t *testing.T) {
	ns := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	for _, c := range []struct {
		name    string
		pairs   sql.NullString
		n       int64
		ok      bool
		pos, ms []int64
	}{
		{"rows", ns("1:5,3:0,6:12"), 3, true, []int64{1, 3, 6}, []int64{1005, 1000, 1012}},
		{"one row", ns("0:0"), 1, true, []int64{0}, []int64{1000}},
		{"none", sql.NullString{}, 0, true, nil, nil},
		{"none, empty text", ns(""), 0, true, nil, nil},
		{"none counted but one pair", ns("1:1"), 0, false, nil, nil},
		{"NULL pairs but counted (a row with no time)", sql.NullString{}, 2, false, nil, nil},
		{"fewer pairs than counted (a row with no time)", ns("1:1,2:2"), 3, false, nil, nil},
		{"more pairs than counted", ns("1:1,2:2,3:3"), 2, false, nil, nil},
		{"a position out of order", ns("3:1,1:2"), 2, false, nil, nil},
		{"a repeated position", ns("3:1,3:2"), 2, false, nil, nil},
		{"the largest position", ns("4294967295:1"), 1, true, []int64{math.MaxUint32}, []int64{1001}},
		{"a position past uint32", ns("4294967296:1"), 1, false, nil, nil},
		{"a negative position", ns("-1:1"), 1, false, nil, nil},
		{"no time", ns("1"), 1, false, nil, nil},
		{"an empty time", ns("1:"), 1, false, nil, nil},
		{"an empty position", ns(":1"), 1, false, nil, nil},
		{"an empty pair", ns("1:1,"), 2, false, nil, nil},
		{"not a number", ns("1:x"), 1, false, nil, nil},
		{"negative count", ns("1:1"), -1, false, nil, nil},
		{"an offset past int32", ns("1:1,2:2147483648"), 2, false, nil, nil},
		{"the largest int32 offset", ns("1:1,2:2147483647"), 2, true, []int64{1, 2}, []int64{1001, 1000 + 2147483647}},
		{"a negative offset", ns("1:-1"), 1, false, nil, nil},
	} {
		b := newFacetScanBuf(0, 0)
		ok := b.parseMatches(c.pairs, 1000, c.n)
		pos, ms := b.m.unpack()
		if ok != c.ok || !reflect.DeepEqual(pos, c.pos) || !reflect.DeepEqual(ms, c.ms) {
			t.Errorf("%s: ok %v pos %v ms %v, want %v %v %v", c.name, ok, pos, ms, c.ok, c.pos, c.ms)
		}
		if ok && c.n > 0 && (int64(cap(b.m.pos)) != c.n || int64(cap(b.m.ms)) != c.n) {
			t.Errorf("%s: capacity %d/%d, want %d", c.name, cap(b.m.pos), cap(b.m.ms), c.n)
		}
	}
}

// facet_positions' matches are facet_scan's, as a set, for a body and a
// JSON clause and for none matching; none come back when more match than
// asked; and a row with no time leaves the text short of its count.
func TestFacetPositions_MatchesSameAsFacetScan(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "256MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	dir := t.TempDir()
	mk := func(name, ts string, n int) string {
		path := filepath.Join(dir, name+".parquet")
		if _, err := db.ExecContext(ctx, `CREATE OR REPLACE TABLE ev AS SELECT `+ts+` AS "timestamp", ['api','web'][i % 2 + 1] AS service,
			'h' || (i % 5) AS host, '{"n":' || (i % 4) || '}' AS attributes,
			CASE WHEN i % 3 = 0 THEN 'needle ' ELSE 'hay ' END || i AS message, 'r ' || i AS raw FROM range(`+strconv.Itoa(n)+`) r(i)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, "COPY ev TO '"+path+"' (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
		return path
	}
	svc := &facetJob{spec: FacetSpec{Field: "service"}, exact: true}
	host := &facetJob{spec: FacetSpec{Field: "host"}, k: 5}
	run := func(sqlText string, args []any) *facetScanBuf {
		t.Helper()
		rows, err := db.QueryContext(ctx, sqlText, args...)
		if err != nil {
			t.Fatalf("%v\n%s", err, sqlText)
		}
		defer rows.Close()
		b, err := scanFacetScan(rows, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	pairs := func(b *facetScanBuf) []string {
		pos, ms := b.m.unpack()
		out := make([]string, len(pos))
		for i := range pos {
			out[i] = fmt.Sprintf("%d@%d", pos[i], ms[i])
		}
		sort.Strings(out)
		return out
	}
	where := func(filter Node, search string) *segmentWhere {
		var tail []Compiled
		if search != "" {
			tail = append(tail, CompileSearch(search))
		}
		w, err := newSegmentWhere(filter, promote.Snapshot{}, nil, tail...)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	positions := func(file string, w *segmentWhere, match int64) *facetScanBuf {
		t.Helper()
		sqlText, args, err := buildFacetPositions(parquetSource(file), nil, true, []*facetJob{svc}, []*facetJob{host}, promote.Snapshot{}, w, match)
		if err != nil {
			t.Fatal(err)
		}
		return run(sqlText, args)
	}
	// Two file sizes, one not a whole number of bitmap bytes.
	files := []struct {
		path string
		n    int64
	}{
		{mk("seg", "TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i * 7)", 3000), 3000},
		{mk("odd", "TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i * 7)", 3003), 3003},
	}
	for _, c := range []struct {
		name string
		w    *segmentWhere
	}{
		{"body", where(nil, "needle")},
		{"JSON", where(Leaf{Field: "attributes.n", Op: OpEq, Value: "1"}, "")},
		{"no match", where(nil, "nosuchword")},
	} {
		for _, file := range files {
			path := file.path
			name := fmt.Sprintf("%s, %d rows", c.name, file.n)
			sqlText, args, err := buildFacetScan(parquetSource(path), nil, []*facetJob{svc}, []*facetJob{host}, promote.Snapshot{}, c.w, 1_000_000, nil, matchRowsCap)
			if err != nil {
				t.Fatal(err)
			}
			want := run(sqlText, args)
			got := positions(path, c.w, matchRowsCap)
			if !want.packed || !got.packed || int64(got.m.len()) != got.rows || !reflect.DeepEqual(pairs(got), pairs(want)) {
				t.Errorf("%s: matches %v (packed %v, %d rows), want %v (packed %v)", name, pairs(got), got.packed, got.rows, pairs(want), want.packed)
			}
			if c.name == "no match" {
				continue
			}
			if got.m.len() == 0 {
				t.Errorf("%s: no rows matched", name)
			}
			if short := positions(path, c.w, got.rows-1); short.m.len() != 0 || short.rows != got.rows {
				t.Errorf("%s: asked for fewer than match, got %d pairs of %d rows", name, short.m.len(), short.rows)
			}
		}
	}
	nulls := mk("nulls", "CASE WHEN i = 3 THEN NULL ELSE TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i) END", 3000)
	if got := positions(nulls, where(nil, "needle"), matchRowsCap); got.packed || got.m.len() != 0 {
		t.Errorf("a row with no time: packed %v, %d pairs of %d rows; want none", got.packed, got.m.len(), got.rows)
	}
	// Times more than int32 milliseconds (24.8 days) apart, here 34.7 days,
	// do not pack, in either statement: the segment keeps no matches.
	wide := mk("wide", "TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i * 1000000)", 3000)
	if got := positions(wide, where(nil, "needle"), matchRowsCap); got.packed || got.m.len() != 0 || got.rows != 1000 {
		t.Errorf("facet_positions over a wide span: packed %v, %d pairs of %d rows; want none of 1000", got.packed, got.m.len(), got.rows)
	}
	sqlText, args, err := buildFacetScan(parquetSource(wide), nil, []*facetJob{svc}, []*facetJob{host}, promote.Snapshot{}, where(nil, "needle"), 1_000_000, nil, matchRowsCap)
	if err != nil {
		t.Fatal(err)
	}
	if got := run(sqlText, args); got.packed || got.m.len() != 0 || got.rows != 1000 {
		t.Errorf("facet_scan over a wide span: packed %v, %d pairs of %d rows; want none of 1000", got.packed, got.m.len(), got.rows)
	}
}

// Rows pack into 8 bytes each from the earliest time; a position past
// uint32 or a span past int32 milliseconds packs nothing.
func TestPackMatches(t *testing.T) {
	const day = int64(24 * 60 * 60 * 1000)
	for _, c := range []struct {
		name    string
		pos, ms []int64
		ok      bool
	}{
		{"rows", []int64{5, 1, 9}, []int64{1_700_000_000_300, 1_700_000_000_100, 1_700_000_000_200}, true},
		{"none", nil, nil, true},
		{"the widest span", []int64{0, 1}, []int64{day, day + math.MaxInt32}, true},
		{"a span past int32 milliseconds", []int64{0, 1}, []int64{day, day + math.MaxInt32 + 1}, false},
		{"25 days", []int64{0, 1}, []int64{0, 25 * day}, false},
		{"the largest position", []int64{math.MaxUint32}, []int64{1}, true},
		{"a position past uint32", []int64{0, math.MaxUint32 + 1}, []int64{1, 1}, false},
		{"a negative position", []int64{-1}, []int64{1}, false},
		{"lengths differ", []int64{1, 2}, []int64{1}, false},
	} {
		r, ok := packMatches(c.pos, c.ms)
		pos, ms := r.unpack()
		switch {
		case ok != c.ok:
			t.Errorf("%s: ok %v, want %v", c.name, ok, c.ok)
		case !ok && r.len() != 0:
			t.Errorf("%s: packed %d rows, want none", c.name, r.len())
		case ok && (!reflect.DeepEqual(pos, c.pos) || !reflect.DeepEqual(ms, c.ms)):
			t.Errorf("%s: %v %v, want %v %v", c.name, pos, ms, c.pos, c.ms)
		case ok && len(c.pos) > 0 && r.base != slices.Min(c.ms):
			t.Errorf("%s: base %d, want the earliest time", c.name, r.base)
		}
	}
}

// unpack is r's rows as positions and times in epoch milliseconds.
func (r matchRows) unpack() (pos, ms []int64) {
	for i := range r.pos {
		pos, ms = append(pos, int64(r.pos[i])), append(ms, r.msAt(i))
	}
	return pos, ms
}

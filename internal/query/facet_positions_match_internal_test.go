package query

import (
	"context"
	"database/sql"
	"encoding/base64"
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

// #332: facet_positions in the bitmap form returns the matching rows for
// the match cache: a t 6 row of times in position order and a t 7 row
// holding the bitmap.

// With match positive, the bitmap form adds the first time to lp_bm and
// a t 6 and a t 7 branch, gated on the matching rows' count, and no
// arguments; the clause form adds nothing.
func TestFacetPositionsSQL_Match(t *testing.T) {
	where := " WHERE a = ? AND b = ?"
	wargs := []any{"x", 2}
	col := func(v string) scanCol { return scanCol{value: v, render: func(s string) string { return s }, k: 7} }
	for _, bitmap := range []bool{true, false} {
		for _, approx := range [][]scanCol{{col("host")}, nil} {
			base, baseArgs := facetPositionsSQL("src", where, wargs, bitmap, 100, []scanCol{col("service")}, approx, 0)
			sqlText, args := facetPositionsSQL("src", where, wargs, bitmap, 100, []scanCol{col("service")}, approx, 131072)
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
			t0 := `, MIN(epoch_ms("timestamp")) AS lp_t0`
			if !strings.Contains(sqlText, "COUNT(*) AS lp_n"+t0+" FROM src WHERE") {
				t.Errorf("%s: lp_bm has no first time:\n%s", label, sqlText)
			}
			branch := strings.TrimPrefix(strings.Replace(sqlText, t0, "", 1), base)
			if branch == sqlText || !strings.HasPrefix(branch, " UNION ALL SELECT 6, 1, string_agg(") ||
				!strings.Contains(branch, " UNION ALL SELECT 7, 0, to_base64(lp_b::BLOB), lp_n, bit_length(lp_b)") ||
				!strings.Contains(branch, "WHERE (SELECT lp_n FROM lp_bm) <= 131072)") || !strings.Contains(branch, "FROM lp_bm WHERE lp_n <= 131072") || strings.Contains(branch, "?") {
				t.Errorf("%s: t 6 branch %q", label, branch)
			}
		}
	}
}

// The bitmap and the times parse into exactly as many rows as counted;
// anything else keeps nothing, and never panics.
func TestParseMatches(t *testing.T) {
	ns := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	// enc is bitmap text such as "0101" as DuckDB sends it: base64 of its
	// bytes, padded with leading zero bits to whole bytes.
	enc := func(bits string) (sql.NullString, int64) {
		if bits == "" {
			return sql.NullString{}, 0
		}
		pad := (8 - len(bits)%8) % 8
		full := strings.Repeat("0", pad) + bits
		raw := make([]byte, len(full)/8)
		for i, c := range full {
			if c == '1' {
				raw[i/8] |= 0x80 >> (i % 8)
			}
		}
		return ns(base64.StdEncoding.EncodeToString(raw)), int64(len(bits))
	}
	for _, c := range []struct {
		name    string
		bits    string
		offsets sql.NullString
		n       int64
		ok      bool
		pos, ms []int64
	}{
		{"rows", "0101001", ns("5,0,12"), 3, true, []int64{1, 3, 6}, []int64{1005, 1000, 1012}},
		{"rows past a byte", "0000000001000000001", ns("7,3"), 2, true, []int64{9, 18}, []int64{1007, 1003}},
		{"whole bytes", "1000000000000001", ns("1,2"), 2, true, []int64{0, 15}, []int64{1001, 1002}},
		{"none", "", sql.NullString{}, 0, true, nil, nil},
		{"none, a zero bitmap", "0000", sql.NullString{}, 0, true, nil, nil},
		{"none counted but one marked", "0100", sql.NullString{}, 0, false, nil, nil},
		{"none counted but one marked and timed", "0100", ns("1"), 0, false, nil, nil},
		{"NULL times but counted", "011", sql.NullString{}, 2, false, nil, nil},
		{"no bitmap but counted", "", ns("1"), 1, false, nil, nil},
		{"fewer times than marked rows (a row with no time)", "0111", ns("1,2"), 3, false, nil, nil},
		{"more times than marked rows", "0110", ns("1,2,3"), 2, false, nil, nil},
		{"more marked rows than counted", "0111", ns("1,2,3"), 2, false, nil, nil},
		{"fewer marked rows than counted", "0100", ns("1"), 2, false, nil, nil},
		{"not a number", "01", ns("x"), 1, false, nil, nil},
		{"empty time", "011", ns("1,"), 2, false, nil, nil},
		{"negative count", "01", ns("1"), -1, false, nil, nil},
		{"an offset past int32", "011", ns("1,2147483648"), 2, false, nil, nil},
		{"the largest int32 offset", "011", ns("1,2147483647"), 2, true, []int64{1, 2}, []int64{1001, 1000 + 2147483647}},
		{"a negative offset", "01", ns("-1"), 1, false, nil, nil},
	} {
		bits, blen := enc(c.bits)
		b := newFacetScanBuf(0, 0)
		ok := b.parseMatches(bits, blen, c.offsets, 1000, c.n)
		pos, ms := b.m.unpack()
		if ok != c.ok || !reflect.DeepEqual(pos, c.pos) || !reflect.DeepEqual(ms, c.ms) {
			t.Errorf("%s: ok %v pos %v ms %v, want %v %v %v", c.name, ok, pos, ms, c.ok, c.pos, c.ms)
		}
		if ok && c.n > 0 && (int64(cap(b.m.pos)) != c.n || int64(cap(b.m.ms)) != c.n) {
			t.Errorf("%s: capacity %d/%d, want %d", c.name, cap(b.m.pos), cap(b.m.ms), c.n)
		}
	}
	// A malformed bitmap keeps nothing: not base64, the wrong number of
	// bytes for its length, a padding bit set, a negative length.
	for _, c := range []struct {
		name string
		bits sql.NullString
		blen int64
	}{
		{"not base64", ns("!!"), 3},
		{"too few bytes", ns(base64.StdEncoding.EncodeToString([]byte{0x05})), 9},
		{"too many bytes", ns(base64.StdEncoding.EncodeToString([]byte{0x00, 0x05})), 4},
		{"a padding bit set", ns(base64.StdEncoding.EncodeToString([]byte{0x85})), 4},
		{"a negative length", ns(base64.StdEncoding.EncodeToString([]byte{0x05})), -4},
	} {
		b := newFacetScanBuf(0, 0)
		if b.parseMatches(c.bits, c.blen, ns("1,2"), 1000, 2) || b.m.len() != 0 {
			t.Errorf("%s: kept %d rows, want none", c.name, b.m.len())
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
	positions := func(file string, n int64, w *segmentWhere, match int64) *facetScanBuf {
		t.Helper()
		sqlText, args, err := buildFacetPositions(parquetSource(file), nil, true, n, []*facetJob{svc}, []*facetJob{host}, promote.Snapshot{}, w, match)
		if err != nil {
			t.Fatal(err)
		}
		return run(sqlText, args)
	}
	// 3,003 rows leave the bitmap's first byte 5 bits of padding.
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
			got := positions(path, file.n, c.w, matchRowsCap)
			if !want.packed || !got.packed || int64(got.m.len()) != got.rows || !reflect.DeepEqual(pairs(got), pairs(want)) {
				t.Errorf("%s: matches %v (packed %v, %d rows), want %v (packed %v)", name, pairs(got), got.packed, got.rows, pairs(want), want.packed)
			}
			if c.name == "no match" {
				continue
			}
			if got.m.len() == 0 {
				t.Errorf("%s: no rows matched", name)
			}
			if short := positions(path, file.n, c.w, got.rows-1); short.m.len() != 0 || short.rows != got.rows {
				t.Errorf("%s: asked for fewer than match, got %d pairs of %d rows", name, short.m.len(), short.rows)
			}
		}
	}
	nulls := mk("nulls", "CASE WHEN i = 3 THEN NULL ELSE TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i) END", 3000)
	if got := positions(nulls, 3000, where(nil, "needle"), matchRowsCap); got.packed || got.m.len() != 0 {
		t.Errorf("a row with no time: packed %v, %d pairs of %d rows; want none", got.packed, got.m.len(), got.rows)
	}
	// Times more than int32 milliseconds (24.8 days) apart, here 34.7 days,
	// do not pack, in either statement: the segment keeps no matches.
	wide := mk("wide", "TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i * 1000000)", 3000)
	if got := positions(wide, 3000, where(nil, "needle"), matchRowsCap); got.packed || got.m.len() != 0 || got.rows != 1000 {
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

package query

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// facet_positions uses the bitmap when the clause reads any of message,
// raw or attributes as JSON that no facet reads, on a file of at most
// 1,000,000,000 rows (#329).
func TestPositionsBitmap(t *testing.T) {
	body := readSet{colMessage: readFilter, colRaw: readFilter}
	json := readSet{colAttributes: readJSON}
	attrFacet := readSet{colAttributes: readJSON}
	for _, c := range []struct {
		name           string
		clause, facets readSet
		rows           int64
		want           bool
	}{
		{"body clause", body, nil, 1000, true},
		{"body clause, attribute facet", body, attrFacet, 1000, true},
		{"body clause, message facet", readSet{colMessage: readFilter}, readSet{colMessage: readSelect}, 1000, false},
		{"plain clause", nil, nil, 1000, false},
		{"plain clause, attribute facet", nil, attrFacet, 1000, false},
		{"JSON clause, core facets", json, nil, 1000, true},
		{"JSON clause, attribute facet", json, attrFacet, 1000, false},
		{"body and JSON clause, attribute facet", body.union(readSet{colAttributes: readJSON}), attrFacet, 1000, true},
		{"body clause at the bound", body, nil, positionsMaxRows, true},
		{"body clause over the bound", body, nil, positionsMaxRows + 1, false},
		{"body clause, no rows known", body, nil, 0, false},
	} {
		if got := positionsBitmap(c.clause, c.facets, c.rows); got != c.want {
			t.Errorf("%s: bitmap %v, want %v", c.name, got, c.want)
		}
	}
}

// The thresholds and K are written into the statement, so its arguments
// are the clause's alone: once with the bitmap, else once a pass that
// reads the rows, in the statement's order.
func TestFacetPositionsSQL_Args(t *testing.T) {
	where := " WHERE a = ? AND b = ?"
	wargs := []any{"x", 2}
	col := func(v string) scanCol { return scanCol{value: v, render: func(s string) string { return s }, k: 7} }
	exact := []scanCol{col("service")}
	approx := []scanCol{col("host")}
	for _, c := range []struct {
		name          string
		bitmap        bool
		exact, approx []scanCol
		want          []any
		clauses       int
	}{
		{"bitmap", true, exact, approx, wargs, 1},
		{"bitmap, exact only", true, exact, nil, wargs, 1},
		{"clause", false, exact, approx, []any{"x", 2, "x", 2}, 2},
		{"clause, approximate only", false, nil, approx, []any{"x", 2, "x", 2}, 2},
		{"clause, exact only", false, exact, nil, wargs, 1},
	} {
		sqlText, args := facetPositionsSQL("src", where, wargs, c.bitmap, c.exact, c.approx, 0)
		if !reflect.DeepEqual(args, c.want) {
			t.Errorf("%s: args %v, want %v", c.name, args, c.want)
		}
		if n := strings.Count(sqlText, "?"); n != len(args) {
			t.Errorf("%s: %d placeholders, %d args", c.name, n, len(args))
		}
		if n := strings.Count(sqlText, where); n != c.clauses {
			t.Errorf("%s: the clause %d times, want %d", c.name, n, c.clauses)
		}
		// The bitmap form's clause is lp_k's, one block bitmap a block.
		if got := strings.Contains(sqlText, "lp_k AS MATERIALIZED (SELECT file_row_number >> 17 AS lp_k, bitstring_agg(file_row_number & 131071, 0, 131071) AS lp_b, COUNT(*) AS lp_kn FROM src"+where+" GROUP BY lp_k)"); got != c.bitmap {
			t.Errorf("%s: block bitmaps in the statement %v, want %v:\n%s", c.name, got, c.bitmap, sqlText)
		}
	}
}

// facet_positions gives facet_scan's rows, in either form, for exact-only,
// approximate-only and mixed requests, with every value counted and with
// the top list's alone (a small K and maximum), for body, plain and JSON
// clauses and for a clause matching no row.
func TestFacetPositions_SameAsFacetScan(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "256MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	path := filepath.Join(t.TempDir(), "seg.parquet")
	// host and attributes.k have values of distinct counts, so the top
	// lists hold no ties, and are NULL on some rows.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ev AS SELECT ['api','web','db'][i % 3 + 1] AS service, ['info','warn'][i % 2 + 1] AS level,
		'default' AS source, CASE WHEN i % 7 <> 0 THEN 'h' || floor(sqrt(i % 400))::BIGINT END AS host,
		CASE WHEN i % 11 = 0 THEN '{"n":' || (i % 4) || '}' ELSE '{"k":"v' || floor(sqrt(i % 900))::BIGINT || '","n":' || (i % 4) || '}' END AS attributes,
		CASE WHEN i % 5 = 0 THEN 'needle ' ELSE 'hay ' END || i AS message, 'r ' || i AS raw FROM range(20000) r(i)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "COPY ev TO '"+path+"' (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "SET threads = 1"); err != nil {
		t.Fatal(err)
	}
	type clause struct {
		name   string
		filter Node
		search string
	}
	clauses := []clause{
		{"body", nil, "needle"},
		{"plain", Leaf{Field: "level", Op: OpEq, Value: "info"}, ""},
		{"JSON", Leaf{Field: "attributes.n", Op: OpEq, Value: "1"}, ""},
		{"body and JSON", Leaf{Field: "attributes.n", Op: OpNeq, Value: "1"}, "needle"},
		{"no match", nil, "nosuchword"},
	}
	svc := &facetJob{spec: FacetSpec{Field: "service"}, exact: true}
	lvl := &facetJob{spec: FacetSpec{Field: "level"}, exact: true}
	host := &facetJob{spec: FacetSpec{Field: "host"}, k: 5}
	k := &facetJob{spec: FacetSpec{Field: "attributes.k"}, k: 5}
	sets := []struct {
		name          string
		exact, approx []*facetJob
	}{
		{"mixed", []*facetJob{svc, lvl}, []*facetJob{host, k}},
		{"exact only", []*facetJob{svc, lvl}, nil},
		{"approximate only", nil, []*facetJob{host, k}},
	}
	run := func(sqlText string, args []any, nExact, nApprox int) *facetScanBuf {
		t.Helper()
		rows, err := db.QueryContext(ctx, sqlText, args...)
		if err != nil {
			t.Fatalf("%v\n%s", err, sqlText)
		}
		defer rows.Close()
		b, err := scanFacetScan(rows, nExact, nApprox)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for _, exactMax := range []int64{10_000, 10} {
		old := facetExactMaxDistinct
		facetExactMaxDistinct = exactMax
		for _, c := range clauses {
			var tail []Compiled
			if c.search != "" {
				tail = append(tail, CompileSearch(c.search))
			}
			w, err := newSegmentWhere(c.filter, promote.Snapshot{}, nil, tail...)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range sets {
				sqlText, args, err := buildFacetScan("read_parquet('"+path+"')", nil, s.exact, s.approx, promote.Snapshot{}, w, 1_000_000, nil, 0)
				if err != nil {
					t.Fatal(err)
				}
				want := run(sqlText, args, len(s.exact), len(s.approx))
				for _, bitmap := range []bool{true, false} {
					label := fmt.Sprintf("max %d, %s clause, %s, bitmap %v", exactMax, c.name, s.name, bitmap)
					sqlText, args, err := buildFacetPositions(parquetSource(path), nil, bitmap, s.exact, s.approx, promote.Snapshot{}, w, 0)
					if err != nil {
						t.Fatal(err)
					}
					got := run(sqlText, args, len(s.exact), len(s.approx))
					if !reflect.DeepEqual(got, want) {
						t.Errorf("%s:\n got %+v\nwant %+v", label, got, want)
					}
					if c.name != "no match" && got.rows == 0 {
						t.Errorf("%s: no rows matched", label)
					}
				}
			}
		}
		facetExactMaxDistinct = old
	}
}

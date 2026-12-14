package query

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The fold scans its source once, and its page is a TOP_N over m with
// the rank computed above it, over at most the page's rows, on a sealed
// file and on an open segment's keyed rows alike (#269).
func TestFold_Explain(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "256MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	path := filepath.Join(t.TempDir(), "seg.parquet")
	if _, err := db.ExecContext(ctx, `CREATE TABLE ev AS SELECT TIMESTAMP '2026-05-12 10:00:00' + to_seconds(i // 5) AS "timestamp",
		'api' AS service, 'info' AS level, 'default' AS source, 'h-' || (i % 5000) AS host,
		'{"k":"v' || (i % 7) || '"}' AS attributes, 'needle ' || i AS message, 'needle ' || i AS raw FROM range(100000) r(i)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "COPY ev TO '"+path+"' (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE VIEW evk AS SELECT *, 0 AS lp_file, rowid AS lp_row FROM ev`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, facetUnorderedSQL); err != nil {
		t.Fatal(err)
	}
	w, err := newSegmentWhere(nil, promote.Snapshot{}, nil, CompileSearch("needle"))
	if err != nil {
		t.Fatal(err)
	}
	exact := []*facetJob{{spec: FacetSpec{Field: "service"}, exact: true}}
	approx := []*facetJob{{spec: FacetSpec{Field: "host"}, k: 200}}
	sortKeys := []SortKey{{Field: "timestamp", Order: "desc"}}
	cur := &cursorState{keys: sortKeys, vals: []any{"2026-05-12T10:30:00Z"}, seg: "x", kind: rowParquet, row: 5}
	for _, c := range []struct {
		name, src string
		keys      *foldKeys
		match     int64
	}{
		{"sealed", parquetSource(path), sealedFoldKeys(sortKeys, orderBySQL(sortKeys)+", "+parquetRowOrder(true), cur.clause("x", rowParquet), 101), 0},
		// #269: the matching rows for the cache, m still scanned once.
		{"sealed with matches", parquetSource(path), sealedFoldKeys(sortKeys, orderBySQL(sortKeys)+", "+parquetRowOrder(true), cur.clause("x", rowParquet), 101), matchRowsCap},
		{"open", "evk", openFoldKeys(sortKeys, Compiled{}, 101), 0},
	} {
		sqlText, args, err := buildFacetScan(c.src, nil, exact, approx, promote.Snapshot{}, w, 1001, c.keys, c.match)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := db.QueryContext(ctx, "EXPLAIN (FORMAT json) "+sqlText, args...)
		if err != nil {
			t.Fatalf("%s: EXPLAIN: %v", c.name, err)
		}
		var plan strings.Builder
		for rows.Next() {
			var k, v string
			if err := rows.Scan(&k, &v); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(v)
		}
		rows.Close()
		var tree []planNode
		if err := json.Unmarshal([]byte(plan.String()), &tree); err != nil {
			t.Fatalf("%s: plan: %v\n%s", c.name, err, plan.String())
		}
		ops := map[string]int{}
		topNUnderWindow := 0
		var walk func(n planNode, underWindow bool)
		walk = func(n planNode, underWindow bool) {
			name := strings.TrimSpace(n.Name)
			ops[name]++
			if name == "TOP_N" && underWindow {
				topNUnderWindow++
			}
			for _, ch := range n.Children {
				walk(ch, underWindow || name == "WINDOW" || name == "STREAMING_WINDOW")
			}
		}
		for _, n := range tree {
			walk(n, false)
		}
		// The open segment's view is a UNION ALL of two files' tables;
		// here it is one table, scanned once like the file.
		if scans := ops["READ_PARQUET"] + ops["SEQ_SCAN"] + ops["TABLE_SCAN"]; scans != 1 {
			t.Errorf("%s: %d scans of the source, want 1: %v", c.name, scans, ops)
		}
		if ops["TOP_N"] != 1 || topNUnderWindow != 1 {
			t.Errorf("%s: %d TOP_N, %d under the window; want the page's TOP_N below its rank: %v", c.name, ops["TOP_N"], topNUnderWindow, ops)
		}
		// m's own LIMIT stays the streaming one.
		if ops["STREAMING_LIMIT"] != 1 {
			t.Errorf("%s: %d streaming limits, want m's: %v", c.name, ops["STREAMING_LIMIT"], ops)
		}
	}
}

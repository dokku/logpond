package query

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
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

// #360: the bitmap form's block bitmaps.

// blockFiles writes the block tests' files, with 100-row groups so blocks
// straddle them: "seg", n rows whose message holds a word for each case,
// and "nulls", the same with a NULL time every 11th row and a NULL
// message every 13th.
func blockFiles(t *testing.T, db *sql.Conn, n int) (seg, nulls string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	words := fmt.Sprintf(`concat_ws(' ', 'all', CASE WHEN i < 3 THEN 'first' END, CASE WHEN i >= %[1]d - 2 THEN 'last' END,
		CASE WHEN i = 77 THEN 'one' END, CASE WHEN i %% 37 = 0 THEN 'sparse' END, CASE WHEN i >= 40 AND i < 60 THEN 'run' END, 'r' || i)`, n)
	mk := func(name, ts, msg string) string {
		path := filepath.Join(dir, name+".parquet")
		if _, err := db.ExecContext(ctx, `CREATE OR REPLACE TABLE ev AS SELECT `+ts+` AS "timestamp", ['api','web','db'][i % 3 + 1] AS service,
			['info','warn'][i % 2 + 1] AS level, 'h' || (i % 5) AS host, '{"n":' || (i % 4) || '}' AS attributes,
			`+msg+` AS message, 'raw ' || i AS raw FROM range(`+strconv.Itoa(n)+`) r(i)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, "COPY ev TO '"+path+"' (FORMAT PARQUET, ROW_GROUP_SIZE 100)"); err != nil {
			t.Fatal(err)
		}
		return path
	}
	seg = mk("seg", "TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i * 7)", words)
	nulls = mk("nulls", "CASE WHEN i % 11 <> 3 THEN TIMESTAMP '2026-05-12 10:00:00' + to_milliseconds(i * 7) END",
		"CASE WHEN i % 13 <> 5 THEN "+words+" END")
	return seg, nulls
}

func blockDB(t *testing.T) *sql.Conn {
	t.Helper()
	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "256MB"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	db := conn.Conn()
	for _, q := range []string{"SET threads = 1", "SET disabled_optimizers = '" + SealedDisabledOptimizers + "'"} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func setBlockShift(t *testing.T, shift int) {
	t.Helper()
	old := positionsBlockShift
	positionsBlockShift = shift
	t.Cleanup(func() { positionsBlockShift = old })
}

// The bitmap form gives facet_scan's facets and matches, and fold_positions
// with places the clause form's page, at 8-row blocks and at the default:
// matches in the first and last blocks, a partial last block, empty blocks
// between, one match, none, a run and every row; the cap at the count, one
// under and one over; with and without an approximate facet (t 6 in ag or
// its own pass) and with match 0.
func TestFacetPositions_Blocks(t *testing.T) {
	ctx := context.Background()
	db := blockDB(t)
	const n = 203 // 25 blocks of 8 and 3 rows
	seg, nulls := blockFiles(t, db, n)
	svc := &facetJob{spec: FacetSpec{Field: "service"}, exact: true}
	lvl := &facetJob{spec: FacetSpec{Field: "level"}, exact: true}
	host := &facetJob{spec: FacetSpec{Field: "host"}, k: 5}
	sets := []struct {
		name          string
		exact, approx []*facetJob
	}{
		{"mixed", []*facetJob{svc, lvl}, []*facetJob{host}},
		{"exact only", []*facetJob{svc, lvl}, nil},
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
	pairs := func(b *facetScanBuf) []string {
		pos, ms := b.m.unpack()
		out := make([]string, len(pos))
		for i := range pos {
			out[i] = fmt.Sprintf("%d@%d", pos[i], ms[i])
		}
		sort.Strings(out)
		return out
	}
	facets := func(b *facetScanBuf) []any { return []any{b.rows, b.exact, b.pass, b.full, b.top} }
	keys := &foldKeys{names: []string{`"timestamp"`, "file_row_number"}, order: `"timestamp" DESC NULLS LAST, file_row_number DESC`, needed: 10, pos: "file_row_number",
		places: Compiled{SQL: "file_row_number < ?", Args: []any{int64(150)}}}
	for _, shift := range []int{3, 17} {
		setBlockShift(t, shift)
		for _, file := range []string{seg, nulls} {
			for _, word := range []string{"first", "last", "one", "sparse", "run", "all", "nosuchword"} {
				w, err := newSegmentWhere(nil, promote.Snapshot{}, nil, word)
				if err != nil {
					t.Fatal(err)
				}
				for _, s := range sets {
					label := fmt.Sprintf("shift %d, %s, %q, %s", shift, filepath.Base(file), word, s.name)
					ne, na := len(s.exact), len(s.approx)
					sqlText, args, err := buildFacetScan(parquetSource(file), nil, s.exact, s.approx, promote.Snapshot{}, w, 1_000_000, nil, matchRowsCap)
					if err != nil {
						t.Fatal(err)
					}
					want := run(sqlText, args, ne, na)
					// match 0, then the cap one under, at and over the count,
					// then the default cap.
					for _, match := range []int64{0, want.rows - 1, want.rows, want.rows + 1, matchRowsCap} {
						if match < 0 {
							continue
						}
						ml := fmt.Sprintf("%s, match %d", label, match)
						sqlText, args, err := buildFacetPositions(parquetSource(file), nil, true, s.exact, s.approx, promote.Snapshot{}, w, match)
						if err != nil {
							t.Fatal(err)
						}
						got := run(sqlText, args, ne, na)
						if !reflect.DeepEqual(facets(got), facets(want)) {
							t.Errorf("%s: facets\n got %+v\nwant %+v", ml, facets(got), facets(want))
						}
						switch {
						case match == 0 || match < want.rows:
							if got.m.len() != 0 {
								t.Errorf("%s: %d pairs, want none", ml, got.m.len())
							}
						case got.packed != want.packed || !reflect.DeepEqual(pairs(got), pairs(want)):
							t.Errorf("%s: pairs %v (packed %v), want %v (packed %v)", ml, pairs(got), got.packed, pairs(want), want.packed)
						}
						// fold_positions with places: the clause form's page.
						fold := func(bitmap bool) *facetScanBuf {
							sqlText, args, err := buildFoldPositions(parquetSource(file), nil, bitmap, s.exact, s.approx, promote.Snapshot{}, w, match, keys)
							if err != nil {
								t.Fatal(err)
							}
							return run(sqlText, args, ne, na)
						}
						fb, fc := fold(true), fold(false)
						if !reflect.DeepEqual(fb.keys, fc.keys) || !reflect.DeepEqual(facets(fb), facets(fc)) {
							t.Errorf("%s: fold_positions page %v, clause form's %v", ml, fb.keys, fc.keys)
						}
						if word != "nosuchword" && word != "last" && len(fb.keys) == 0 {
							t.Errorf("%s: an empty page", ml)
						}
					}
				}
			}
		}
	}
}

// The bitmap form's passes are hash joins on the block, in both shapes:
// with an approximate facet (t 6 in ag) and without one (t 6's own pass,
// its build side gated). No nested loop join of any kind, and no cross
// product pairs the file's rows with the bitmaps: one side of each reads
// neither the file nor lp_k, only lp_bm or the aggregates' CTEs (ag's one
// row, gs's groups).
func TestPositionsPlan_HashJoin(t *testing.T) {
	db := blockDB(t)
	seg, _ := blockFiles(t, db, 203)
	setBlockShift(t, 3)
	svc := &facetJob{spec: FacetSpec{Field: "service"}, exact: true}
	host := &facetJob{spec: FacetSpec{Field: "host"}, k: 5}
	w, err := newSegmentWhere(nil, promote.Snapshot{}, nil, "sparse")
	if err != nil {
		t.Fatal(err)
	}
	keys := &foldKeys{names: []string{`"timestamp"`, "file_row_number"}, order: `"timestamp" DESC, file_row_number DESC`, needed: 10, pos: "file_row_number",
		places: Compiled{SQL: "file_row_number < ?", Args: []any{int64(150)}}}
	for _, approx := range [][]*facetJob{{host}, nil} {
		label := fmt.Sprintf("%d approximate", len(approx))
		sqlText, args, err := buildFoldPositions(parquetSource(seg), nil, true, []*facetJob{svc}, approx, promote.Snapshot{}, w, matchRowsCap, keys)
		if err != nil {
			t.Fatal(err)
		}
		got := blockPlan(t, db, sqlText, args)
		for _, k := range got.loops {
			t.Errorf("%s: a %s:\n%s", label, k, got.plan)
		}
		if got.badCross {
			t.Errorf("%s: a cross product with the file or lp_k on both sides:\n%s", label, got.plan)
		}
		if got.badBuild {
			t.Errorf("%s: a block hash join whose build side does not read lp_k:\n%s", label, got.plan)
		}
		// gs, the keys, and ag (t 6 in it) or t 6's own pass.
		if got.joins != 3 {
			t.Errorf("%s: %d block hash joins, want 3:\n%s", label, got.joins, got.plan)
		}
		// Negative control: a semi join on get_bit alone must show up as a
		// blockwise join. Until DuckDB 2.0 the block's condition beside it
		// did not help, which cost 43s at 8M rows; now that is a hash join.
		on := fmt.Sprintf("ON lp_k.lp_k = file_row_number >> %d ", positionsBlockShift)
		semi := strings.ReplaceAll(sqlText, " JOIN lp_k "+on, " SEMI JOIN lp_k "+on)
		semi = strings.ReplaceAll(semi, on+"WHERE get_bit(", "ON get_bit(")
		if !strings.Contains(semi, " SEMI JOIN lp_k ") {
			t.Fatalf("%s: the control did not rewrite the SQL:\n%s", label, sqlText)
		}
		bad := blockPlan(t, db, semi, args)
		if !slices.Contains(bad.loops, "BLOCKWISE_NL_JOIN") || bad.joins >= 3 {
			t.Errorf("%s: control: loops %v, %d block hash joins; want a BLOCKWISE_NL_JOIN and fewer than 3:\n%s", label, bad.loops, bad.joins, bad.plan)
		}
	}
}

// blockPlanSummary is what TestPositionsPlan_HashJoin checks in a plan.
type blockPlanSummary struct {
	plan     string
	loops    []string // nested loop join kinds, in walk order
	joins    int      // hash joins on the block
	badCross bool     // a cross product reading the file or lp_k on both sides
	badBuild bool     // a block hash join whose build side does not read lp_k
}

func blockPlan(t *testing.T, db *sql.Conn, sqlText string, args []any) blockPlanSummary {
	t.Helper()
	var out blockPlanSummary
	var kind string
	if err := db.QueryRowContext(context.Background(), "EXPLAIN (FORMAT json) "+sqlText, args...).Scan(&kind, &out.plan); err != nil {
		t.Fatal(err)
	}
	var roots []planNode
	if err := json.Unmarshal([]byte(out.plan), &roots); err != nil {
		t.Fatalf("%v\n%s", err, out.plan)
	}
	// The CTEs' indexes, by name.
	cte := map[string]string{}
	var names func(planNode)
	names = func(p planNode) {
		if strings.TrimSpace(p.Name) == "CTE" {
			cte[fmt.Sprint(p.Extra["CTE Name"])] = fmt.Sprint(p.Extra["Table Index"])
		}
		for _, c := range p.Children {
			names(c)
		}
	}
	for _, r := range roots {
		names(r)
	}
	if cte["lp_k"] == "" || cte["lp_bm"] == "" {
		t.Fatalf("no lp_k or lp_bm CTE in %v", cte)
	}
	isLpK := func(p planNode) bool {
		return strings.TrimSpace(p.Name) == "CTE_SCAN" && fmt.Sprint(p.Extra["CTE Index"]) == cte["lp_k"]
	}
	// small reports whether p reads neither the file nor lp_k.
	var small func(planNode) bool
	small = func(p planNode) bool {
		switch strings.TrimSpace(p.Name) {
		case "READ_PARQUET", "TABLE_SCAN", "SEQ_SCAN":
			return false
		}
		if isLpK(p) {
			return false
		}
		for _, c := range p.Children {
			if !small(c) {
				return false
			}
		}
		return true
	}
	// readsLpK reports whether p reads lp_k anywhere below it.
	var readsLpK func(planNode) bool
	readsLpK = func(p planNode) bool {
		if isLpK(p) {
			return true
		}
		for _, c := range p.Children {
			if readsLpK(c) {
				return true
			}
		}
		return false
	}
	cond := fmt.Sprintf("(file_row_number >> %d) = lp_k", positionsBlockShift)
	var walk func(planNode)
	walk = func(p planNode) {
		switch name := strings.TrimSpace(p.Name); name {
		case "NESTED_LOOP_JOIN", "BLOCKWISE_NL_JOIN", "PIECEWISE_MERGE_JOIN", "IE_JOIN":
			out.loops = append(out.loops, name)
		case "HASH_JOIN":
			// The bit test is a condition of the join as well, beside the
			// block's, which is the one with a hash.
			conds, _ := p.Extra["Conditions"].([]any)
			if slices.Contains(conds, any(cond)) {
				out.joins++
				// The build side is the right child.
				if len(p.Children) != 2 || !readsLpK(p.Children[1]) {
					out.badBuild = true
				}
			}
		case "CROSS_PRODUCT":
			ok := false
			for _, c := range p.Children {
				ok = ok || small(c)
			}
			if !ok {
				out.badCross = true
			}
		}
		for _, c := range p.Children {
			walk(c)
		}
	}
	for _, r := range roots {
		walk(r)
	}
	return out
}

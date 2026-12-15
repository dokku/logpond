package query_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// manyGroups rewrites the sealed file at path with the same rows in
// their order, about one row group for each two rows, as #304's
// fixtures were made: one-group part files, copied in order on several
// threads (DuckDB's batch copy writes one row group a part).
func manyGroups(t *testing.T, path string) int {
	t.Helper()
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	var n int
	if err := db.DB().QueryRowContext(ctx, "SELECT count(*) FROM read_parquet('"+path+"')").Scan(&n); err != nil {
		t.Fatal(err)
	}
	var parts []string
	for lo := 0; lo < n; lo += 2 {
		part := filepath.Join(dir, fmt.Sprintf("part-%05d.parquet", lo))
		q := fmt.Sprintf("COPY (SELECT * EXCLUDE (file_row_number) FROM read_parquet('%s', file_row_number = true) WHERE file_row_number BETWEEN %d AND %d ORDER BY file_row_number) TO '%s' (FORMAT parquet)", path, lo, lo+1, part)
		if _, err := db.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, "'"+part+"'")
	}
	tmp := path + ".many"
	for _, q := range []string{"SET threads = 4", "SET preserve_insertion_order = true",
		"COPY (SELECT * FROM read_parquet([" + strings.Join(parts, ", ") + "])) TO '" + tmp + "' (FORMAT parquet, ROW_GROUP_SIZE 2)"} {
		if _, err := db.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	var groups int
	if err := db.DB().QueryRowContext(ctx, "SELECT count(DISTINCT row_group_id) FROM parquet_metadata('"+tmp+"')").Scan(&groups); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	return groups
}

// On files of about 300 row groups, with the passes off and the skip,
// every request answers as it did reading every file with the passes
// on, at one thread and at four, cursors falling on row-group
// boundaries (#305).
func TestRuledOut_ManyGroups(t *testing.T) {
	if testing.Short() {
		t.Skip("many-group fixture")
	}
	for _, threads := range []int{1, 4} {
		var want map[string]map[string]any
		for _, mode := range []string{"main", "passes off", "branch"} {
			restore := []func(){
				query.SetSealedOptimizersOffForTest(mode != "main"),
				query.SetRuleSkipsForTest(mode == "branch"),
			}
			e := ruledHours(t, 1_000_000_000, threads)
			for _, id := range ruledHourIDs[:2] {
				row, err := e.cat.GetSegment(e.ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				if g := manyGroups(t, row.LocalPath.String); g < 250 {
					t.Fatalf("hour %s rewritten in %d row groups, want about 300", id, g)
				}
			}
			got := map[string]map[string]any{}
			for _, q := range []string{"", "level:error", "needle level:debug", "level:debug OR service:api", "@k:v3"} {
				got[q] = answers(t, e, ruledReq(t, q))
			}
			// A window outside hour 10's file but within its segment's.
			got["late window"] = answers(t, e, sealedReq(t, "", hm(10, 50), hm(11, 0)))
			for _, r := range restore {
				r()
			}
			if want == nil {
				want = got
				continue
			}
			for q, w := range want {
				diffAnswers(t, fmt.Sprintf("%q, %d threads, %s", q, threads, mode), got[q], w)
			}
		}
	}
}

// With the passes off, the scan still skips row groups by their
// statistics (#305): a time window and a position range each read a
// few groups of about 300.
func TestRuledOut_PruningStillWorks(t *testing.T) {
	e := ruledHours(t, 1_000_000_000, 1)
	row, err := e.cat.GetSegment(e.ctx, ruledHourIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	path := row.LocalPath.String
	groups := manyGroups(t, path)
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	src := "read_parquet('" + path + "', file_row_number = true)"
	for _, q := range []string{
		"SET disabled_optimizers = '" + query.SealedDisabledOptimizers + "'",
		"SET threads = 1",
	} {
		if _, err := db.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for name, q := range map[string]string{
		"time window": `SELECT "timestamp" FROM ` + src + ` WHERE "timestamp" >= TIMESTAMPTZ '2026-05-12 10:02:00+00' AND "timestamp" <= TIMESTAMPTZ '2026-05-12 10:02:01+00'`,
		"positions":   "SELECT file_row_number FROM " + src + " WHERE file_row_number BETWEEN 300 AND 303",
	} {
		for _, s := range []string{"CALL truncate_duckdb_logs()", "CALL enable_logging('PhysicalOperator')"} {
			if _, err := db.DB().ExecContext(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := db.DB().QueryContext(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		rows.Close()
		if _, err := db.DB().ExecContext(ctx, "CALL disable_logging()"); err != nil {
			t.Fatal(err)
		}
		var skipped int
		if err := db.DB().QueryRowContext(ctx, "SELECT count(*) FROM duckdb_logs WHERE type = 'PhysicalOperator' AND message LIKE '%SkipRowGroup%'").Scan(&skipped); err != nil {
			t.Fatal(err)
		}
		if n == 0 || skipped < groups-4 {
			t.Errorf("%s: %d rows, %d of %d row groups skipped", name, n, skipped, groups)
		}
	}
}

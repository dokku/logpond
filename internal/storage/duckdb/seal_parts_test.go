package duckdb_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// These tests cover the parts ExportParquet writes the rows to before
// the sealed file (#162): where they go, that they are removed whatever
// happens, the cap on them, their row groups, and the footer check of
// the final copy. They set package-level seams, so none runs in
// parallel.

// partsDir is where a file-backed segment's export writes its parts.
func partsDir(c *duckdb.Connection) string {
	return filepath.Join(duckdb.SpillDir(c.Path()), duckdb.SealPartsDir)
}

// orderedSegment is a two-file segment holding 3,000 rows in order
// across one file switch.
func orderedSegment(t *testing.T) *duckdb.Connection {
	t.Helper()
	c := orderSegment(t, 0)
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(0, 2000)...)
	writeTo(t, c, duckdb.CatalogB, &seq, span(2000, 3000)...)
	return c
}

func assertNoParts(t *testing.T, c *duckdb.Connection) {
	t.Helper()
	if _, err := os.Stat(partsDir(c)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("parts folder %s left behind (err %v)", partsDir(c), err)
	}
}

// The parts go to SealPartsDir inside the segment's spill folder and
// are gone after a successful export, after one that failed while
// writing them, and after one that failed past the final copy; a retry
// on the same instance then seals every row in order.
func TestExportParquet_PartsRemoved(t *testing.T) {
	for _, tc := range []struct {
		name string
		hook func(n *int) func(string) error
	}{
		{"failed after a part", func(n *int) func(string) error {
			return func(step string) error {
				if step == "part" {
					*n++
					if *n == 2 {
						return errors.New("seam")
					}
				}
				return nil
			}
		}},
		{"failed after the copy", func(*int) func(string) error { return failAfterCopy }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := orderedSegment(t)
			// Three slices, so the export writes three parts.
			defer duckdb.SetSealBoundsForTest([]time.Time{orderBase.Add(1000 * time.Millisecond), orderBase.Add(2000 * time.Millisecond)})()
			var seen []string
			defer duckdb.SetSealPartHook(func(p string) { seen = append(seen, p) })()
			n := 0
			restore := duckdb.SetSealStepHook(tc.hook(&n))
			err := c.ExportParquet(context.Background(), filepath.Join(t.TempDir(), "first.parquet"))
			restore()
			if err == nil {
				t.Fatal("export did not fail at the seam")
			}
			if len(seen) == 0 || filepath.Dir(seen[0]) != partsDir(c) {
				t.Fatalf("parts %v, want them in %s", seen, partsDir(c))
			}
			assertNoParts(t, c)
			if s := exportOrdered(t, c); s.Rows != 3000 {
				t.Errorf("stats = %+v, want 3000 rows", s)
			}
			assertNoParts(t, c)
		})
	}
}

// Parts and spill over the cap fail the export with
// ErrSealPartsOverCap, which IsTempSpaceExhausted reports, and leave no
// parts; on a late seal's private instance too.
func TestExportParquet_PartsOverCap(t *testing.T) {
	ctx := context.Background()
	c := orderedSegment(t)
	if err := c.SetMaxTempDirectorySize(ctx, 1000); err != nil {
		t.Fatal(err)
	}
	err := c.ExportParquet(ctx, filepath.Join(t.TempDir(), "out.parquet"))
	if !errors.Is(err, duckdb.ErrSealPartsOverCap) || !duckdb.IsTempSpaceExhausted(err) {
		t.Fatalf("err = %v, want ErrSealPartsOverCap", err)
	}
	assertNoParts(t, c)

	path := filepath.Join(t.TempDir(), "late.duckdb")
	l, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	seq := 0
	writeTo(t, l, duckdb.CatalogB, &seq, span(0, 3000)...)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := duckdb.FoldWAL(ctx, path+".b"); err != nil {
		t.Fatal(err)
	}
	spill := filepath.Join(t.TempDir(), "late.spill")
	_, err = duckdb.ExportLateParquet(ctx, path+".b", filepath.Join(t.TempDir(), "late.parquet"), "202605121400",
		duckdb.PrivateOptions{TempDir: spill, MaxTempDirectoryBytes: 1000}, duckdb.SealExportOptions{})
	if !errors.Is(err, duckdb.ErrSealPartsOverCap) {
		t.Fatalf("late err = %v, want ErrSealPartsOverCap", err)
	}
	if _, err := os.Stat(filepath.Join(spill, duckdb.SealPartsDir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("late parts left behind (err %v)", err)
	}
}

// A reopen starts the instance without the cap, so the parts are not
// held to the old one.
func TestExportParquet_PartsCapClearedByReopen(t *testing.T) {
	ctx := context.Background()
	c := orderedSegment(t)
	if err := c.SetMaxTempDirectorySize(ctx, 1000); err != nil {
		t.Fatal(err)
	}
	if err := c.Reopen(ctx); err != nil {
		t.Fatal(err)
	}
	if s := exportOrdered(t, c); s.Rows != 3000 {
		t.Errorf("stats = %+v, want 3000 rows", s)
	}
}

// An in-memory instance's temp_directory defaults to ".tmp" in the
// working directory; its parts go to the system temp folder instead,
// and nothing is left in the working directory.
func TestExportParquet_PartsInMemory(t *testing.T) {
	ctx := context.Background()
	wd := t.TempDir()
	t.Chdir(wd)
	c, err := duckdb.Open(ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var evs []ingest.Event
	for i := 0; i < 3000; i++ {
		evs = append(evs, orderEvent(3000-i, i))
	}
	if err := c.InsertBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	var seen []string
	defer duckdb.SetSealPartHook(func(p string) { seen = append(seen, p) })()
	out := filepath.Join(t.TempDir(), "out.parquet")
	if err := c.ExportParquet(ctx, out); err != nil {
		t.Fatal(err)
	}
	checkSealedRows(t, c, out)
	if len(seen) != 1 {
		t.Errorf("%d parts, want one", len(seen))
	}
	for _, p := range seen {
		if strings.HasPrefix(p, wd) {
			t.Errorf("part %s in the working directory", p)
		}
		if _, err := os.Stat(filepath.Dir(p)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("parts folder %s left behind", filepath.Dir(p))
		}
	}
	if entries, _ := os.ReadDir(wd); len(entries) != 0 {
		t.Errorf("working directory holds %d entries after the export", len(entries))
	}
}

// A segment opened at a relative path, as with a relative data_dir,
// writes its parts to SealPartsDir in its own spill folder, relative to
// the working directory like DuckDB's spill, where the startup sweep
// looks for them; never to the system's temp directory.
func TestExportParquet_PartsRelativePath(t *testing.T) {
	ctx := context.Background()
	wd := t.TempDir()
	t.Chdir(wd)
	rel := filepath.Join("data", "segments", "active", "202605121400.duckdb")
	if err := os.MkdirAll(filepath.Dir(rel), 0o755); err != nil {
		t.Fatal(err)
	}
	c, err := duckdb.OpenWith(ctx, rel, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(0, 3000)...)
	var seen []string
	defer duckdb.SetSealPartHook(func(p string) { seen = append(seen, p) })()
	exportOrdered(t, c)
	// The folder the sweep (segments.Manager.sweep) removes after a crash.
	want := filepath.Join(duckdb.SpillDir(rel), duckdb.SealPartsDir)
	if len(seen) == 0 {
		t.Fatal("no parts written")
	}
	for _, p := range seen {
		if filepath.Dir(p) != want {
			t.Errorf("part %s, want it in %s", p, want)
		}
	}
	if _, err := os.Stat(filepath.Join(wd, want)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("parts folder %s left behind (err %v)", want, err)
	}
}

// A late seal's private instance writes its parts to SealPartsDir in its
// PrivateOptions.TempDir, which is relative with a relative data_dir.
func TestExportLateParquet_PartsRelativeTempDir(t *testing.T) {
	ctx := context.Background()
	wd := t.TempDir()
	t.Chdir(wd)
	path := filepath.Join(t.TempDir(), "late.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	seq := 0
	writeTo(t, c, duckdb.CatalogB, &seq, span(0, 3000)...)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := duckdb.FoldWAL(ctx, path+".b"); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join("data", "tmp", "late")
	var seen []string
	defer duckdb.SetSealPartHook(func(p string) { seen = append(seen, p) })()
	out := filepath.Join(t.TempDir(), "late.parquet")
	if _, err := duckdb.ExportLateParquet(ctx, path+".b", out, "202605121400", duckdb.PrivateOptions{TempDir: tmp}, duckdb.SealExportOptions{}); err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(tmp, duckdb.SealPartsDir)
	if len(seen) == 0 {
		t.Fatal("no parts written")
	}
	for _, p := range seen {
		if filepath.Dir(p) != want {
			t.Errorf("part %s, want it in %s", p, want)
		}
	}
}

// An export whose rows written to the parts, or copied, differ from its
// plan fails and leaves no parts, and a retry seals every row.
func TestExportParquet_RowCountMismatch(t *testing.T) {
	for _, tc := range []struct{ step, want string }{
		{"parts", "wrote 2999 of 3000 rows to the parts"},
		{"copy", "copied 2999 of 3000 rows"},
	} {
		t.Run(tc.step, func(t *testing.T) {
			c := orderedSegment(t)
			restore := duckdb.SetSealRowsHook(func(step string, n int64) int64 {
				if step == tc.step {
					return n - 1
				}
				return n
			})
			err := c.ExportParquet(context.Background(), filepath.Join(t.TempDir(), "first.parquet"))
			restore()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			assertNoParts(t, c)
			if s := exportOrdered(t, c); s.Rows != 3000 {
				t.Errorf("stats = %+v, want 3000 rows", s)
			}
		})
	}
}

// Empty slices write no part, and every other slice its own.
func TestExportParquet_PartsSkipEmptySlices(t *testing.T) {
	c := orderedSegment(t)
	// Bounds 500 and 600 ms past the end leave two empty slices.
	defer duckdb.SetSealBoundsForTest([]time.Time{
		orderBase.Add(1000 * time.Millisecond),
		orderBase.Add(5000 * time.Millisecond),
		orderBase.Add(6000 * time.Millisecond),
	})()
	n := 0
	defer duckdb.SetSealPartHook(func(string) { n++ })()
	s := exportOrdered(t, c)
	if s.Rows != 3000 || s.Slices != 4 {
		t.Errorf("stats = %+v, want 3000 rows in 4 slices", s)
	}
	if n != 2 {
		t.Errorf("%d parts, want 2 for the two slices with rows", n)
	}
}

// A late seal runs on an in-memory instance: it sizes its rows, sorts
// and cleans up like any other.
func TestExportLateParquet_Parts(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "late.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	seq := 0
	writeTo(t, c, duckdb.CatalogB, &seq, span(0, 3000)...)
	writeTo(t, c, duckdb.CatalogB, &seq, 1500)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := duckdb.FoldWAL(ctx, path+".b"); err != nil {
		t.Fatal(err)
	}
	var stats duckdb.SealStats
	defer duckdb.SetSealStatsHook(func(s duckdb.SealStats) { stats = s })()
	spill := filepath.Join(t.TempDir(), "late.spill")
	out := filepath.Join(t.TempDir(), "late.parquet")
	res, err := duckdb.ExportLateParquet(ctx, path+".b", out, "202605121400", duckdb.PrivateOptions{TempDir: spill}, duckdb.SealExportOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 3001 || stats.Rows != 3001 || stats.RowBytes <= 0 {
		t.Errorf("rows %d, stats %+v, want 3001 rows and a row size", res.Rows, stats)
	}
	if outOfOrder, _, _ := parquetLayout(t, out); outOfOrder != 0 {
		t.Errorf("%d rows out of timestamp order", outOfOrder)
	}
	if _, err := os.Stat(filepath.Join(spill, duckdb.SealPartsDir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("late parts left behind (err %v)", err)
	}
}

// COPY reports the rows it wrote; the export's row check depends on it.
func TestCopyRowsAffected(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	res, err := c.Conn().ExecContext(ctx, "COPY (SELECT * FROM range(4321)) TO "+
		"'"+filepath.Join(t.TempDir(), "n.parquet")+"' (FORMAT PARQUET)")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 4321 {
		t.Fatalf("RowsAffected = %d, %v, want 4321", n, err)
	}
}

// The footer check passes a file whose row groups follow each other in
// time, equal bounds included, and fails one whose row groups do not.
func TestCheckRowGroupOrder(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	dir := t.TempDir()
	for _, tc := range []struct {
		name, order string
		ok          bool
	}{
		{"ascending", "ASC", true},
		{"descending", "DESC", false},
	} {
		out := filepath.Join(dir, tc.name+".parquet")
		// 8,192 rows in 2,048-row groups, timestamps repeating so row
		// groups can share a bound.
		q := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2026-05-12 14:00:00+00' + to_seconds(i // 4) AS "timestamp" FROM range(8192) t(i) ORDER BY i %s) TO '%s' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)`, tc.order, out)
		if _, err := c.Conn().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
		if err := duckdb.CheckRowGroupOrderForTest(ctx, c, out); (err == nil) != tc.ok {
			t.Errorf("%s: err = %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}

// wideSegment holds n rows whose message and raw are about size bytes
// each, in order in one file.
func wideSegment(t *testing.T, n, size int) *duckdb.Connection {
	t.Helper()
	c := orderSegment(t, 0)
	pad := strings.Repeat("x", size)
	var batch []ingest.Event
	for i := 0; i < n; i++ {
		ev := orderEvent(i, i)
		ev.Message += pad
		ev.Rest += pad
		batch = append(batch, ev)
		if len(batch) == 200 || i == n-1 {
			if err := c.InsertBatch(context.Background(), batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	return c
}

// The parts' row groups hold about SealRowGroupBytes of rows, and never
// fewer than one 2,048-row chunk, so wide events get larger ones; a
// seal of 32KB events at its seal limit still writes every row.
func TestExportParquet_PartRowGroups(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 200MB of events")
	}
	ctx := context.Background()
	r, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for _, tc := range []struct {
		name       string
		rows, size int
		limit      string
		wantRows   int64
	}{
		{"1KB", 20000, 512, "64MB", 0},
		{"8KB", 5000, 4096, "256MB", 2048},
		{"32KB", 3000, 16384, "1GB", 2048},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := wideSegment(t, tc.rows, tc.size)
			if err := c.SetMemoryLimit(ctx, tc.limit); err != nil {
				t.Fatal(err)
			}
			var stats duckdb.SealStats
			defer duckdb.SetSealStatsHook(func(s duckdb.SealStats) { stats = s })()
			var groups [][2]int64
			defer duckdb.SetSealPartHook(func(p string) {
				rows, err := r.Conn().QueryContext(ctx, `SELECT row_group_num_rows, row_group_bytes FROM parquet_metadata('`+p+`') GROUP BY ALL`)
				if err != nil {
					t.Error(err)
					return
				}
				defer rows.Close()
				for rows.Next() {
					var g [2]int64
					if err := rows.Scan(&g[0], &g[1]); err != nil {
						t.Error(err)
						return
					}
					groups = append(groups, g)
				}
			})()
			out := filepath.Join(t.TempDir(), "out.parquet")
			if err := c.ExportParquet(ctx, out); err != nil {
				t.Fatal(err)
			}
			if outOfOrder, _, _ := parquetLayout(t, out); outOfOrder != 0 {
				t.Errorf("%d rows out of timestamp order", outOfOrder)
			}
			want := duckdb.SealRowGroupRowsForTest(stats.RowBytes)
			if tc.wantRows != 0 && want != tc.wantRows {
				t.Errorf("row group setting %d rows for %d-byte rows, want %d", want, stats.RowBytes, tc.wantRows)
			}
			if len(groups) == 0 {
				t.Fatal("no part row groups seen")
			}
			// DuckDB 1.4.1 also cuts a part's row groups at about 8MB, so
			// wide events get fewer rows than the setting.
			var chunk int64
			for i, g := range groups {
				// The order-keeping writer rounds to whole chunks.
				if g[0] > want+2048 {
					t.Errorf("part row group %d holds %d rows, over the setting %d", i, g[0], want)
				}
				if g[1] > 2*8_000_000 {
					t.Errorf("part row group %d is %d bytes, want about 8MB", i, g[1])
				}
				chunk = max(chunk, min(g[0], 2048))
			}
			// The sealed file's row groups hold up to one chunk more than
			// the copy's count, the last one fewer; wide rows never fewer
			// than 2,048.
			copyRows := duckdb.SealCopyRowGroupRowsForTest(stats.RowBytes)
			sealed, err := r.Conn().QueryContext(ctx, `SELECT row_group_num_rows FROM parquet_metadata('`+out+`') GROUP BY row_group_id, row_group_num_rows ORDER BY row_group_id`)
			if err != nil {
				t.Fatal(err)
			}
			var counts []int64
			for sealed.Next() {
				var n int64
				if err := sealed.Scan(&n); err != nil {
					t.Fatal(err)
				}
				counts = append(counts, n)
			}
			sealed.Close()
			for i, n := range counts {
				if n >= copyRows+chunk || i < len(counts)-1 && n < copyRows {
					t.Errorf("sealed row group %d holds %d rows, want %d up to %d", i, n, copyRows, copyRows+chunk-1)
				}
			}
		})
	}
}

// The sealed file's row count is the old cut, so it has about as many
// row groups as before #162: 4,096 rows of 1KB events, 2,048 of wider
// ones, a row group holding up to one chunk more.
func TestSealCopyRowGroupRows(t *testing.T) {
	for _, c := range []struct{ rowBytes, copyRows, partRows int64 }{
		{200, 38912, 16384},
		{1950, 4096, 4096},
		{3000, 2048, 2048},
		{4000, 2048, 2048},
		{9600, 2048, 2048},
		{8_000_000, 2048, 2048},
	} {
		if got := duckdb.SealCopyRowGroupRowsForTest(c.rowBytes); got != c.copyRows {
			t.Errorf("rowBytes %d: copy %d rows, want %d", c.rowBytes, got, c.copyRows)
		}
		if got := duckdb.SealRowGroupRowsForTest(c.rowBytes); got != c.partRows {
			t.Errorf("rowBytes %d: parts %d rows, want %d", c.rowBytes, got, c.partRows)
		}
	}
}

package duckdb_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// These tests check that a seal writes every row of both files once, in
// timestamp order, whatever order they were written in (#162). They set
// package-level seams, so none runs in parallel.

var orderBase = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)

// orderSegment opens a two-file segment that never switches files on
// its own, so a test decides which file each write goes to.
func orderSegment(t *testing.T, rowGroup int) *duckdb.Connection {
	t.Helper()
	c, err := duckdb.OpenWith(context.Background(), filepath.Join(t.TempDir(), "order.duckdb"),
		duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40, RowGroupSize: rowGroup})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// orderEvent is an event at ms milliseconds past orderBase whose message
// names seq, so every row can be told apart.
func orderEvent(ms, seq int) ingest.Event {
	ts := orderBase.Add(time.Duration(ms) * time.Millisecond)
	return ingest.Event{
		Timestamp:  ts,
		Service:    "web",
		Level:      "info",
		Message:    fmt.Sprintf("seq=%d", seq),
		Host:       "h",
		Source:     "default",
		Attributes: map[string]any{"seq": seq},
		Rest:       fmt.Sprintf(`{"seq":%d,"ts":%q}`, seq, ts.Format(time.RFC3339Nano)),
	}
}

// writeTo appends one event per timestamp in mss (milliseconds past
// orderBase) to file, in that order, in batches of 500.
func writeTo(t *testing.T, c *duckdb.Connection, file string, seq *int, mss ...int) {
	t.Helper()
	duckdb.SetWriteFileForTest(c, file)
	var batch []ingest.Event
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := c.InsertBatch(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
		batch = batch[:0]
	}
	for _, ms := range mss {
		batch = append(batch, orderEvent(ms, *seq))
		*seq++
		if len(batch) == 500 {
			flush()
		}
	}
	flush()
	if got := duckdb.WriteFile(c); got != file {
		t.Fatalf("writes went to %s, want %s", got, file)
	}
}

func rep(ms, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = ms
	}
	return out
}

func span(from, to int) []int {
	out := make([]int, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, i)
	}
	return out
}

// exportOrdered seals c and returns the plan it used, after checking
// the Parquet holds exactly the segment's rows in timestamp order.
func exportOrdered(t *testing.T, c *duckdb.Connection) duckdb.SealStats {
	t.Helper()
	var stats duckdb.SealStats
	restore := duckdb.SetSealStatsHook(func(s duckdb.SealStats) { stats = s })
	defer restore()
	out := filepath.Join(t.TempDir(), "out.parquet")
	if err := c.ExportParquet(context.Background(), out); err != nil {
		t.Fatal(err)
	}
	checkSealedRows(t, c, out)
	return stats
}

// checkSealedRows checks that the Parquet at out is in timestamp order
// and holds the same rows as c, column by column, counted with
// repeats.
func checkSealedRows(t *testing.T, c *duckdb.Connection, out string) {
	t.Helper()
	if outOfOrder, _, _ := parquetLayout(t, out); outOfOrder != 0 {
		t.Errorf("%d rows out of timestamp order", outOfOrder)
	}
	ctx := context.Background()
	src := `SELECT CAST("timestamp" AS TIMESTAMPTZ) AS ts, service, level, message, host, source, attributes, rest FROM events`
	dst := fmt.Sprintf(`SELECT "timestamp" AS ts, service, level, message, host, source, CAST(attributes AS VARCHAR), rest FROM read_parquet('%s')`, out)
	for _, q := range []string{
		fmt.Sprintf(`SELECT count(*) FROM (%s EXCEPT ALL %s)`, src, dst),
		fmt.Sprintf(`SELECT count(*) FROM (%s EXCEPT ALL %s)`, dst, src),
	} {
		var n int64
		if err := c.Conn().QueryRowContext(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("%d rows differ between the segment and its Parquet: %s", n, q)
		}
	}
}

// A segment written in order across file switches, A's rowids
// continuing across the B stretch, is sealed in order.
func TestExportParquet_OrderAcrossFileSwitches(t *testing.T) {
	c := orderSegment(t, 2048)
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(0, 5000)...)
	writeTo(t, c, duckdb.CatalogB, &seq, span(5000, 7100)...)
	writeTo(t, c, duckdb.CatalogA, &seq, span(7100, 12000)...)
	if s := exportOrdered(t, c); s.Rows != 12000 || s.Slices != 1 {
		t.Errorf("stats = %+v, want 12000 rows in one slice", s)
	}
}

// Timestamps shared across both switch points come out in order, each
// row once.
func TestExportParquet_OrderEqualTimestampsAtSwitches(t *testing.T) {
	c := orderSegment(t, 0)
	seq := 0
	var a1, b1, a2 []int
	for _, ms := range []int{0, 1, 2, 3, 3} {
		a1 = append(a1, rep(ms, 500)...)
	}
	for _, ms := range []int{3, 3, 4, 5, 5} {
		b1 = append(b1, rep(ms, 500)...)
	}
	for _, ms := range []int{5, 5, 6, 7} {
		a2 = append(a2, rep(ms, 500)...)
	}
	writeTo(t, c, duckdb.CatalogA, &seq, a1...)
	writeTo(t, c, duckdb.CatalogB, &seq, b1...)
	writeTo(t, c, duckdb.CatalogA, &seq, a2...)
	if s := exportOrdered(t, c); s.Rows != 7000 {
		t.Errorf("stats = %+v, want 7000 rows", s)
	}
}

// Late events in an otherwise ordered segment are sealed in their place.
func TestExportParquet_OrderWithLateEvents(t *testing.T) {
	c := orderSegment(t, 0)
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(1000, 6000)...)
	writeTo(t, c, duckdb.CatalogA, &seq, 2500, 10)
	writeTo(t, c, duckdb.CatalogA, &seq, span(6000, 7000)...)
	if s := exportOrdered(t, c); s.Rows != 6002 {
		t.Errorf("stats = %+v, want 6002 rows", s)
	}
}

// Slice boundaries: a boundary on a timestamp both files hold sends
// every row at it to the later slice, a slice with no rows writes no
// part, and a bound given twice counts once.
func TestExportParquet_OrderAtSliceBounds(t *testing.T) {
	c := orderSegment(t, 0)
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(0, 3000)...)
	writeTo(t, c, duckdb.CatalogA, &seq, 3000, 3000)
	writeTo(t, c, duckdb.CatalogB, &seq, 3000, 3000)
	writeTo(t, c, duckdb.CatalogB, &seq, span(3001, 9000)...)
	at := func(ms float64) time.Time { return orderBase.Add(time.Duration(ms * float64(time.Millisecond))) }
	// The last bound is the last row, so the last slice holds only it.
	restore := duckdb.SetSealBoundsForTest([]time.Time{at(1000), at(3000), at(5000), at(7000), at(7000.2), at(7000.4), at(8999), at(1000)})
	defer restore()
	parts := 0
	defer duckdb.SetSealPartHook(func(string) { parts++ })()
	if s := exportOrdered(t, c); s.Slices != 8 || parts != 7 {
		t.Errorf("stats = %+v and %d parts, want 8 slices and 7 parts (one empty)", s, parts)
	}
}

// Events shuffled within every batch are sealed in order across several
// slices.
func TestExportParquet_OrderShuffled(t *testing.T) {
	restore := duckdb.SetSealSliceBytesForTest(1 << 20)
	defer restore()
	c := orderSegment(t, 0)
	fillSegment(t, c, orderBase, 20000, 600, 500)
	if s := exportOrdered(t, c); s.Slices < 3 {
		t.Errorf("stats = %+v, want several slices", s)
	}
}

// A seal that failed after its plan, thawed and written to again, seals
// the new rows with the old.
func TestExportParquet_OrderAfterThaw(t *testing.T) {
	c := orderSegment(t, 0)
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(0, 2000)...)
	restore := duckdb.SetSealStepHook(func(step string) error {
		if step == "sort" {
			return fmt.Errorf("injected")
		}
		return nil
	})
	if err := c.ExportParquet(context.Background(), filepath.Join(t.TempDir(), "first.parquet")); err == nil {
		restore()
		t.Fatal("export did not fail at the seam")
	}
	restore()
	c.Thaw()
	writeTo(t, c, duckdb.CatalogB, &seq, span(2000, 3000)...)
	if s := exportOrdered(t, c); s.Rows != 3000 {
		t.Errorf("stats = %+v, want 3000 rows", s)
	}
}

// A retry on the same instance after an export failed past its COPY
// replaces what the first attempt left.
func TestExportParquet_OrderRetrySameInstance(t *testing.T) {
	c := orderSegment(t, 0)
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(0, 2000)...)
	writeTo(t, c, duckdb.CatalogB, &seq, span(2000, 3000)...)
	restore := duckdb.SetSealStepHook(failAfterCopy)
	if err := c.ExportParquet(context.Background(), filepath.Join(t.TempDir(), "first.parquet")); err == nil {
		restore()
		t.Fatal("export did not fail at the seam")
	}
	restore()
	if s := exportOrdered(t, c); s.Rows != 3000 {
		t.Errorf("stats = %+v, want 3000 rows", s)
	}
}

// A late export copies its rows into an in-memory table and seals that
// in order.
func TestExportLateParquet_Order(t *testing.T) {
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
	restore := duckdb.SetSealStatsHook(func(s duckdb.SealStats) { stats = s })
	defer restore()
	out := filepath.Join(t.TempDir(), "late.parquet")
	res, err := duckdb.ExportLateParquet(ctx, path+".b", out, "202605121400", duckdb.PrivateOptions{}, duckdb.SealExportOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 3001 || stats.Rows != 3001 {
		t.Errorf("rows %d, stats %+v, want 3001 rows", res.Rows, stats)
	}
	if outOfOrder, _, _ := parquetLayout(t, out); outOfOrder != 0 {
		t.Errorf("%d rows out of timestamp order", outOfOrder)
	}
}

// A late export runs its copy on the threads it is given, and keeps the
// rows in order (#141).
func TestExportLateParquet_CopyThreads(t *testing.T) {
	ctx := context.Background()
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
	t.Cleanup(duckdb.SetSealSliceBytesForTest(64 << 10))
	var copied []int
	defer duckdb.SetSealCopyHook(func(n int) error { copied = append(copied, n); return nil })()
	out := filepath.Join(t.TempDir(), "late.parquet")
	res, err := duckdb.ExportLateParquet(ctx, path+".b", out, "202605121400", duckdb.PrivateOptions{}, duckdb.SealExportOptions{CopyThreads: 2})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 3000 || res.Copy != (duckdb.SealExportResult{CopyThreads: 2}) || len(copied) != 1 || copied[0] != 2 {
		t.Errorf("rows %d, copy %+v, copies on %v threads; want 3000 rows on 2 threads once", res.Rows, res.Copy, copied)
	}
	if outOfOrder, _, _ := parquetLayout(t, out); outOfOrder != 0 {
		t.Errorf("%d rows out of timestamp order", outOfOrder)
	}
}

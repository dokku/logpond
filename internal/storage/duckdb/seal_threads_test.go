package duckdb_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
	duckdbdriver "github.com/marcboeker/go-duckdb/v2"
)

// These tests check the seal's final copy on several threads (#141).
// They set package-level seams, so none runs in parallel.

// threadsSegment is an ordered segment of 20,000 rows sealed in slices
// of 1MB, so the copy reads several parts.
func threadsSegment(t *testing.T) *duckdb.Connection {
	t.Helper()
	t.Cleanup(duckdb.SetSealSliceBytesForTest(1 << 20))
	c := orderSegment(t, 0)
	fillSegment(t, c, orderBase, 20000, 600, 500)
	return c
}

// wideThreadsSegment is an ordered segment of 4,000 rows of 8KB events
// sealed in slices of 1MB, about 64 rows a part.
func wideThreadsSegment(t *testing.T) *duckdb.Connection {
	t.Helper()
	t.Cleanup(duckdb.SetSealSliceBytesForTest(1 << 20))
	c := orderSegment(t, 0)
	fillSegment(t, c, orderBase, 4000, 8192, 500)
	return c
}

// threadsSetting reads the threads setting on a connection the pool's
// connector sets up afresh, as one opened during the copy would be.
func threadsSetting(t *testing.T, c *duckdb.Connection) string {
	t.Helper()
	ctx := context.Background()
	conn, err := c.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var n string
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('threads')").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// On two threads the copy keeps the rows in order, a connection opened
// during it gets two threads, the sealed file of wide events has one
// row group a part (DuckDB 1.4.1's order-keeping batch copy; narrow
// rows are merged up to ROW_GROUP_SIZE, and a future DuckDB that merges
// wide ones fails here), and the seal is back on one thread after the
// copy.
func TestExportParquetWith_CopyThreads(t *testing.T) {
	c := wideThreadsSegment(t)
	parts := 0
	defer duckdb.SetSealPartHook(func(string) { parts++ })()
	var during string
	defer duckdb.SetSealCopyHook(func(int) error {
		during = threadsSetting(t, c)
		return nil
	})()
	out := filepath.Join(t.TempDir(), "out.parquet")
	res, err := c.ExportParquetWith(context.Background(), out, duckdb.SealExportOptions{CopyThreads: 2})
	if err != nil {
		t.Fatal(err)
	}
	if res != (duckdb.SealExportResult{CopyThreads: 2}) {
		t.Errorf("result = %+v, want 2 threads and no fallback", res)
	}
	if during != "2" {
		t.Errorf("threads during the copy = %s, want 2", during)
	}
	if after := threadsSetting(t, c); after != "1" {
		t.Errorf("threads after the copy = %s, want 1 until Thaw", after)
	}
	checkSealedRows(t, c, out)
	if _, groups, _ := parquetLayout(t, out); parts < 3 || groups != int64(parts) {
		t.Errorf("%d row groups from %d parts, want one a part", groups, parts)
	}
}

// ThreadedSliceBytes cuts a seal whose copy runs on several threads
// into larger slices (#322): a quarter of the parts, so a quarter of
// the row groups, with every row kept in order. On one thread it does
// nothing.
func TestExportParquetWith_ThreadedSliceBytes(t *testing.T) {
	seal := func(o duckdb.SealExportOptions) (parts int, groups int64) {
		t.Helper()
		c := wideThreadsSegment(t)
		defer duckdb.SetSealPartHook(func(string) { parts++ })()
		out := filepath.Join(t.TempDir(), "out.parquet")
		if _, err := c.ExportParquetWith(context.Background(), out, o); err != nil {
			t.Fatal(err)
		}
		checkSealedRows(t, c, out)
		_, groups, _ = parquetLayout(t, out)
		return parts, groups
	}
	small, _ := seal(duckdb.SealExportOptions{CopyThreads: 2})
	large, groups := seal(duckdb.SealExportOptions{CopyThreads: 2, ThreadedSliceBytes: 4 << 20})
	if small < 8 || large > small/3 || groups != int64(large) {
		t.Errorf("4MiB slices: %d parts and %d row groups, against %d parts at 1MiB; want about a quarter, one group a part", large, groups, small)
	}
	if one, _ := seal(duckdb.SealExportOptions{ThreadedSliceBytes: 4 << 20}); one != small {
		t.Errorf("one thread: %d parts, want %d (ThreadedSliceBytes unused)", one, small)
	}
}

// One thread, the default, writes row groups of sealCopyRowGroupRows
// as before: fewer than the parts.
func TestExportParquetWith_OneThread(t *testing.T) {
	c := threadsSegment(t)
	parts := 0
	defer duckdb.SetSealPartHook(func(string) { parts++ })()
	var seen []int
	defer duckdb.SetSealCopyHook(func(n int) error {
		seen = append(seen, n)
		return nil
	})()
	out := filepath.Join(t.TempDir(), "out.parquet")
	res, err := c.ExportParquetWith(context.Background(), out, duckdb.SealExportOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res != (duckdb.SealExportResult{CopyThreads: 1}) || !slices.Equal(seen, []int{1}) {
		t.Errorf("result = %+v, copies on %v, want one copy on one thread", res, seen)
	}
	checkSealedRows(t, c, out)
	if _, groups, _ := parquetLayout(t, out); groups >= int64(parts) {
		t.Errorf("%d row groups from %d parts, want fewer", groups, parts)
	}
}

// A copy that runs out of memory on several threads is copied again on
// one, from the same parts, and reports the fallback.
func TestExportParquetWith_CopyFallback(t *testing.T) {
	c := threadsSegment(t)
	var seen []int
	defer duckdb.SetSealCopyHook(func(n int) error {
		seen = append(seen, n)
		if n > 1 {
			return &duckdbdriver.Error{Type: duckdbdriver.ErrorTypeOutOfMemory, Msg: "Out of Memory Error: injected"}
		}
		return nil
	})()
	parts := 0
	defer duckdb.SetSealPartHook(func(string) { parts++ })()
	out := filepath.Join(t.TempDir(), "out.parquet")
	res, err := c.ExportParquetWith(context.Background(), out, duckdb.SealExportOptions{CopyThreads: 2})
	if err != nil {
		t.Fatal(err)
	}
	if res != (duckdb.SealExportResult{CopyThreads: 1, CopyFallback: true}) {
		t.Errorf("result = %+v, want a fallback to one thread", res)
	}
	if !slices.Equal(seen, []int{2, 1}) {
		t.Errorf("copies on %v threads, want [2 1]", seen)
	}
	if parts == 0 {
		t.Fatal("no parts written")
	}
	checkSealedRows(t, c, out)
}

// A temp-space failure, which IsOutOfMemory also matches, is not about
// threads: it is returned without a copy on one thread.
func TestExportParquetWith_TempSpaceNoFallback(t *testing.T) {
	c := threadsSegment(t)
	var seen []int
	injected := &duckdbdriver.Error{Type: duckdbdriver.ErrorTypeOutOfMemory,
		Msg: "Out of Memory Error: failed to offload data block: could not write past max_temp_directory_size"}
	defer duckdb.SetSealCopyHook(func(n int) error {
		seen = append(seen, n)
		return injected
	})()
	_, err := c.ExportParquetWith(context.Background(), filepath.Join(t.TempDir(), "out.parquet"), duckdb.SealExportOptions{CopyThreads: 2})
	if !duckdb.IsTempSpaceExhausted(err) {
		t.Fatalf("err = %v, want the temp-space error", err)
	}
	if !slices.Equal(seen, []int{2}) {
		t.Errorf("copies on %v threads, want [2] only", seen)
	}
}

// A seal cancelled during its copy is put back on one thread anyway.
func TestExportParquetWith_CancelClearsThreads(t *testing.T) {
	c := threadsSegment(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer duckdb.SetSealCopyHook(func(int) error {
		cancel()
		return ctx.Err()
	})()
	_, err := c.ExportParquetWith(ctx, filepath.Join(t.TempDir(), "out.parquet"), duckdb.SealExportOptions{CopyThreads: 2})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want cancelled", err)
	}
	if n := threadsSetting(t, c); n != "1" {
		t.Errorf("threads after a cancelled copy = %s, want 1", n)
	}
	c.Thaw()
}

// Slices stay sealSliceBytes outside a soak build whatever the copy's
// threads, unless ThreadedSliceBytes is set and the copy runs on
// several threads (#322).
func TestSealSliceBytes(t *testing.T) {
	for _, threads := range []int{0, 1, 2, 4} {
		if got := duckdb.SealSliceBytesFor(268_435_456, threads, 0); got != 8<<20 {
			t.Errorf("threads %d: slice %d, want 8MiB", threads, got)
		}
		want := int64(8 << 20)
		if threads > 1 {
			want = 67_108_875
		}
		if got := duckdb.SealSliceBytesFor(1_073_742_000, threads, 67_108_875); got != want {
			t.Errorf("threads %d with threaded slices: slice %d, want %d", threads, got, want)
		}
	}
}

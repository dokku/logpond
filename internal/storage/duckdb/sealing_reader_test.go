package duckdb_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// keyedRows reads every row's key and raw, in key order, from q.
type querier interface {
	Query(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func keyedRows(t *testing.T, q querier) []string {
	t.Helper()
	rows, err := q.Query(context.Background(), keyedSQL)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var f, r int64
		var raw string
		if err := rows.Scan(&f, &r, &raw); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, fmt.Sprintf("%d/%d/%s", f, r, raw))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

const keyedSQL = `SELECT lp_file, lp_row, rest FROM events_keyed ORDER BY lp_file, lp_row`

// twoFileConn opens a segment with rows in both files and a WAL left on
// the second, so the reader sees both a checkpointed file and a WAL.
func twoFileConn(t *testing.T) (*duckdb.Connection, string) {
	t.Helper()
	ctx := context.Background()
	c, dir := openFreezeConn(t)
	duckdb.SetWriteFileForTest(c, duckdb.CatalogA)
	if err := c.InsertBatch(ctx, freezeEvents("direct", 5000)); err != nil {
		t.Fatalf("insert: %v", err)
	}
	for i := range 20 {
		if err := c.InsertBatch(ctx, freezeEvents(fmt.Sprintf("a%d", i), 10)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	duckdb.SetWriteFileForTest(c, duckdb.CatalogB)
	for i := range 20 {
		if err := c.InsertBatch(ctx, freezeEvents(fmt.Sprintf("b%d", i), 10)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	return c, dir
}

func openReader(t *testing.T, c *duckdb.Connection, tmp string) *duckdb.Reader {
	t.Helper()
	r, err := duckdb.OpenReader(context.Background(), c.Path(), duckdb.ReaderOptions{
		TempDir: tmp, MemoryLimit: 64 << 20, Threads: 1, MaxTempBytes: -1,
	})
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// A reader on a frozen segment sees the writer's rows with the same
// keys, before and after the checkpoint at freeze, and over a WAL it
// replays in memory (#209).
func TestReader_SameRowsAndKeysAsWriter(t *testing.T) {
	ctx := context.Background()
	c, dir := twoFileConn(t)
	want := keyedRows(t, c)
	if len(want) != 5400 {
		t.Fatalf("writer rows = %d, want 5400", len(want))
	}
	if err := c.Freeze(ctx); err != nil {
		t.Fatalf("freeze: %v", err)
	}
	if c.WALBytes() == 0 {
		t.Fatal("expected a WAL before the checkpoint at freeze")
	}

	// Over the WAL first: the fallback when the checkpoint fails.
	wal := openReader(t, c, filepath.Join(dir, "r1"))
	got := keyedRows(t, wal)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reader over the WAL: %d rows, want %d with the same keys", len(got), len(want))
	}
	_ = wal.Close()

	if err := c.CheckpointFrozen(ctx); err != nil {
		t.Fatalf("checkpoint at freeze: %v", err)
	}
	if n := c.WALBytes(); n != 0 {
		t.Fatalf("WAL bytes after the checkpoint at freeze = %d, want 0", n)
	}
	r := openReader(t, c, filepath.Join(dir, "r2"))
	got = keyedRows(t, r)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reader after the checkpoint: %d rows, want %d with the same keys", len(got), len(want))
	}
	n, err := r.CountUnordered(ctx, "SELECT count(*) FROM events")
	if err != nil || n != 5400 {
		t.Fatalf("CountUnordered = %d, %v; want 5400", n, err)
	}
	var scanned int
	if err := r.QueryUnordered(ctx, func(rows *sql.Rows) error {
		scanned = 0
		for rows.Next() {
			scanned++
		}
		return rows.Err()
	}, "SELECT rest FROM events"); err != nil || scanned != 5400 {
		t.Fatalf("QueryUnordered = %d rows, %v; want 5400", scanned, err)
	}
	if _, err := r.Query(ctx, "INSERT INTO a.main.events (timestamp, source) VALUES (now(), 'x')"); err == nil {
		t.Fatal("the reader took a write")
	}
	// A second checkpoint at freeze has nothing to do.
	if err := c.CheckpointFrozen(ctx); err != nil {
		t.Fatalf("second checkpoint at freeze: %v", err)
	}
}

// From the freeze on, the writer runs no read: a read is refused at
// once, in every form, and Thaw lets reads in again with a fresh read
// context (#209).
func TestFreeze_RefusesReadsUntilThaw(t *testing.T) {
	ctx := context.Background()
	c, _ := openFreezeConn(t)
	if err := c.InsertBatch(ctx, freezeEvents("a", 10)); err != nil {
		t.Fatal(err)
	}
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Query(ctx, "SELECT 1"); !errors.Is(err, duckdb.ErrFrozenRead) {
		t.Fatalf("Query on a frozen writer: %v, want ErrFrozenRead", err)
	}
	if _, err := c.CountUnordered(ctx, "SELECT count(*) FROM events"); !errors.Is(err, duckdb.ErrFrozenRead) {
		t.Fatalf("CountUnordered on a frozen writer: %v, want ErrFrozenRead", err)
	}
	if err := c.QueryUnordered(ctx, func(*sql.Rows) error { return nil }, "SELECT 1"); !errors.Is(err, duckdb.ErrFrozenRead) {
		t.Fatalf("QueryUnordered on a frozen writer: %v, want ErrFrozenRead", err)
	}
	if got := duckdb.ReadRetries(c); got != 0 {
		t.Fatalf("read retries = %d, want 0", got)
	}
	// The seal's own reads still run.
	if n := rowCount(t, c); n != 10 {
		t.Fatalf("rows = %d", n)
	}
	c.Thaw()
	rows, err := c.Query(ctx, "SELECT count(*) FROM events")
	if err != nil {
		t.Fatalf("Query after Thaw: %v", err)
	}
	var n int64
	if !rows.Next() || rows.Scan(&n) != nil || n != 10 {
		t.Fatalf("count after Thaw = %d", n)
	}
	_ = rows.Close()
	if n, err := c.CountUnordered(ctx, "SELECT count(*) FROM events"); err != nil || n != 10 {
		t.Fatalf("CountUnordered after Thaw = %d, %v", n, err)
	}
}

// A read running at the freeze is interrupted and answers
// ErrFrozenRead, and the freeze does not wait for it to run to its end
// (#209).
func TestFreeze_InterruptsARunningRead(t *testing.T) {
	ctx := context.Background()
	c, _ := openFreezeConn(t)
	in := make(chan struct{})
	var once sync.Once
	defer duckdb.SetQueryAttemptHook(func() { once.Do(func() { close(in) }) })()
	done := make(chan error, 1)
	go func() {
		rows, err := c.Query(ctx, "SELECT sum(i) FROM range(100000000000) t(i)")
		if err == nil {
			_ = rows.Close()
		}
		done <- err
	}()
	<-in
	time.Sleep(20 * time.Millisecond)
	start := time.Now()
	if err := c.Freeze(ctx); err != nil {
		t.Fatalf("freeze: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Freeze took %s with a running read", d)
	}
	if err := <-done; !errors.Is(err, duckdb.ErrFrozenRead) {
		t.Fatalf("the running read returned %v, want ErrFrozenRead", err)
	}
}

// A read whose own context ends gets its own error, not ErrFrozenRead.
func TestFreeze_CallerContextWins(t *testing.T) {
	c, _ := openFreezeConn(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Query(ctx, "SELECT 1"); errors.Is(err, duckdb.ErrFrozenRead) {
		t.Fatalf("a cancelled read on an open writer returned ErrFrozenRead")
	}
}

// The freeze holds the read gate once and releases it once, however
// often Freeze runs (ExportParquet freezes again), for a window seal and
// a late seal's private instance, through Thaw and Close (#209).
func TestFreeze_HoldsOnceReleasesOnce(t *testing.T) {
	ctx := context.Background()
	c, dir := openFreezeConn(t)
	if err := c.InsertBatch(ctx, freezeEvents("a", 10)); err != nil {
		t.Fatal(err)
	}
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.ExportParquet(ctx, filepath.Join(dir, "out.parquet")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("export: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("ExportParquet blocked on a second freeze")
	}
	c.Thaw()
	c.Thaw()
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()

	// A failed reopen, then Close.
	c2, _ := openFreezeConn(t)
	if err := c2.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	duckdb.SetBrokenForTest(c2, true)
	_ = c2.Close()

	// The late seal's private instance freezes inside ExportParquetWith.
	late := filepath.Join(dir, "late.duckdb")
	lc, err := duckdb.Open(ctx, late, "128MB")
	if err != nil {
		t.Fatal(err)
	}
	if err := lc.InsertBatch(ctx, freezeEvents("late", 5)); err != nil {
		t.Fatal(err)
	}
	_ = lc.Close()
	if err := duckdb.FoldWAL(ctx, late); err != nil {
		t.Fatalf("fold: %v", err)
	}
	res, err := duckdb.ExportLateParquet(ctx, late, filepath.Join(dir, "late.parquet"), "202605121400", duckdb.PrivateOptions{MemoryLimit: "128MB"}, duckdb.SealExportOptions{})
	if err != nil || res.Rows != 5 {
		t.Fatalf("late export = %d rows, %v", res.Rows, err)
	}
}

func fileSum(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "absent"
	}
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// With checkpoint on shutdown off, closing a frozen writer that still
// has a WAL writes nothing, and a reader open on the files reads every
// row during and after the close (#209).
func TestDisableCheckpointOnShutdown_CloseWritesNothing(t *testing.T) {
	ctx := context.Background()
	c, dir := twoFileConn(t)
	want := keyedRows(t, c)
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	r := openReader(t, c, filepath.Join(dir, "r"))
	paths := duckdb.FilePaths(c.Path())
	before := map[string]string{}
	for _, p := range paths {
		before[p] = fileSum(t, p)
	}
	if before[c.Path()+".b.wal"] == "absent" {
		t.Fatal("expected a WAL on file b")
	}
	stop := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				errs <- nil
				return
			default:
			}
			n, err := r.CountUnordered(ctx, "SELECT count(*) FROM events")
			if err != nil || n != int64(len(want)) {
				errs <- fmt.Errorf("reader count during the close = %d, %v", n, err)
				return
			}
		}
	}()
	if err := c.DisableCheckpointOnShutdown(ctx); err != nil {
		t.Fatalf("pragma: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	close(stop)
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		if got := fileSum(t, p); got != before[p] {
			t.Fatalf("%s changed when the writer closed", filepath.Base(p))
		}
	}
	got := keyedRows(t, r)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reader after the writer closed: %d rows, want %d", len(got), len(want))
	}
}

// Close interrupts the reader's statements, closes rows still held, and
// returns only once its pool has no connection left (#209).
func TestReader_CloseDrains(t *testing.T) {
	ctx := context.Background()
	c, dir := twoFileConn(t)
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	r := openReader(t, c, filepath.Join(dir, "r"))
	rows, err := r.Query(ctx, "SELECT rest FROM events")
	if err != nil {
		t.Fatal(err)
	}
	running := make(chan error, 1)
	go func() {
		_, err := r.CountUnordered(ctx, "SELECT count(*) FROM range(100000000000) t(i), events LIMIT 1")
		running <- err
	}()
	time.Sleep(50 * time.Millisecond)
	closed := make(chan struct{})
	go func() {
		_ = r.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return")
	}
	if err := <-running; !errors.Is(err, duckdb.ErrReaderClosed) {
		t.Fatalf("running statement: %v, want ErrReaderClosed", err)
	}
	for rows.Next() {
	}
	_ = rows.Close()
	if _, err := r.Query(ctx, "SELECT 1"); !errors.Is(err, duckdb.ErrReaderClosed) {
		t.Fatalf("Query after Close: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "r")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the reader's spill folder is still there: %v", err)
	}
}

// temp_directory is set once per reader instance: a reader that has
// spilled still answers on a second pooled connection (#209).
func TestReader_SpilledReaderAnswersOnMoreConnections(t *testing.T) {
	ctx := context.Background()
	c, dir := twoFileConn(t)
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dir, "spill")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	// DuckDB 1.5 merges a spilled sort 122,880 rows at a time on one
	// thread too, so this one needs over 20MiB where 1.4 did with 16
	// (#449). Logpond's own reads sort no more than a page and need at
	// most 14MiB of the 16MiB that a reader thread gets at least.
	r, err := duckdb.OpenReader(ctx, c.Path(), duckdb.ReaderOptions{TempDir: tmp, MemoryLimit: 48 << 20, Threads: 1, MaxTempBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.CountUnordered(ctx, "SELECT count(*) FROM (SELECT i, md5(i::VARCHAR) FROM range(3000000) t(i) ORDER BY 2)"); err != nil {
		t.Fatalf("spilling sort: %v", err)
	}
	// Hold rows on the connections in the pool, so the next statement
	// opens a new one, then spill on it.
	var held []*sql.Rows
	for range 3 {
		rows, err := r.Query(ctx, "SELECT 1")
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, rows)
	}
	if _, err := r.CountUnordered(ctx, "SELECT count(*) FROM (SELECT i, md5(i::VARCHAR) FROM range(3000000) t(i) ORDER BY 2)"); err != nil {
		t.Fatalf("spilling sort on a new connection: %v", err)
	}
	for _, rows := range held {
		_ = rows.Close()
	}
}

// A freeze landing as a read's statement returns (after QueryContext,
// before its freeze watch ends) hands on no rows: the read answers
// ErrFrozenRead, so it is routed to the reader rather than read rows
// that would end part way through (#209 review).
func TestFreeze_AsTheStatementReturns(t *testing.T) {
	ctx := context.Background()
	c, _ := openFreezeConn(t)
	if err := c.InsertBatch(ctx, freezeEvents("a", 10)); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	frozen := make(chan error, 1)
	defer duckdb.SetQueryReturnedHook(func() {
		once.Do(func() {
			go func() { frozen <- c.Freeze(ctx) }()
			// The freeze cancels the read scope before it waits for this
			// read to leave the gate.
			deadline := time.Now().Add(5 * time.Second)
			for !duckdb.FrozenHeld(c) && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
		})
	})()
	rows, err := c.Query(ctx, "SELECT rest FROM events")
	if !errors.Is(err, duckdb.ErrFrozenRead) || rows != nil {
		t.Fatalf("read = %v, %v; want no rows and ErrFrozenRead", rows, err)
	}
	if err := <-frozen; err != nil {
		t.Fatalf("freeze: %v", err)
	}
}

// A read arriving while a frozen writer is mid-Reopen (an invalidating
// checkpoint at freeze) answers ErrFrozenRead at once, rather than wait
// for the reopen (#209 P2).
func TestFreeze_ReadDuringAFrozenReopen(t *testing.T) {
	ctx := context.Background()
	var block atomic.Bool
	inAttach, letAttach := make(chan struct{}), make(chan struct{})
	var once sync.Once
	c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), duckdb.OpenOptions{
		MemoryLimit: "128MB",
		BeforeAttach: func() error {
			if block.Load() {
				once.Do(func() { close(inAttach) })
				<-letAttach
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.InsertBatch(ctx, freezeEvents("a", 10)); err != nil {
		t.Fatal(err)
	}
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	block.Store(true)
	reopened := make(chan error, 1)
	go func() { reopened <- c.Reopen(ctx) }()
	<-inAttach
	start := time.Now()
	if _, err := c.Query(ctx, "SELECT rest FROM events"); !errors.Is(err, duckdb.ErrFrozenRead) {
		t.Errorf("query during the frozen reopen = %v, want ErrFrozenRead", err)
	}
	if _, err := c.CountUnordered(ctx, "SELECT count(*) FROM events"); !errors.Is(err, duckdb.ErrFrozenRead) {
		t.Errorf("count during the frozen reopen = %v, want ErrFrozenRead", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("reads during the frozen reopen took %s", d)
	}
	close(letAttach)
	if err := <-reopened; err != nil {
		t.Fatalf("reopen: %v", err)
	}
}

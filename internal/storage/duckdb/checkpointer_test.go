package duckdb_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #204: two files per active segment, checkpointed in the background.

var twoFileStart = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)

// wide returns n events of about 2KB, named prefix-i, at start plus i
// milliseconds plus offset.
func wide(prefix string, n int, offset time.Duration) []ingest.Event {
	filler := strings.Repeat("abcdefghij", 200)
	out := make([]ingest.Event, n)
	for i := range out {
		out[i] = ingest.Event{
			Timestamp:  twoFileStart.Add(time.Duration(i)*time.Millisecond + offset),
			Source:     "default",
			Attributes: map[string]any{},
			Rest:       fmt.Sprintf("%s-%d %s", prefix, i, filler),
		}
	}
	return out
}

// batchOverThreshold is a batch of about 1.2MB, past a 1MB threshold.
func batchOverThreshold(prefix string) []ingest.Event { return wide(prefix, 600, 0) }

// ckptRecorder is a CheckpointObserver for tests.
type ckptRecorder struct {
	mu                         sync.Mutex
	ok, failed, waits, overCap int
	warns                      int
	files                      []string
	held                       [][]string
	reopenFailed               []error
}

func (r *ckptRecorder) ObserveReopenFailed(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reopenFailed = append(r.reopenFailed, err)
}

func (r *ckptRecorder) reopenFailures() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error(nil), r.reopenFailed...)
}

func (r *ckptRecorder) ObserveHeldReads(_ int, reads []string, _ time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.held = append(r.held, reads)
}

func (r *ckptRecorder) heldReports() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]string(nil), r.held...)
}

func (r *ckptRecorder) ObserveCheckpoint(file string, _ int64, _ time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.files = append(r.files, file)
	if err != nil {
		r.failed++
	} else {
		r.ok++
	}
}

func (r *ckptRecorder) ObserveCheckpointWait(time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.waits++
}

func (r *ckptRecorder) ObserveOverCap(_ string, _ int64, warn bool, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.overCap++
	if warn {
		r.warns++
	}
}

func (r *ckptRecorder) snapshot() ckptRecorder {
	r.mu.Lock()
	defer r.mu.Unlock()
	return ckptRecorder{ok: r.ok, failed: r.failed, waits: r.waits, overCap: r.overCap, warns: r.warns, files: append([]string(nil), r.files...)}
}

// gate holds background checkpoints in BeforeCheckpoint until released.
type gate struct {
	entered  chan string
	release  chan struct{}
	once     sync.Once
	inFlight atomic.Int32 // checkpoints between the hook and their return
	calls    atomic.Int32
}

func newGate() *gate {
	return &gate{entered: make(chan string, 64), release: make(chan struct{})}
}

func (g *gate) hook(file string) {
	g.calls.Add(1)
	g.inFlight.Add(1)
	g.entered <- file
	<-g.release
}

func (g *gate) after(string) { g.inFlight.Add(-1) }

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

// waitEntered waits for a checkpoint to reach the hook and returns its
// file.
func (g *gate) waitEntered(t *testing.T) string {
	t.Helper()
	select {
	case f := <-g.entered:
		return f
	case <-time.After(10 * time.Second):
		t.Fatal("no checkpoint started")
		return ""
	}
}

// openTwoFile opens a file-backed connection with a 1MB checkpoint
// threshold, the gate's hooks and a recorder. The gate is opened before
// the connection closes in cleanup.
func openTwoFile(t *testing.T, g *gate, attach func()) (*duckdb.Connection, string, *ckptRecorder) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	rec := &ckptRecorder{}
	opts := duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 20, Observer: rec, OnAttach: attach}
	if g != nil {
		opts.BeforeCheckpoint = g.hook
	}
	c, err := duckdb.OpenWith(context.Background(), path, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if g != nil {
		duckdb.SetCheckpointTestHooks(c, nil, g.after)
	}
	t.Cleanup(func() {
		if g != nil {
			g.open()
		}
		_ = c.Close()
	})
	return c, path, rec
}

func mustInsert(t *testing.T, c *duckdb.Connection, evs []ingest.Event) {
	t.Helper()
	if err := c.InsertBatch(context.Background(), evs); err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func catalogCount(t *testing.T, c *duckdb.Connection, cat string) int64 {
	t.Helper()
	var n int64
	if err := c.DB().QueryRowContext(context.Background(), "SELECT count(*) FROM "+cat+".events").Scan(&n); err != nil {
		t.Fatalf("count %s: %v", cat, err)
	}
	return n
}

// returnsWithin runs fn in a goroutine and reports whether it returned
// within d; the channel gets its error when it does.
func returnsWithin(fn func() error, d time.Duration) (chan error, bool) {
	ch := make(chan error, 1)
	go func() { ch <- fn() }()
	select {
	case err := <-ch:
		ch <- err
		return ch, true
	case <-time.After(d):
		return ch, false
	}
}

func waitErr(t *testing.T, ch chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

func TestFilePaths(t *testing.T) {
	got := duckdb.FilePaths("/d/x.duckdb")
	want := []string{"/d/x.duckdb", "/d/x.duckdb.wal", "/d/x.duckdb.b", "/d/x.duckdb.b.wal"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("FilePaths = %v, want %v", got, want)
	}
}

// Writes switch files at the threshold, reads and the seal's export
// cover both files, and the export is in timestamp order.
func TestTwoFiles_RoutingAndView(t *testing.T) {
	ctx := context.Background()
	c, path, _ := openTwoFile(t, nil, nil)
	if got := duckdb.WriteFile(c); got != duckdb.CatalogA {
		t.Fatalf("first writes go to %s, want a", got)
	}
	mustInsert(t, c, wide("one", 600, 0))
	if got := duckdb.WriteFile(c); got != duckdb.CatalogB {
		t.Fatalf("after the threshold writes go to %s, want b", got)
	}
	if !duckdb.WaitIdle(c, 30*time.Second) {
		t.Fatal("checkpoint did not finish")
	}
	// Interleaved with the first batch's timestamps.
	mustInsert(t, c, wide("two", 600, 500*time.Microsecond))
	if a, b := catalogCount(t, c, "a"), catalogCount(t, c, "b"); a != 600 || b != 600 {
		t.Fatalf("a holds %d rows, b %d; want 600 each", a, b)
	}
	if n := rowCount(t, c); n != 1200 {
		t.Fatalf("RowCount = %d, want 1200", n)
	}
	lo, hi, ok, err := c.TimeRange(ctx)
	if err != nil || !ok || !lo.Equal(twoFileStart) || !hi.Equal(twoFileStart.Add(599*time.Millisecond+500*time.Microsecond)) {
		t.Errorf("TimeRange = %v %v %v %v", lo, hi, ok, err)
	}
	if _, err := os.Stat(path + ".b"); err != nil {
		t.Errorf("file B: %v", err)
	}

	out := filepath.Join(t.TempDir(), "out.parquet")
	if err := c.ExportParquet(ctx, out); err != nil {
		t.Fatalf("export: %v", err)
	}
	r, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var n, unordered int64
	err = r.Conn().QueryRowContext(ctx, fmt.Sprintf(`SELECT count(*), count(*) FILTER (WHERE prev > "timestamp") FROM (
		SELECT "timestamp", lag("timestamp") OVER () AS prev FROM read_parquet('%s'))`, out)).Scan(&n, &unordered)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1200 || unordered != 0 {
		t.Errorf("parquet holds %d rows, %d out of order; want 1200 in order", n, unordered)
	}
}

// A write to the other file commits while a checkpoint runs.
func TestTwoFiles_WriteDuringCheckpoint(t *testing.T) {
	g := newGate()
	c, _, _ := openTwoFile(t, g, nil)
	mustInsert(t, c, batchOverThreshold("one"))
	if f := g.waitEntered(t); f != duckdb.CatalogA {
		t.Fatalf("checkpoint of %s, want a", f)
	}
	ch, ok := returnsWithin(func() error { return c.InsertBatch(context.Background(), wide("two", 10, time.Second)) }, 2*time.Second)
	if !ok {
		g.open()
		t.Fatal("a write waited for the other file's checkpoint")
	}
	if err := <-ch; err != nil {
		t.Fatal(err)
	}
	g.open()
	duckdb.WaitIdle(c, 30*time.Second)
	if n := rowCount(t, c); n != 610 {
		t.Errorf("rows = %d, want 610", n)
	}
}

// TestTwoFiles_LongCheckpointDoesNotBlockWrites is the planner's
// experiment 3 as a test: a real checkpoint of tens of megabytes in A,
// and inserts into B that commit while DuckDB's CHECKPOINT statement
// runs. When the statement runs longer than the stall margin and no
// insert into b commits before it returns, DuckDB stalled writes to b
// and the test fails. The margin is the larger of stallFloor and
// stallFactor times the median latency of the run's inserts into b, so
// it arms on fast machines and grows on slow ones (#379). The statement
// starts only after the last of the large inserts has committed, so
// none of them can be in flight while it runs. A shorter statement
// proves nothing about DuckDB, so a's checkpoint is also held open
// after the statement returns until an insert into b that began while
// it ran has committed, or until a timeout fails the test (#376). The
// hold only proves that the checkpointer itself does not block writes,
// which TestTwoFiles_WriteDuringCheckpoint also covers; it keeps the
// test from depending on how long the checkpoint takes.
func TestTwoFiles_LongCheckpointDoesNotBlockWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 70MB")
	}
	// A passing run needs an insert into b that begins after the
	// statement does to commit before it returns. stallFactor lets an
	// insert during the checkpoint run 20 times longer than the median,
	// which covers the slow container of #376, where passing runs
	// committed only 2-21 inserts over the whole checkpoint, and a
	// container capped at half a CPU, whose median insert reached 53ms.
	// stallFloor keeps a single scheduler or GC pause from failing a run
	// whose median insert takes under a millisecond, and is low enough
	// that the 60-300ms statements of a fast machine still arm the check.
	// A stalled run has one insert that spans the whole statement, so at
	// least calibrationInserts latencies are taken, extra inserts after
	// the checkpoint making up the count, to keep that one from moving
	// the median.
	const (
		holdTimeout        = 30 * time.Second
		stallFloor         = 50 * time.Millisecond
		stallFactor        = 20
		calibrationInserts = 21
	)
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	rec := &ckptRecorder{}
	base := time.Now()
	since := func() int64 { return int64(time.Since(base)) + 1 }
	var (
		startedAt  atomic.Int64 // when a's checkpoint began, 0 before
		stmtDoneAt atomic.Int64 // when a's CHECKPOINT statement returned, 0 before
		done       atomic.Bool  // a's checkpoint is over, hold included
		held       atomic.Bool  // the hold has run once
		timedOut   atomic.Bool  // the hold gave up waiting for b
		during     atomic.Int32 // inserts into b begun and committed during a's checkpoint
		duringSt   atomic.Int32 // of those, the ones committed before the statement returned
	)
	committed := make(chan struct{})
	var commitOnce sync.Once
	loaded := make(chan struct{}) // closed once the large inserts have committed
	stop := make(chan struct{})
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 64 << 20, Observer: rec})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Runs before c.Close, so a test that stops early never leaves the
	// checkpoint waiting for loaded or in the hold.
	defer close(stop)
	// The hooks belong to c alone; no other connection runs them.
	duckdb.SetCheckpointTestHooks(c, func(f string) error {
		if f == duckdb.CatalogA {
			select {
			case <-loaded:
			case <-stop:
			}
			startedAt.CompareAndSwap(0, since())
		}
		return nil
	}, func(f string) {
		if f != duckdb.CatalogA || !held.CompareAndSwap(false, true) {
			return
		}
		stmtDoneAt.Store(since())
		select {
		case <-committed:
		case <-stop:
		case <-time.After(holdTimeout):
			timedOut.Store(true)
		}
		done.Store(true)
	})
	// b's first write creates its WAL file, which takes up to 100ms and
	// is not a stall, so it happens before a's checkpoint.
	if _, err := c.DB().ExecContext(ctx, "CREATE TABLE "+duckdb.CatalogB+".warm (x INTEGER); DROP TABLE "+duckdb.CatalogB+".warm"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 32; i++ {
		mustInsert(t, c, wide(fmt.Sprintf("a%d", i), 1100, time.Duration(i)*time.Second))
	}
	if duckdb.WriteFile(c) != duckdb.CatalogB {
		t.Fatal("writes did not switch to b")
	}
	close(loaded)
	var latencies []time.Duration
	insertB := func(n int) {
		t.Helper()
		begin := time.Now()
		mustInsert(t, c, wide(fmt.Sprintf("b%d", n), 10, time.Hour))
		latencies = append(latencies, time.Since(begin))
	}
	deadline := time.Now().Add(2 * holdTimeout)
	n := 0
	for ; !done.Load(); n++ {
		if time.Now().After(deadline) {
			t.Fatal("a's checkpoint did not start or finish")
		}
		// Counted only when it began after a's checkpoint did and
		// committed before it ended.
		began := startedAt.Load() != 0
		insertB(n)
		if began && !done.Load() {
			if stmtDoneAt.Load() == 0 {
				duringSt.Add(1)
			}
			during.Add(1)
			commitOnce.Do(func() { close(committed) })
		}
	}
	for ; len(latencies) < calibrationInserts; n++ {
		insertB(n)
	}
	sorted := slices.Clone(latencies)
	slices.Sort(sorted)
	median := sorted[len(sorted)/2]
	margin := max(stallFloor, stallFactor*median)
	stmt := time.Duration(stmtDoneAt.Load() - startedAt.Load())
	armed := stmt > margin
	if armed && duringSt.Load() == 0 {
		t.Errorf("inserts into b stalled for the whole CHECKPOINT statement (%s, margin %s)", stmt.Round(time.Millisecond), margin.Round(time.Millisecond))
	}
	if timedOut.Load() || during.Load() == 0 {
		t.Errorf("no insert into b committed while a's checkpoint ran (held %s)", holdTimeout)
	}
	t.Logf("CHECKPOINT statement ran %s against a margin of %s (median insert %s over %d, stall check armed: %t); %d inserts into b committed during a's checkpoint, %d before the statement returned",
		stmt.Round(time.Millisecond), margin.Round(time.Millisecond), median.Round(10*time.Microsecond), len(latencies), armed, during.Load(), duringSt.Load())
}

// Every reopen and Close waits for a running checkpoint before the old
// instance closes, and nothing deadlocks (#204, review finding 1).
func TestTwoFiles_StoppingDuringCheckpoint(t *testing.T) {
	type env struct {
		c       *duckdb.Connection
		g       *gate
		attachs *atomic.Int32
		bad     *atomic.Int32
	}
	setup := func(t *testing.T) env {
		g := newGate()
		var attaches, bad atomic.Int32
		e := env{g: g, attachs: &attaches, bad: &bad}
		c, _, _ := openTwoFile(t, g, func() {
			attaches.Add(1)
			if g.inFlight.Load() != 0 {
				bad.Add(1)
			}
		})
		e.c = c
		mustInsert(t, c, batchOverThreshold("one"))
		g.waitEntered(t)
		return e
	}
	check := func(t *testing.T, e env) {
		t.Helper()
		if n := e.bad.Load(); n != 0 {
			t.Errorf("%d attaches ran while a checkpoint of the old instance was still running", n)
		}
	}

	t.Run("reopen", func(t *testing.T) {
		e := setup(t)
		ch, ok := returnsWithin(func() error { return duckdb.ReopenForTest(context.Background(), e.c) }, 200*time.Millisecond)
		if ok {
			t.Fatal("the reopen did not wait for the checkpoint")
		}
		e.g.open()
		if err := waitErr(t, ch, "reopen"); err != nil {
			t.Fatal(err)
		}
		check(t, e)
		if e.attachs.Load() != 2 {
			t.Errorf("%d attaches, want 2", e.attachs.Load())
		}
		if n := rowCount(t, e.c); n != 600 {
			t.Errorf("rows = %d, want 600", n)
		}
	})

	t.Run("close", func(t *testing.T) {
		e := setup(t)
		ch, ok := returnsWithin(e.c.Close, 200*time.Millisecond)
		if ok {
			t.Fatal("Close did not wait for the checkpoint")
		}
		e.g.open()
		if err := waitErr(t, ch, "close"); err != nil {
			t.Fatal(err)
		}
		if !duckdb.CheckpointerExited(e.c) {
			t.Error("the checkpointer goroutine is still running")
		}
		if err := e.c.Close(); err != nil {
			t.Errorf("second Close: %v", err)
		}
	})

	t.Run("close while a reopen waits", func(t *testing.T) {
		e := setup(t)
		reopen, _ := returnsWithin(func() error { return duckdb.ReopenForTest(context.Background(), e.c) }, 100*time.Millisecond)
		closed, _ := returnsWithin(e.c.Close, 100*time.Millisecond)
		e.g.open()
		_ = waitErr(t, reopen, "reopen")
		if err := waitErr(t, closed, "close"); err != nil {
			t.Fatal(err)
		}
		check(t, e)
	})

	t.Run("insert and reopen during close", func(t *testing.T) {
		e := setup(t)
		closed, _ := returnsWithin(e.c.Close, 100*time.Millisecond)
		insert, _ := returnsWithin(func() error { return e.c.InsertBatch(context.Background(), wide("late", 1, time.Hour)) }, 100*time.Millisecond)
		reopen, _ := returnsWithin(func() error { return duckdb.ReopenForTest(context.Background(), e.c) }, 100*time.Millisecond)
		e.g.open()
		if err := waitErr(t, closed, "close"); err != nil {
			t.Fatal(err)
		}
		if err := waitErr(t, insert, "insert"); err == nil {
			t.Error("an insert during Close succeeded")
		}
		if err := waitErr(t, reopen, "reopen"); err == nil {
			t.Error("a reopen during Close succeeded")
		}
		check(t, e)
	})

	t.Run("checkpointer's own fatal error", func(t *testing.T) {
		g := newGate()
		var attaches, bad atomic.Int32
		c, _, rec := openTwoFile(t, nil, func() {
			attaches.Add(1)
			if g.inFlight.Load() != 0 {
				bad.Add(1)
			}
		})
		var failed atomic.Bool
		duckdb.SetCheckpointTestHooks(c, func(string) error {
			if failed.CompareAndSwap(false, true) {
				return errors.New("database has been invalidated because of a previous fatal error")
			}
			return nil
		}, nil)
		mustInsert(t, c, batchOverThreshold("one"))
		deadline := time.Now().Add(10 * time.Second)
		for attaches.Load() < 2 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		duckdb.WaitIdle(c, 10*time.Second)
		if attaches.Load() != 2 {
			t.Fatalf("%d attaches, want 2 (one reopen)", attaches.Load())
		}
		if s := rec.snapshot(); s.failed != 1 {
			t.Errorf("%d failed checkpoints, want 1", s.failed)
		}
		mustInsert(t, c, wide("two", 5, time.Hour))
		if n := rowCount(t, c); n != 605 {
			t.Errorf("rows = %d, want 605", n)
		}
	})
}

// A write past the WAL cap waits for the other file's checkpoint, for
// a bounded time, and every wait and over-cap write is counted.
func TestTwoFiles_WalCap(t *testing.T) {
	fill := func(t *testing.T, c *duckdb.Connection) {
		// a's checkpoint is held; b takes 4 batches of 1.2MB, past the
		// 4MB cap.
		for i := 0; i < 4; i++ {
			ch, ok := returnsWithin(func() error {
				return c.InsertBatch(context.Background(), wide(fmt.Sprintf("b%d", i), 600, time.Duration(i+1)*time.Second))
			}, 5*time.Second)
			if !ok {
				t.Fatalf("write %d below the cap waited", i)
			}
			if err := <-ch; err != nil {
				t.Fatal(err)
			}
		}
	}

	t.Run("waits while the checkpoint runs", func(t *testing.T) {
		g := newGate()
		c, _, rec := openTwoFile(t, g, nil)
		mustInsert(t, c, batchOverThreshold("a"))
		g.waitEntered(t)
		fill(t, c)
		ch, ok := returnsWithin(func() error { return c.InsertBatch(context.Background(), wide("over", 10, time.Hour)) }, 300*time.Millisecond)
		if ok {
			t.Fatal("a write past the cap did not wait")
		}
		g.open()
		if err := waitErr(t, ch, "insert"); err != nil {
			t.Fatal(err)
		}
		if s := rec.snapshot(); s.waits != 1 {
			t.Errorf("%d waits counted, want 1 for the one write", s.waits)
		}
	})

	t.Run("bounded", func(t *testing.T) {
		defer duckdb.SetMaxCapWait(300 * time.Millisecond)()
		g := newGate()
		c, _, rec := openTwoFile(t, g, nil)
		mustInsert(t, c, batchOverThreshold("a"))
		g.waitEntered(t)
		fill(t, c)
		ch, ok := returnsWithin(func() error { return c.InsertBatch(context.Background(), wide("over", 10, time.Hour)) }, 5*time.Second)
		if !ok {
			t.Fatal("the write waited past the bound")
		}
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
		s := rec.snapshot()
		if s.waits == 0 || s.overCap == 0 || s.warns != 1 {
			t.Errorf("waits %d, over cap %d, warnings %d; want a wait, an over-cap write and one warning", s.waits, s.overCap, s.warns)
		}
		g.open()
	})

	t.Run("failing checkpoints never stall", func(t *testing.T) {
		c, _, rec := openTwoFile(t, nil, nil)
		duckdb.SetCheckpointTestHooks(c, func(string) error { return errors.New("injected checkpoint failure") }, nil)
		for i := 0; i < 12; i++ {
			ch, ok := returnsWithin(func() error {
				return c.InsertBatch(context.Background(), wide(fmt.Sprintf("f%d", i), 600, time.Duration(i)*time.Second))
			}, 5*time.Second)
			if !ok {
				t.Fatalf("write %d stalled behind failing checkpoints", i)
			}
			if err := <-ch; err != nil {
				t.Fatal(err)
			}
		}
		s := rec.snapshot()
		if s.failed == 0 || s.overCap == 0 {
			t.Errorf("failed %d, over cap %d; want both", s.failed, s.overCap)
		}
		if s.warns > 2 {
			t.Errorf("%d over-cap warnings, want at most one per file", s.warns)
		}
		if n := rowCount(t, c); n != 12*600 {
			t.Errorf("rows = %d, want %d", n, 12*600)
		}
	})
}

// A due checkpoint runs on the checkpointer's own connection while
// readers hold the rest of the pool (#204, review finding 2).
func TestTwoFiles_DedicatedConnection(t *testing.T) {
	ctx := context.Background()
	c, _, rec := openTwoFile(t, nil, nil)
	var held []*sql.Conn
	for i := 0; i < 3; i++ {
		conn, err := c.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, conn)
	}
	defer func() {
		for _, conn := range held {
			_ = conn.Close()
		}
	}()
	mustInsert(t, c, batchOverThreshold("one"))
	if !duckdb.WaitIdle(c, 10*time.Second) {
		t.Fatal("the checkpoint did not finish while readers held the pool")
	}
	if s := rec.snapshot(); s.ok == 0 {
		t.Error("no checkpoint ran")
	}
}

// ReleaseMemory runs on the checkpointer, re-checks the freeze before it
// evicts, and no checkpoint runs beside it (#204, review finding 3).
func TestTwoFiles_ReleaseMemory(t *testing.T) {
	ctx := context.Background()
	t.Run("freeze between its checkpoints", func(t *testing.T) {
		c, _, _ := openTwoFile(t, nil, nil)
		mustInsert(t, c, wide("one", 10, 0))
		var calls atomic.Int32
		froze := make(chan struct{})
		duckdb.SetCheckpointTestHooks(c, func(string) error {
			if calls.Add(1) == 2 {
				go func() {
					_ = c.Freeze(ctx)
				}()
				for !c.Frozen() {
					time.Sleep(time.Millisecond)
				}
				close(froze)
			}
			return nil
		}, nil)
		if err := c.ReleaseMemory(ctx, "64MB"); !errors.Is(err, duckdb.ErrFrozen) {
			t.Errorf("ReleaseMemory = %v, want ErrFrozen", err)
		}
		<-froze
		if got := c.MemoryLimit(); got != "128MB" {
			t.Errorf("memory limit = %q, want it unchanged at 128MB", got)
		}
	})

	t.Run("a file due during the release waits for it", func(t *testing.T) {
		g := newGate()
		c, _, rec := openTwoFile(t, nil, nil)
		var inFlight, maxInFlight atomic.Int32
		var calls atomic.Int32
		duckdb.SetCheckpointTestHooks(c, func(string) error {
			n := inFlight.Add(1)
			if n > maxInFlight.Load() {
				maxInFlight.Store(n)
			}
			if calls.Add(1) == 1 {
				// The file writes go to becomes due during the release.
				if err := c.InsertBatch(ctx, batchOverThreshold("during")); err != nil {
					t.Errorf("insert during the release: %v", err)
				}
			}
			return nil
		}, func(string) { inFlight.Add(-1) })
		_ = g
		if err := c.ReleaseMemory(ctx, "64MB"); err != nil {
			t.Fatalf("release: %v", err)
		}
		duckdb.WaitIdle(c, 10*time.Second)
		if maxInFlight.Load() != 1 {
			t.Errorf("%d checkpoints ran at once, want 1", maxInFlight.Load())
		}
		if s := rec.snapshot(); s.ok < 2 {
			t.Errorf("%d checkpoints, want the release's two", s.ok)
		}
		if got := c.MemoryLimit(); got != "64MB" {
			t.Errorf("memory limit = %q, want 64MB", got)
		}
		if n := rowCount(t, c); n != 600 {
			t.Errorf("rows = %d, want 600", n)
		}
	})
}

// Freeze waits for a running checkpoint, and none starts while frozen,
// from a write or from the retry timer.
func TestTwoFiles_Freeze(t *testing.T) {
	ctx := context.Background()
	t.Run("waits for a running checkpoint", func(t *testing.T) {
		g := newGate()
		c, _, _ := openTwoFile(t, g, nil)
		mustInsert(t, c, batchOverThreshold("one"))
		g.waitEntered(t)
		ch, ok := returnsWithin(func() error { return c.Freeze(ctx) }, 200*time.Millisecond)
		if ok {
			t.Fatal("Freeze did not wait for the checkpoint")
		}
		g.open()
		if err := waitErr(t, ch, "freeze"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("no retry while frozen", func(t *testing.T) {
		c, _, rec := openTwoFile(t, nil, nil)
		var calls atomic.Int32
		duckdb.SetCheckpointTestHooks(c, func(string) error {
			calls.Add(1)
			return errors.New("injected checkpoint failure")
		}, nil)
		mustInsert(t, c, batchOverThreshold("one"))
		duckdb.WaitIdle(c, 10*time.Second)
		if err := c.Freeze(ctx); err != nil {
			t.Fatal(err)
		}
		before := calls.Load()
		time.Sleep(1500 * time.Millisecond) // past the first 1s backoff
		if after := calls.Load(); after != before {
			t.Errorf("%d checkpoints started while frozen", after-before)
		}
		if s := rec.snapshot(); s.failed == 0 {
			t.Error("the injected failure was not observed")
		}
	})
}

// A checkpoint that fails without invalidating is retried after the
// backoff, and keeps every row.
func TestTwoFiles_FailedCheckpointRetried(t *testing.T) {
	c, path, rec := openTwoFile(t, nil, nil)
	var calls atomic.Int32
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if calls.Add(1) == 1 {
			return errors.New("injected checkpoint failure")
		}
		return nil
	}, nil)
	mustInsert(t, c, batchOverThreshold("one"))
	deadline := time.Now().Add(10 * time.Second)
	for rec.snapshot().ok == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	s := rec.snapshot()
	if s.failed != 1 || s.ok == 0 {
		t.Fatalf("failed %d, ok %d; want a failure then a retry", s.failed, s.ok)
	}
	if st, err := os.Stat(path + ".wal"); err == nil && st.Size() >= 1<<20 {
		t.Errorf("a's WAL is still %d bytes after the retry", st.Size())
	}
	if n := rowCount(t, c); n != 600 {
		t.Errorf("rows = %d, want 600", n)
	}
}

// A reopen and a close and open replay both files and recreate the
// view.
func TestTwoFiles_ReopenKeepsBothFiles(t *testing.T) {
	ctx := context.Background()
	c, path, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, batchOverThreshold("one"))
	duckdb.WaitIdle(c, 30*time.Second)
	mustInsert(t, c, wide("two", 50, time.Hour))
	if err := duckdb.ReopenForTest(ctx, c); err != nil {
		t.Fatal(err)
	}
	if n := rowCount(t, c); n != 650 {
		t.Errorf("after a reopen rows = %d, want 650", n)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c2, err := duckdb.Open(ctx, path, "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if n := rowCount(t, c2); n != 650 {
		t.Errorf("after close and open rows = %d, want 650", n)
	}
}

// A database file from before #204, one file attached on its own,
// opens with an empty B and every row.
func TestTwoFiles_OpensSingleFileDatabase(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "old.duckdb")
	raw, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"ATTACH '" + path + "' AS old",
		strings.Replace(duckdb.SchemaSQL, "EXISTS events", "EXISTS old.events", 1),
		`INSERT INTO old.events ("timestamp", service, level, message, host, source, attributes, rest) SELECT TIMESTAMP '2026-05-12 14:00:00' + to_milliseconds(i), NULL, NULL, NULL, NULL, 'default', '{}', 'x' FROM range(250) t(i)`,
		"DETACH old",
	} {
		if _, err := raw.Conn().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	_ = raw.Close()
	c, err := duckdb.Open(ctx, path, "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if n := rowCount(t, c); n != 250 {
		t.Errorf("rows = %d, want 250", n)
	}
	if _, err := os.Stat(path + ".b"); err != nil {
		t.Errorf("no empty B: %v", err)
	}
}

// An in-memory connection keeps one plain events table and no
// checkpointer.
func TestInMemoryConnectionUnchanged(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Conn().ExecContext(ctx, `INSERT INTO events ("timestamp", service, level, message, host, source, attributes, rest) VALUES (TIMESTAMP '2026-05-12 14:00:00', NULL, NULL, NULL, NULL, 'default', '{}', 'x')`); err != nil {
		t.Fatalf("INSERT INTO events: %v", err)
	}
	mustInsert(t, c, wide("one", 5, 0))
	if n := rowCount(t, c); n != 6 {
		t.Errorf("rows = %d, want 6", n)
	}
	var tables int64
	if err := c.Conn().QueryRowContext(ctx, "SELECT count(*) FROM duckdb_databases() WHERE database_name IN ('a', 'b')").Scan(&tables); err != nil {
		t.Fatal(err)
	}
	if tables != 0 {
		t.Errorf("%d of a and b attached to an in-memory connection", tables)
	}
	if err := c.ReleaseMemory(ctx, "64MB"); err != nil {
		t.Errorf("release: %v", err)
	}
}

// The late seal's attributes keep an event's intended segment and
// always mark it late (#204).
func TestLateAttributesSQL(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, tc := range []struct{ in, want string }{
		{`'{}'`, `{"logpond_intended_segment":"202605121400","logpond_late":true}`},
		{`NULL`, `{"logpond_intended_segment":"202605121400","logpond_late":true}`},
		{`'{"a":1}'`, `{"logpond_intended_segment":"202605121400","a":1,"logpond_late":true}`},
		{`'{"logpond_late":true,"logpond_intended_segment":"202605121300"}'`, `{"logpond_intended_segment":"202605121300","logpond_late":true}`},
	} {
		var got string
		q := "SELECT " + strings.Replace(duckdb.LateAttributesSQL("202605121400"), "attributes", tc.in+"::VARCHAR", 1)
		if err := c.Conn().QueryRowContext(ctx, q).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("%s -> %s, want %s", tc.in, got, tc.want)
		}
	}
}

// FoldWAL replays a file's WAL into it and leaves no WAL.
func TestFoldWAL(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "x.duckdb.b")
	raw, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"SET checkpoint_threshold='1TB'",
		"PRAGMA disable_checkpoint_on_shutdown",
		"ATTACH '" + path + "' AS x",
		strings.Replace(duckdb.SchemaSQL, "EXISTS events", "EXISTS x.events", 1),
		`INSERT INTO x.events ("timestamp", service, level, message, host, source, attributes, rest) SELECT TIMESTAMP '2026-05-12 14:00:00', NULL, NULL, NULL, NULL, 'default', '{}', 'x' FROM range(100)`,
	} {
		if _, err := raw.Conn().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	_ = raw.Close()
	if _, err := os.Stat(path + ".wal"); err != nil {
		t.Skipf("DuckDB left no WAL to fold: %v", err)
	}
	if err := duckdb.FoldWAL(ctx, path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + ".wal"); !os.IsNotExist(err) {
		t.Errorf("a WAL is left after folding: %v", err)
	}
	r, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var n int64
	if _, err := r.Conn().ExecContext(ctx, "ATTACH '"+path+"' AS x (READ_ONLY)"); err != nil {
		t.Fatal(err)
	}
	if err := r.Conn().QueryRowContext(ctx, "SELECT count(*) FROM x.events").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 100 {
		t.Errorf("rows = %d, want 100", n)
	}
}

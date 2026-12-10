package duckdb_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A reopen never opens the files in a new instance while a read still
// holds a connection to the old one, however long that takes: two
// instances on the same files crash the process when the old one goes
// (#204, PR review round 2). Past the warning delay it reports the read
// once, and writes wait for the reopen rather than run on either
// instance.
func TestTwoFiles_ReopenWaitsForAHeldRead(t *testing.T) {
	defer duckdb.SetHeldReadWarnAfter(100 * time.Millisecond)()
	ctx := context.Background()
	var attaches atomic.Int32
	c, _, rec := openTwoFile(t, nil, func() { attaches.Add(1) })
	mustInsert(t, c, wide("one", 10, 0))

	held, err := c.Query(ctx, "SELECT count(*) FROM events")
	if err != nil {
		t.Fatal(err)
	}
	// Closed on failure too, or the cleanup's Close would wait for it.
	t.Cleanup(func() { _ = held.Close() })
	var failed atomic.Bool
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("database has been invalidated because of a previous fatal error")
		}
		return nil
	}, nil)
	mustInsert(t, c, batchOverThreshold("two"))

	// Well past the warning delay, which was the old bound's role.
	time.Sleep(600 * time.Millisecond)
	if n := attaches.Load(); n != 1 {
		t.Fatalf("%d attaches while a read held the old instance, want 1 (the open)", n)
	}
	reports := rec.heldReports()
	if len(reports) != 1 {
		t.Fatalf("held reads reported %d times, want 1", len(reports))
	}
	if len(reports[0]) != 1 || !strings.Contains(reports[0][0], "SELECT count(*) FROM events") {
		t.Errorf("held reads = %q, want the open count", reports[0])
	}
	wctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	err = c.InsertBatch(wctx, wide("three", 10, 0))
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a write during the wait = %v, want it to wait for the reopen", err)
	}

	_ = held.Close()
	if !duckdb.WaitIdle(c, 10*time.Second) {
		t.Fatal("the reopen did not finish once the read closed")
	}
	if n := attaches.Load(); n != 2 {
		t.Errorf("attaches = %d, want 2", n)
	}
	if n := rowCount(t, c); n != 610 {
		t.Errorf("rows = %d, want 610", n)
	}
	if len(rec.heldReports()) != 1 {
		t.Error("held reads reported again after the wait")
	}
}

// A read that starts while a reopen waits for a held read waits for the
// reopen and reads every row, rather than failing on the closed handle
// (PR review round 3, finding 1).
func TestQuery_ReadDuringAReopenWaitsForIt(t *testing.T) {
	defer duckdb.SetHeldReadWarnAfter(50 * time.Millisecond)()
	ctx := context.Background()
	c, _, rec := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 10, 0))
	held, err := c.Query(ctx, "SELECT count(*) FROM events")
	if err != nil {
		t.Fatal(err)
	}
	// Closed on failure too, or the cleanup's Close would wait for it.
	t.Cleanup(func() { _ = held.Close() })
	var failed atomic.Bool
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("database has been invalidated because of a previous fatal error")
		}
		return nil
	}, nil)
	mustInsert(t, c, batchOverThreshold("two"))
	// The reopen is waiting once it reports the held read.
	deadline := time.Now().Add(10 * time.Second)
	for len(rec.heldReports()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the reopen never waited for the held read")
		}
		time.Sleep(5 * time.Millisecond)
	}

	type result struct {
		n   int64
		err error
	}
	ch := make(chan result, 1)
	go func() {
		var n int64
		rows, err := c.Query(ctx, "SELECT count(*) FROM events")
		if err == nil {
			if rows.Next() {
				err = rows.Scan(&n)
			}
			_ = rows.Close()
		}
		ch <- result{n, err}
	}()
	select {
	case r := <-ch:
		t.Fatalf("a read during the reopen returned %d, %v; want it to wait", r.n, r.err)
	case <-time.After(200 * time.Millisecond):
	}
	_ = held.Close()
	select {
	case r := <-ch:
		if r.err != nil || r.n != 610 {
			t.Errorf("read during the reopen = %d, %v; want 610", r.n, r.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the read did not return after the reopen")
	}
}

// Close waits, with no bound, for a read still holding the instance,
// so the files can be removed once it returns.
func TestTwoFiles_CloseWaitsForAHeldRead(t *testing.T) {
	defer duckdb.SetHeldReadWarnAfter(50 * time.Millisecond)()
	ctx := context.Background()
	c, _, rec := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 10, 0))
	held, err := c.Query(ctx, "SELECT count(*) FROM events")
	if err != nil {
		t.Fatal(err)
	}
	// Closed on failure too, or the cleanup's Close would wait for it.
	t.Cleanup(func() { _ = held.Close() })
	ch, ok := returnsWithin(c.Close, 300*time.Millisecond)
	if ok {
		t.Fatal("Close returned while a read held the instance")
	}
	_ = held.Close()
	if err := waitErr(t, ch, "close"); err != nil {
		t.Fatal(err)
	}
	if len(rec.heldReports()) != 1 {
		t.Errorf("held reads reported %d times, want 1", len(rec.heldReports()))
	}
}

// A read beside a checkpoint that fails without invalidating the
// database is read again too: only fatal failures were seen to return
// short reads, but one more read settles the question (PR review round
// 2, nit 3).
func TestQuery_RetriesAReadBesideAnyFailedCheckpoint(t *testing.T) {
	ctx := context.Background()
	g := newGate()
	var attaches atomic.Int32
	c, _, _ := openTwoFile(t, g, func() { attaches.Add(1) })
	var failed atomic.Bool
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("checkpoint failed: no space left on device")
		}
		return nil
	}, g.after)
	mustInsert(t, c, batchOverThreshold("one"))
	g.waitEntered(t)
	before := duckdb.ReadRetries(c)
	ch := make(chan int64, 1)
	go func() {
		var n int64
		rows, err := c.Query(ctx, "SELECT count(*) FROM events")
		if err == nil {
			if rows.Next() {
				_ = rows.Scan(&n)
			}
			_ = rows.Close()
		}
		ch <- n
	}()
	time.Sleep(100 * time.Millisecond)
	g.open()
	select {
	case n := <-ch:
		if n != 600 {
			t.Errorf("read %d rows, want 600", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the read did not return")
	}
	if duckdb.ReadRetries(c) == before {
		t.Error("the read beside the failed checkpoint was not read again")
	}
	if n := attaches.Load(); n != 1 {
		t.Errorf("attaches = %d, want 1: the failure did not invalidate the database", n)
	}
}

// Reads held open across checkpoints that fail fatally, well past the
// warning delay, never see the files opened in a second instance and do
// not crash the process; every stored row is read back after. 128KB
// events under a 48MB limit make checkpoints fail the way #165 found; a
// run where none fails proves nothing and is skipped.
func TestQuery_HeldReadsAcrossFatalCheckpoints(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 80MB")
	}
	defer duckdb.SetHeldReadWarnAfter(100 * time.Millisecond)()
	ctx := context.Background()
	fatal := &ckptRecorder{}
	var heldOpen, attachedWhileHeld atomic.Int32
	c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), duckdb.OpenOptions{
		MemoryLimit: "48MB",
		Observer:    fatal,
		OnAttach: func() {
			if heldOpen.Load() > 0 {
				attachedWhileHeld.Add(1)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rows, err := c.Query(ctx, "SELECT count(*) FROM events")
				if err != nil {
					continue
				}
				heldOpen.Add(1)
				time.Sleep(300 * time.Millisecond)
				// Counted as closed first, so an attach right after the
				// close is never mistaken for one beside it.
				heldOpen.Add(-1)
				_ = rows.Close()
			}
		}()
	}
	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	var stored int64
	for b := 0; b < 20; b++ {
		if err := c.InsertBatch(ctx, largeBatch(start, b*20, 20, 128<<10)); err == nil {
			stored += 20
		}
	}
	close(stop)
	wg.Wait()
	s := fatal.snapshot()
	if s.failed == 0 {
		t.Skip("no checkpoint failed on this host; nothing to check")
	}
	t.Logf("%d checkpoints failed; %d reopens waited past the warning delay", s.failed, len(fatal.heldReports()))
	if n := attachedWhileHeld.Load(); n > 0 {
		t.Fatalf("the files were attached %d times while a read held the old instance", n)
	}
	if !duckdb.WaitIdle(c, 30*time.Second) {
		t.Fatal("the connection did not settle")
	}
	rows, err := c.Query(ctx, "SELECT count(*) FROM events")
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	if rows.Next() {
		_ = rows.Scan(&n)
	}
	_ = rows.Close()
	if n != stored {
		t.Errorf("read %d rows, %d were stored", n, stored)
	}
}

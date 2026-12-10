package duckdb_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Freeze, called while a checkpoint that will invalidate the database
// runs, returns only once the reopen it starts has attached the files
// again, so the seal never starts on the instance being closed (#204,
// PR review finding 1).
func TestTwoFiles_FreezeWaitsForTheReopenAFatalCheckpointStarts(t *testing.T) {
	ctx := context.Background()
	g := newGate()
	var attaches atomic.Int32
	c, _, _ := openTwoFile(t, g, func() { attaches.Add(1) })
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		return errors.New("database has been invalidated because of a previous fatal error")
	}, g.after)
	mustInsert(t, c, batchOverThreshold("one"))
	g.waitEntered(t)
	ch, ok := returnsWithin(func() error { return c.Freeze(ctx) }, 200*time.Millisecond)
	if ok {
		t.Fatal("Freeze returned while the checkpoint ran")
	}
	g.open()
	if err := waitErr(t, ch, "freeze"); err != nil {
		t.Fatal(err)
	}
	if n := attaches.Load(); n != 2 {
		t.Errorf("Freeze returned after %d attaches, want 2 (the reopen done)", n)
	}
	if n := rowCount(t, c); n != 600 {
		t.Errorf("rows = %d, want 600", n)
	}
}

// A memory release stops after its first checkpoint when Freeze came in
// during it, so the seal does not wait for a second one (PR review
// nit 3).
func TestTwoFiles_ReleaseStopsAfterFreeze(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 10, 0))
	var calls atomic.Int32
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if calls.Add(1) == 1 {
			go func() { _ = c.Freeze(ctx) }()
			for !c.Frozen() {
				time.Sleep(time.Millisecond)
			}
		}
		return nil
	}, nil)
	if err := c.ReleaseMemory(ctx, "64MB"); !errors.Is(err, duckdb.ErrFrozen) {
		t.Errorf("ReleaseMemory = %v, want ErrFrozen", err)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("%d checkpoints ran, want 1", n)
	}
}

// A read that runs while a checkpoint later found to invalidate the
// database is running is discarded and read again after the reopen
// (#204).
func TestQuery_RetriesAReadBesideAnInvalidatingCheckpoint(t *testing.T) {
	ctx := context.Background()
	g := newGate()
	c, _, _ := openTwoFile(t, g, nil)
	var failed atomic.Bool
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("database has been invalidated because of a previous fatal error")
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
	select {
	case <-ch:
		t.Fatal("the read returned while the checkpoint it ran beside was still running")
	case <-time.After(200 * time.Millisecond):
	}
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
		t.Error("the read beside the invalidating checkpoint was not read again")
	}
}

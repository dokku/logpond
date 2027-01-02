package duckdb

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// readResult is a count Query returned, or its error.
type readResult struct {
	n   int64
	err error
}

// openWithRows opens a file-backed connection holding 10 rows.
func openWithRows(t *testing.T, onAttach func()) *Connection {
	t.Helper()
	ctx := context.Background()
	c, err := OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), OpenOptions{
		MemoryLimit:     "128MB",
		CheckpointBytes: 1 << 30, // no real checkpoint runs
		OnAttach:        onAttach,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	evs := make([]ingest.Event, 10)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: time.Date(2026, 5, 12, 14, 30, i, 0, time.UTC), Source: "default", Attributes: map[string]any{}, Rest: "x"}
	}
	if err := c.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("insert: %v", err)
	}
	return c
}

// countAsyncFn is how readAcrossFailedCheckpoints reads: countAsync, or
// a count through CountUnordered (#241).
var countAsyncFn = countAsync

// readStartedFn reports whether the read's attempt beside the k-th
// failing checkpoint has started. A Query attempt holds its connection
// from just after rt.start until the checkpoint beside it ends: one
// more in use than baseline.
var readStartedFn = func(c *Connection, baseline, k int) bool {
	return c.DB().Stats().InUse > baseline
}

// countAsync runs a count through Query on its own goroutine.
func countAsync(c *Connection) chan readResult {
	res := make(chan readResult, 1)
	go func() {
		var n int64
		rows, err := c.Query(context.Background(), "SELECT count(*) FROM events")
		if err == nil {
			if rows.Next() {
				err = rows.Scan(&n)
			}
			_ = rows.Close()
		}
		res <- readResult{n, err}
	}()
	return res
}

// readAcrossFailedCheckpoints runs one read beside up to cycles
// background checkpoints in a row that each fail and reopen the
// database, and returns what the read returned and how many failed.
//
// The checkpoints are driven on the read tracker and the reopen
// machinery directly, as runOp drives them, so every attempt is beside
// exactly one failed operation: the next one starts as the reopen
// attaches, as attachLocked signals the next due checkpoint before the
// read can start again. Each is failed only once the attempt beside it
// has started (the pool's InUse).
func readAcrossFailedCheckpoints(t *testing.T, cycles int) (readResult, int) {
	t.Helper()
	ctx := context.Background()
	var (
		mu      sync.Mutex
		armed   bool
		started int
		op      = uint64(1000)
		done    = make(chan struct{})
	)
	var c *Connection
	c = openWithRows(t, func() {
		mu.Lock()
		defer mu.Unlock()
		if !armed || started >= cycles-1 {
			return
		}
		started++
		op, done = op+1, make(chan struct{})
		c.rt.opStarted(op, done)
	})
	// The writer's and the checkpointer's connections are always in use;
	// a read attempt is one more from just after it called rt.start.
	baseline := c.DB().Stats().InUse

	mu.Lock()
	armed = true
	c.rt.opStarted(op, done)
	mu.Unlock()
	// Runs before Close: a read left waiting on a fake checkpoint would
	// hold its rows, and Close would wait for them.
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		c.rt.opEnded(op, false)
		select {
		case <-done:
		default:
			close(done)
		}
	})

	res := countAsyncFn(c)
	for k := 0; k < cycles; k++ {
		deadline := time.Now().Add(10 * time.Second)
		for !readStartedFn(c, baseline, k) {
			select {
			case r := <-res:
				return r, k
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("cycle %d: the read never started", k)
			}
			time.Sleep(time.Millisecond)
		}
		// op fails and invalidates the database: the reopen starts in the
		// same critical section, as endOpLocked starts it.
		c.mu.Lock()
		stopDone := c.beginStopLocked()
		c.mu.Unlock()
		mu.Lock()
		cur, ch := op, done
		mu.Unlock()
		c.rt.opEnded(cur, true)
		close(ch)
		if _, err := c.finishReopen(ctx, stopDone); err != nil {
			t.Fatalf("cycle %d: reopen: %v", k, err)
		}
	}
	select {
	case r := <-res:
		return r, cycles
	case <-time.After(10 * time.Second):
		t.Fatal("the read did not return once the checkpoints stopped failing")
		return readResult{}, cycles
	}
}

// TestQuery_ReopenWaitsDoNotCountAgainstAttempts reproduces the flaky
// TestManager_FlushLosesNoStoredEvent/64MB (#233) without its timing:
// each read attempt runs beside a background checkpoint that fails and
// reopens the database, maxReadAttempts+2 times in a row, then the
// checkpoints stop failing. The read must wait out each reopen and come
// back with every row, not give up with errTornRead.
func TestQuery_ReopenWaitsDoNotCountAgainstAttempts(t *testing.T) {
	const cycles = maxReadAttempts + 2
	r, k := readAcrossFailedCheckpoints(t, cycles)
	if r.err != nil || r.n != 10 || k != cycles {
		t.Fatalf("after %d failed checkpoints the read returned %d, %v; want 10 rows after %d", k, r.n, r.err, cycles)
	}
}

// Reads that keep landing beside failed checkpoints give up after
// maxReopenRetries reopens, with errTornRead, rather than wait forever.
func TestQuery_ReopenRetriesAreBounded(t *testing.T) {
	r, k := readAcrossFailedCheckpoints(t, maxReopenRetries+5)
	if !errors.Is(r.err, errTornRead) {
		t.Fatalf("read beside checkpoints that keep failing = %d, %v; want errTornRead", r.n, r.err)
	}
	if k != maxReopenRetries+1 {
		t.Errorf("the read gave up after %d reopens, want %d", k, maxReopenRetries+1)
	}
}

// readInsideReopens runs one read whose every attempt lands inside a
// reopen, up to cycles reopens in a row: each reopen attaches and, unless
// it is the last, the next one has already closed the new instance when
// the read wakes, so the next attempt starts on the next generation and
// again finds the handle closed. It returns what the read returned and
// how many reopens it waited for.
func readInsideReopens(t *testing.T, cycles int) (readResult, int) {
	t.Helper()
	ctx := context.Background()
	c := openWithRows(t, nil)
	waiting := make(chan struct{}, 1)
	hook := func() { waiting <- struct{}{} }
	c.testWaitReopen.Store(&hook)

	// The first reopen: stopping set, the old instance closed and
	// drained, nothing attached yet.
	c.mu.Lock()
	stopDone := c.beginStopLocked()
	old, gen := c.detachLocked()
	c.mu.Unlock()
	c.drain(old, gen, true)
	// Runs before Close, which would wait for an unfinished reopen.
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.ck.stopping {
			_ = c.attachLocked(ctx)
			c.ck.stopping = false
			close(stopDone)
		}
	})

	res := countAsync(c)
	for k := 0; k < cycles; k++ {
		select {
		case <-waiting:
		case r := <-res:
			return r, k
		case <-time.After(10 * time.Second):
			t.Fatalf("cycle %d: the read never waited for the reopen", k)
		}
		c.mu.Lock()
		if err := c.attachLocked(ctx); err != nil {
			c.mu.Unlock()
			t.Fatalf("attach: %v", err)
		}
		if k == cycles-1 {
			c.ck.stopping = false
			close(stopDone)
			c.mu.Unlock()
			break
		}
		prev := stopDone
		stopDone = c.beginStopLocked()
		old, gen = c.detachLocked()
		close(prev)
		c.mu.Unlock()
		c.drain(old, gen, true)
	}
	select {
	case r := <-res:
		return r, cycles
	case <-time.After(10 * time.Second):
		t.Fatal("the read did not return after the last reopen")
		return readResult{}, cycles
	}
}

// A read that starts while a reopen is in progress, after the old
// instance was closed and before the files are attached again, fails on
// the closed handle and waits for the reopen. That wait is a reopen
// retry, not one of its maxReadAttempts, even when the generation it
// read was already the reopen's (review r1, finding 1). Here every
// attempt lands inside a reopen, maxReadAttempts+2 times in a row.
func TestQuery_ReadStartedMidReopenIsNotCounted(t *testing.T) {
	const cycles = maxReadAttempts + 2
	r, k := readInsideReopens(t, cycles)
	if r.err != nil || r.n != 10 || k != cycles {
		t.Fatalf("a read that started inside %d reopens returned after %d: %d, %v; want 10 rows", cycles, k, r.n, r.err)
	}
}

// A read whose every attempt lands inside a reopen gives up at
// maxReopenRetries, before waiting for another one, with errTornRead,
// not the closed handle's error (PR review, finding 2).
func TestQuery_ReadInsideReopensIsBounded(t *testing.T) {
	r, k := readInsideReopens(t, maxReopenRetries+5)
	if !errors.Is(r.err, errTornRead) {
		t.Fatalf("a read inside reopens that never end = %d, %v; want errTornRead", r.n, r.err)
	}
	if k != maxReopenRetries {
		t.Errorf("the read waited for %d reopens, want %d", k, maxReopenRetries)
	}
}

// A read waits at most maxReopenWait, in all, for reopens in progress;
// then it fails with ErrReopening (#233).
func TestQuery_ReopenWaitIsBounded(t *testing.T) {
	old := maxReopenWait
	maxReopenWait = 150 * time.Millisecond
	t.Cleanup(func() { maxReopenWait = old })
	c := openWithRows(t, nil)
	c.mu.Lock()
	stopDone := c.beginStopLocked()
	db, gen := c.detachLocked()
	c.mu.Unlock()
	c.drain(db, gen, true)
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		_ = c.attachLocked(context.Background())
		c.ck.stopping = false
		close(stopDone)
	})
	start := time.Now()
	r := <-countAsync(c)
	if !errors.Is(r.err, ErrReopening) {
		t.Fatalf("a read during a reopen that does not end = %d, %v; want ErrReopening", r.n, r.err)
	}
	if d := time.Since(start); d < maxReopenWait || d > 5*time.Second {
		t.Errorf("the read waited %s, want about %s", d, maxReopenWait)
	}
}

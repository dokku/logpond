package duckdb

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/limits"
)

const threadsAt128MB = 4

// threadConn opens a segment that runs on threadsAt128MB threads and
// reports the thread count each checkpoint runs on. A file is due from
// its first write.
func threadConn(t *testing.T, wait time.Duration) (*Connection, chan string) {
	t.Helper()
	if n := limits.ReaderThreads(128e6, 1024, threadsAt128MB); n != threadsAt128MB {
		t.Fatalf("128MB has room for %d threads", n)
	}
	oldWait, oldRetry := commitReadWait, skippedRetry
	commitReadWait, skippedRetry = wait, 20*time.Millisecond
	seen := make(chan string, 1000)
	var c *Connection
	c, err := OpenWith(context.Background(), filepath.Join(t.TempDir(), "s.duckdb"), OpenOptions{
		MemoryLimit: "128MB", EventSize: 1024, MaxThreads: threadsAt128MB, CheckpointBytes: 200 << 10,
		BeforeCheckpoint: func(string) { seen <- threadsNow(t, c) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); commitReadWait, skippedRetry = oldWait, oldRetry })
	return c, seen
}

func threadsNow(t *testing.T, c *Connection) string {
	var n string
	if err := c.DB().QueryRowContext(context.Background(), "SELECT current_setting('threads')::VARCHAR").Scan(&n); err != nil {
		t.Errorf("reading the thread count: %v", err)
	}
	return n
}

func wantThreads(t *testing.T, seen chan string, want string) {
	t.Helper()
	select {
	case n := <-seen:
		if n != want {
			t.Errorf("a checkpoint ran on %s threads, want %s", n, want)
		}
	case <-time.After(longWait):
		t.Fatal("no checkpoint ran")
	}
}

func fill(t *testing.T, c *Connection, batches int) {
	t.Helper()
	for range batches {
		if err := c.InsertBatch(context.Background(), gateEvents(5<<10)); err != nil {
			t.Fatal(err)
		}
	}
}

// Every checkpoint runs on one thread, and the threads come back however
// it ends (#449, duckdb/duckdb#28847).
func TestCheckpoint_OneThread(t *testing.T) {
	ctx := context.Background()
	c, seen := threadConn(t, time.Hour)
	restored := func(when string) {
		t.Helper()
		eventually(t, "the checkpoint ends "+when, func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.ck.done == nil && !c.ck.stopping
		})
		if n := threadsNow(t, c); n != "4" {
			t.Errorf("%s: %s threads", when, n)
		}
	}
	fill(t, c, 5)
	wantThreads(t, seen, "1")
	restored("after a background checkpoint")

	fill(t, c, 1)
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	wantThreads(t, seen, "1")
	restored("after one asked for")

	for name, fail := range map[string]error{
		"after one that failed":               errors.New("out of memory"),
		"after one that ended the instance":   errors.New("FATAL Error: database has been invalidated because of a previous fatal error"),
		"after one that ended the instance 2": errors.New("FATAL Error: database has been invalidated because of a previous fatal error"),
	} {
		c.testCheckpoint.Store(&checkpointTestHooks{fail: func(string) error { return fail }})
		fill(t, c, 1)
		if err := c.CheckpointAll(ctx); err == nil {
			t.Error("the checkpoint did not fail")
		}
		c.testCheckpoint.Store(nil)
		restored(name)
	}

	// A limit set while a checkpoint runs keeps one thread until it ends.
	c.testCheckpoint.Store(&checkpointTestHooks{after: func(string) {
		if err := c.SetMemoryLimit(ctx, "120MB"); err != nil {
			t.Error(err)
		}
		if n := threadsNow(t, c); n != "1" {
			t.Errorf("a new limit during a checkpoint set %s threads", n)
		}
	}})
	fill(t, c, 1)
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	c.testCheckpoint.Store(nil)
	if want, n := "3", threadsNow(t, c); n != want && n != "4" {
		t.Errorf("%s threads after a limit set during a checkpoint", n)
	}

	fill(t, c, 1)
	if err := c.ReleaseMemory(ctx, "120MB"); err != nil {
		t.Fatal(err)
	}
	wantThreads(t, seen, "1")
	wantThreads(t, seen, "1")
	if n := threadsNow(t, c); n == "1" {
		t.Error("one thread after a release")
	}

	fill(t, c, 1)
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.CheckpointFrozen(ctx); err != nil {
		t.Fatal(err)
	}
	if n := threadsNow(t, c); n == "1" {
		t.Error("one thread after the checkpoint before a seal")
	}
	c.Thaw()
	fill(t, c, 1)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if n := c.walBytes(0) + c.walBytes(1); n != 0 {
		t.Errorf("Close left %d WAL bytes", n)
	}
}

// Beside a slow search a checkpoint is skipped and tried again by itself,
// until its file's WAL is at twice the threshold: then it runs on every
// thread, and at no time does anything wait for the search.
func TestCheckpoint_SkippedBesideASlowRead(t *testing.T) {
	c, seen := threadConn(t, 20*time.Millisecond)
	slowRead := func() (end func()) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := c.CountUnordered(ctx, longCount)
			done <- err
		}()
		eventually(t, "the read runs", func() bool { n, _, _ := c.commits.counts(); return n == 1 })
		return func() { cancel(); <-done }
	}
	skipOne := func() {
		t.Helper()
		for range 100 {
			fill(t, c, 1)
			c.mu.Lock()
			skipped := c.ck.skipped[0] || c.ck.skipped[1]
			c.mu.Unlock()
			if skipped {
				break
			}
		}
		if len(seen) != 0 {
			t.Fatal("a checkpoint ran beside the slow search")
		}
	}

	fill(t, c, 1) // or the search has nothing to read
	end := slowRead()
	skipOne()
	// The search ends: what was skipped runs without another write.
	end()
	wantThreads(t, seen, "1")

	end = slowRead()
	defer end()
	skipOne()
	for range 200 {
		fill(t, c, 1)
		if len(seen) > 0 {
			break
		}
	}
	wantThreads(t, seen, "4")
}

// A reopen, or a freeze that ends again, while a release waits for its
// turn drops no more than what was signalled: the release still counts
// as running, so reads beside it return once it ends, and a freeze waits
// for it.
func TestReleaseMemory_ReopenDuringTurn(t *testing.T) {
	ctx := context.Background()
	for name, during := range map[string]func(c *Connection) error{
		"reopen": func(c *Connection) error { return c.Reopen(ctx) },
		"freeze": func(c *Connection) error {
			err := c.Freeze(ctx)
			c.Thaw()
			return err
		},
		"a write that signals a checkpoint": func(c *Connection) error {
			for range 6 {
				if err := c.InsertBatch(ctx, gateEvents(5<<10)); err != nil {
					return err
				}
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := threadConn(t, longWait)
			fill(t, c, 1)
			in, goOn := make(chan string, 2), make(chan struct{})
			var once atomic.Bool
			c.testCheckpoint.Store(&checkpointTestHooks{
				turn: func() {
					if once.CompareAndSwap(false, true) {
						c.commits.open() // a write waits for the turn otherwise
						if err := during(c); err != nil {
							t.Error(err)
						}
					}
				},
				after: func(file string) { in <- file; <-goOn },
			})
			released := make(chan error, 1)
			go func() { released <- c.ReleaseMemory(ctx, "120MB") }()
			file := <-in
			c.mu.Lock()
			if !c.ck.running || c.ck.done == nil || catalogs[c.ck.op] != file || c.ck.cur == c.ck.op {
				t.Errorf("running %v, signalled %v, operation on %d, writes on %d, checkpoint of %s", c.ck.running, c.ck.done != nil, c.ck.op, c.ck.cur, file)
			}
			c.mu.Unlock()

			rctx, cancel := context.WithTimeout(ctx, longWait)
			defer cancel()
			var ran atomic.Bool
			countReadHook = func() { ran.Store(true) }
			defer func() { countReadHook = nil }()
			read, frozen := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := c.CountUnordered(rctx, "SELECT count(*) FROM events")
				read <- err
			}()
			eventually(t, "the read is done but for the release", func() bool {
				n, _, _ := c.commits.counts()
				return n == 0 && ran.Load()
			})
			go func() { frozen <- c.Freeze(ctx) }()
			select {
			case err := <-frozen:
				t.Errorf("Freeze returned beside the release's checkpoint: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			close(goOn)
			if err := <-read; err != nil && !errors.Is(err, ErrFrozenRead) {
				t.Errorf("the read beside the release: %v", err)
			}
			if err := <-frozen; err != nil {
				t.Error(err)
			}
			if err := <-released; !errors.Is(err, ErrFrozen) {
				t.Errorf("the release: %v", err)
			}
			c.Thaw()
		})
	}
}

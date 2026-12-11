package duckdb_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A checkpoint that runs out of memory and invalidates the database
// reopens it. While that reopen is in progress the connection is not
// broken: nothing failed to reopen, and the segment manager reports a
// broken connection as unavailable on a full disk (#233). A held read
// keeps the reopen in progress for as long as the test needs.
func TestConnection_ReopenInProgressIsNotBroken(t *testing.T) {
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
	var failed bool
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if !failed {
			failed = true
			return errors.New("FATAL Error: Failed: database has been invalidated because of a previous fatal error: Out of Memory Error: failed to pin block of size 256.0 KiB (60.0 MiB/64.0 MiB used)")
		}
		return nil
	}, nil)
	mustInsert(t, c, batchOverThreshold("two"))
	deadline := time.Now().Add(10 * time.Second)
	for len(rec.heldReports()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the reopen never waited for the held read")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if c.Broken() {
		t.Error("Broken() is true while a reopen after an out-of-memory checkpoint is in progress, on a disk with space")
	}
	_ = held.Close()
	if !duckdb.WaitIdle(c, 10*time.Second) {
		t.Fatal("the reopen did not finish once the read closed")
	}
	if c.Broken() {
		t.Error("Broken() after the reopen succeeded")
	}
}

// A reopen after a background checkpoint that invalidated the database,
// whose attach then fails, leaves the connection broken with the
// attach's error, reports it to the observer, and is cleared by the next
// write's reopen (#233, review r1 finding 4).
func TestConnection_FailedBackgroundReopenIsReported(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"memory", errors.New("Out of Memory Error: failed to allocate data of size 16.0 MiB (60.0 MiB/64.0 MiB used)")},
		{"disk", fmt.Errorf("IO Error: Could not write file: %w", syscall.ENOSPC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var failAttach atomic.Bool
			rec := &ckptRecorder{}
			c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), duckdb.OpenOptions{
				MemoryLimit:     "128MB",
				CheckpointBytes: 1 << 20,
				Observer:        rec,
				BeforeAttach: func() error {
					if failAttach.Load() {
						return tc.cause
					}
					return nil
				},
			})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			t.Cleanup(func() { _ = c.Close() })
			mustInsert(t, c, wide("one", 10, 0))
			failAttach.Store(true)
			var failed atomic.Bool
			duckdb.SetCheckpointTestHooks(c, func(string) error {
				if failed.CompareAndSwap(false, true) {
					return errors.New("database has been invalidated because of a previous fatal error")
				}
				return nil
			}, nil)
			mustInsert(t, c, batchOverThreshold("two"))
			deadline := time.Now().Add(10 * time.Second)
			for len(rec.reopenFailures()) == 0 {
				if time.Now().After(deadline) {
					t.Fatal("the failed reopen was never reported")
				}
				time.Sleep(5 * time.Millisecond)
			}
			if got := rec.reopenFailures()[0]; !errors.Is(got, tc.cause) {
				t.Errorf("reported %v, want the attach's error", got)
			}
			broken, rerr := c.ReopenState()
			if !broken || !errors.Is(rerr, tc.cause) || !c.Broken() || c.Reopening() {
				t.Fatalf("after the failed reopen: ReopenState = %v, %v; Broken %v; Reopening %v", broken, rerr, c.Broken(), c.Reopening())
			}
			failAttach.Store(false)
			mustInsert(t, c, wide("three", 10, time.Second))
			if broken, rerr := c.ReopenState(); broken || rerr != nil {
				t.Errorf("after the next write reopened it: ReopenState = %v, %v", broken, rerr)
			}
			if n := rowCount(t, c); n != 620 {
				t.Errorf("rows = %d, want 620", n)
			}
		})
	}
}

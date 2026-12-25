package segments_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

type countResult struct {
	n   int64
	err error
}

// countViaCountActive counts segment id's rows through CountActive on
// its own goroutine.
func countViaCountActive(mgr *segments.Manager, id string) chan countResult {
	res := make(chan countResult, 1)
	go func() {
		n, _, err := mgr.CountActive(context.Background(), id, "SELECT count(*) FROM (SELECT 1 FROM events LIMIT 10001)")
		res <- countResult{n, err}
	}()
	return res
}

// countActiveAsync counts segment id's rows through QueryActive on its
// own goroutine.
func countActiveAsync(mgr *segments.Manager, id string) chan countResult {
	res := make(chan countResult, 1)
	go func() {
		var n int64
		rows, _, err := mgr.QueryActive(context.Background(), id, "SELECT count(*) FROM events")
		if err == nil {
			if rows.Next() {
				err = rows.Scan(&n)
			}
			_ = rows.Close()
		}
		res <- countResult{n, err}
	}()
	return res
}

// startHeldReopen holds a read on segment id and starts a reopen of its
// database, which waits for the read. It returns the read and the
// reopen's result channel once the reopen is in progress.
func startHeldReopen(t *testing.T, mgr *segments.Manager, id string) (*sql.Rows, chan error) {
	t.Helper()
	held, ok, err := mgr.QueryActive(context.Background(), id, "SELECT count(*) FROM events")
	if err != nil || !ok {
		t.Fatalf("held read: ok=%v err=%v", ok, err)
	}
	// Closed on failure too, or the manager's Close would wait for it.
	t.Cleanup(func() { _ = held.Close() })
	conn := segments.Conn(mgr, id)
	reopened := make(chan error, 1)
	go func() { reopened <- conn.Reopen(context.Background()) }()
	deadline := time.Now().Add(10 * time.Second)
	for !conn.Reopening() {
		if time.Now().After(deadline) {
			t.Fatal("the reopen never started")
		}
		time.Sleep(time.Millisecond)
	}
	return held, reopened
}

// assertWaiting fails if res has a result within 200ms.
func assertWaiting(t *testing.T, res chan countResult) {
	t.Helper()
	select {
	case r := <-res:
		if errors.Is(r.err, segments.ErrSegmentUnavailable) {
			t.Fatalf("a search during a reopen on a disk with space: %v", r.err)
		}
		t.Fatalf("a search during a reopen returned %d, %v; want it to wait for the reopen", r.n, r.err)
	case <-time.After(200 * time.Millisecond):
	}
}

func flushN(t *testing.T, mgr *segments.Manager, clock *fakeClock, n int) {
	t.Helper()
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: clock.Now(), Source: "default", Attributes: map[string]any{}, Rest: "x"}
	}
	if err := mgr.Flush(context.Background(), evs); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// TestQueryActive_ReopenInProgressIsNotUnavailable: an open segment
// whose database is being reopened, here held open by a read as a slow
// export holds it, is not "unavailable while the disk is full" on a
// disk with plenty of space (#233). A search that arrives meanwhile
// waits for the reopen and reads every row, and the export check
// (UnavailableIDs) does not list it.
func TestQueryActive_ReopenInProgressIsNotUnavailable(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, _ := newTestManager(t, clock)
	id := mgr.CurrentSegmentID()
	flushN(t, mgr, clock, 10)
	held, reopened := startHeldReopen(t, mgr, id)

	if ids := mgr.UnavailableIDs(); len(ids) != 0 {
		t.Errorf("UnavailableIDs() = %v during a reopen on a disk with space, want none", ids)
	}
	res := countActiveAsync(mgr, id)
	counted := countViaCountActive(mgr, id)
	assertWaiting(t, res)
	assertWaiting(t, counted)
	_ = held.Close()
	if err := <-reopened; err != nil {
		t.Fatalf("reopen: %v", err)
	}
	for _, ch := range []chan countResult{res, counted} {
		select {
		case r := <-ch:
			if r.err != nil || r.n != 10 {
				t.Fatalf("a search or count during a reopen = %d, %v; want 10", r.n, r.err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the search or count did not return after the reopen")
		}
	}
}

// A search waiting for a reopen whose attach then fails comes back as
// unavailable only when the attach failed on a full disk; for any other
// cause it is a plain error that wraps duckdb.ErrBroken and does not
// name the segment's file. The next write reopens the segment (#233,
// review r1 finding 9).
func TestQueryActive_WaitingReadAfterAFailedReopen(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		disk  bool
	}{
		{"memory", errors.New("Out of Memory Error: failed to allocate data of size 16.0 MiB (60.0 MiB/64.0 MiB used)"), false},
		{"disk", fmt.Errorf("IO Error: Could not write file: %w", syscall.ENOSPC), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{}
			clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
			mgr, _, dir := newTestManager(t, clock)
			var failAttach atomic.Bool
			segments.SetDiskHooks(mgr, segments.DiskHooks{BeforeAttach: func(string) error {
				if failAttach.Load() {
					return tc.cause
				}
				return nil
			}})
			id := mgr.CurrentSegmentID()
			flushN(t, mgr, clock, 10)
			failAttach.Store(true)
			held, reopened := startHeldReopen(t, mgr, id)
			res := countActiveAsync(mgr, id)
			counted := countViaCountActive(mgr, id)
			assertWaiting(t, res)
			assertWaiting(t, counted)
			_ = held.Close()
			if err := <-reopened; !errors.Is(err, tc.cause) {
				t.Fatalf("reopen = %v, want the attach's error", err)
			}
			var r, rc countResult
			select {
			case r = <-res:
			case <-time.After(10 * time.Second):
				t.Fatal("the search did not return after the failed reopen")
			}
			select {
			case rc = <-counted:
			case <-time.After(10 * time.Second):
				t.Fatal("the count did not return after the failed reopen")
			}
			if errors.Is(rc.err, segments.ErrSegmentUnavailable) != errors.Is(r.err, segments.ErrSegmentUnavailable) ||
				errors.Is(rc.err, duckdb.ErrBroken) != errors.Is(r.err, duckdb.ErrBroken) || (rc.err == nil) != (r.err == nil) {
				t.Errorf("CountActive after the failed reopen = %d, %v; QueryActive = %v", rc.n, rc.err, r.err)
			}
			unavailable := mgr.UnavailableIDs()
			if tc.disk {
				if !errors.Is(r.err, segments.ErrSegmentUnavailable) {
					t.Errorf("search after a reopen failed on a full disk = %d, %v; want ErrSegmentUnavailable", r.n, r.err)
				}
				if fmt.Sprint(unavailable) != "["+id+"]" {
					t.Errorf("UnavailableIDs() = %v, want [%s]", unavailable, id)
				}
			} else {
				if r.err == nil || errors.Is(r.err, segments.ErrSegmentUnavailable) || !errors.Is(r.err, duckdb.ErrBroken) {
					t.Errorf("search after a reopen failed for memory = %d, %v; want an error wrapping ErrBroken, not unavailable", r.n, r.err)
				}
				if len(unavailable) != 0 {
					t.Errorf("UnavailableIDs() = %v after a reopen failed for memory, want none", unavailable)
				}
			}
			if r.err != nil && strings.Contains(r.err.Error(), dir) {
				t.Errorf("the search error names the data directory: %v", r.err)
			}
			failAttach.Store(false)
			flushN(t, mgr, clock, 10)
			if r := <-countActiveAsync(mgr, id); r.err != nil || r.n != 20 {
				t.Errorf("after the next write reopened it: %d, %v; want 20", r.n, r.err)
			}
			if r := <-countViaCountActive(mgr, id); r.err != nil || r.n != 20 {
				t.Errorf("CountActive after the next write reopened it: %d, %v; want 20", r.n, r.err)
			}
		})
	}
}

// A failed seal whose reopen then fails for a reason other than disk
// leaves the segment in reopenPending, but not unavailable: a search of
// it fails with an error wrapping duckdb.ErrBroken (#233).
func TestSeal_FailedReopenForMemoryIsNotUnavailable(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{
		MarkSealed: func(id string, err error) error {
			_ = e.cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
			return errors.New("injected")
		},
		BeforeReopen: func(string) error {
			return errors.New("Out of Memory Error: failed to allocate data of size 16.0 MiB")
		},
	})
	e.flush13(t, "a", 5)
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	_, _ = e.mgr.SealOnce(context.Background())
	if st := segments.StateOf(e.mgr); fmt.Sprint(st.ReopenPending) != "["+w13+"]" {
		t.Fatalf("state %+v", st)
	}
	_, _, err := e.mgr.QueryActive(context.Background(), w13, "SELECT 1")
	if errors.Is(err, segments.ErrSegmentUnavailable) || !errors.Is(err, duckdb.ErrBroken) {
		t.Fatalf("query a segment whose seal reopen failed for memory: %v; want ErrBroken, not unavailable", err)
	}
	_, _, err = e.mgr.CountActive(context.Background(), w13, "SELECT 1")
	if errors.Is(err, segments.ErrSegmentUnavailable) || !errors.Is(err, duckdb.ErrBroken) {
		t.Fatalf("count a segment whose seal reopen failed for memory: %v; want ErrBroken, not unavailable", err)
	}
	if ids := e.mgr.UnavailableIDs(); len(ids) != 0 {
		t.Errorf("UnavailableIDs() = %v, want none", ids)
	}
}

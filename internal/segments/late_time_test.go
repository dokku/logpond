package segments_test

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// #210: an open segment's event-time bounds take in the late events
// written to it, and search selects it by them.

func at12(m int) time.Time { return time.Date(2026, 5, 12, 12, m, 0, 0, time.UTC) }

func lateEvent(ts time.Time, raw string) ingest.Event {
	return ingest.Event{Timestamp: ts, Source: "default", Level: "info", Attributes: map[string]any{}, Rest: raw}
}

// flushLate13 writes, at 13:30, an on-time event at 13:10 and late
// events at 12:10 and 12:20 (the 12:00 window was never opened) to the
// 13:00 segment.
func (e *diskEnv) flushLate13(t *testing.T) {
	t.Helper()
	if err := e.mgr.Flush(context.Background(), []ingest.Event{
		lateEvent(time.Date(2026, 5, 12, 13, 10, 0, 0, time.UTC), "on-time"),
		lateEvent(at12(10), "late-10"),
		lateEvent(at12(20), "late-20"),
	}); err != nil {
		t.Fatal(err)
	}
}

func checkBounds(t *testing.T, m *segments.Manager, id string, lo, hi time.Time) {
	t.Helper()
	gotLo, gotHi, ok := m.ActiveBounds(id)
	if !ok || !gotLo.Equal(lo) || !gotHi.Equal(hi) {
		t.Fatalf("bounds of %s: %v-%v ok=%v, want %v-%v", id, gotLo, gotHi, ok, lo, hi)
	}
}

func searchRaw(t *testing.T, ctx context.Context, exec *query.Executor, from, to time.Time, cursor string) (query.Response, []string) {
	t.Helper()
	resp, err := exec.Run(ctx, query.Request{From: from, To: to, Limit: 1, Cursor: cursor, MaxTimeRange: 24 * time.Hour})
	if err != nil {
		t.Fatalf("search %v-%v: %v", from, to, err)
	}
	out := []string{}
	for _, ev := range resp.Events {
		out = append(out, ev.Raw)
	}
	return resp, out
}

var (
	w13Start = time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	w13End   = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
)

func TestActiveBounds_LateWidens(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 2)
	checkBounds(t, e.mgr, w13, w13Start, w13End)
	e.flushLate13(t)
	checkBounds(t, e.mgr, w13, at12(10), w13End)
	future := time.Date(2026, 5, 12, 16, 5, 0, 0, time.UTC)
	if err := e.mgr.Flush(ctx, []ingest.Event{lateEvent(future, "future")}); err != nil {
		t.Fatal(err)
	}
	checkBounds(t, e.mgr, w13, at12(10), future)

	// The catalog row keeps its window: retention, archive and the
	// segment list read it.
	row, err := e.cat.GetSegment(ctx, w13)
	if err != nil || !row.TimeStart.Equal(w13Start) || !row.TimeEnd.Equal(w13End) {
		t.Fatalf("catalog row %v-%v, %v", row.TimeStart, row.TimeEnd, err)
	}
	if _, _, ok := e.mgr.ActiveBounds("202605121200"); ok {
		t.Fatal("bounds for a window that was never opened")
	}
}

// A group rerouted because its segment started sealing (#208) widens
// the current segment it is written to.
func TestActiveBounds_FrozenRerouteWidens(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 2)
	e.clock.Set(time.Date(2026, 5, 12, 14, 0, 30, 0, time.UTC))
	// Open 14:00 and keep 13:00 open (its seal grace has not passed).
	if err := e.mgr.Flush(ctx, []ingest.Event{lateEvent(time.Date(2026, 5, 12, 14, 0, 10, 0, time.UTC), "cur")}); err != nil {
		t.Fatal(err)
	}
	const w14 = "202605121400"
	sealed := make(chan struct{})
	release := make(chan struct{})
	segments.SetTestHooks(e.mgr, segments.TestHooks{
		AfterExport: func(id string) {
			close(sealed)
			<-release
		},
	})
	e.clock.Set(time.Date(2026, 5, 12, 14, 2, 0, 0, time.UTC))
	done := make(chan error, 1)
	go func() { _, err := e.mgr.SealOnce(ctx); done <- err }()
	<-sealed
	// 13:00 is sealing: an event for it goes to 14:00, late.
	if err := e.mgr.Flush(ctx, []ingest.Event{lateEvent(time.Date(2026, 5, 12, 13, 55, 0, 0, time.UTC), "rerouted")}); err != nil {
		t.Fatal(err)
	}
	checkBounds(t, e.mgr, w14, time.Date(2026, 5, 12, 13, 55, 0, 0, time.UTC), time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC))
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A reopen reads the event times already in the segment's files, so a
// late event written before a restart is found by its own time while
// its segment is still open.
func TestActiveBounds_RecomputedOnReopen(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flushLate13(t)
	e.restart(t)
	if _, err := segments.RecoverAll(ctx, e.mgr); err != nil {
		t.Fatal(err)
	}
	checkBounds(t, e.mgr, w13, at12(10), w13End)
	exec := query.NewExecutor(e.cat, e.mgr, nil)
	if _, got := searchRaw(t, ctx, exec, at12(15), at12(25), ""); fmt.Sprint(got) != "[late-20]" {
		t.Fatalf("own range after a restart: %v", got)
	}
}

// When the event times cannot be read, the open still succeeds and the
// segment is selected by every search until it seals.
func TestActiveBounds_TimeRangeFails(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flushLate13(t)
	e.restart(t)
	segments.SetTestHooks(e.mgr, segments.TestHooks{
		TimeRangeFails: func(string) error { return errors.New("injected") },
	})
	if _, err := segments.RecoverAll(ctx, e.mgr); err != nil {
		t.Fatal(err)
	}
	lo, hi, ok := e.mgr.ActiveBounds(w13)
	if !ok || !lo.IsZero() || hi.Year() != 9999 {
		t.Fatalf("bounds %v-%v ok=%v, want unbounded", lo, hi, ok)
	}
	exec := query.NewExecutor(e.cat, e.mgr, nil)
	if _, got := searchRaw(t, ctx, exec, at12(5), at12(15), ""); fmt.Sprint(got) != "[late-10]" {
		t.Fatalf("own range with unbounded bounds: %v", got)
	}
}

// Bounds are reported for a segment that is sealing, waiting for a
// reopen, or whose seal is unresolved, not only an open one.
func TestActiveBounds_AllHeldStates(t *testing.T) {
	ctx := context.Background()
	t.Run("sealing", func(t *testing.T) {
		e := newDiskEnv(t, 10*gib)
		e.flushLate13(t)
		sealed, release := make(chan struct{}), make(chan struct{})
		segments.SetTestHooks(e.mgr, segments.TestHooks{AfterExport: func(string) { close(sealed); <-release }})
		e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
		done := make(chan error, 1)
		go func() { _, err := e.mgr.SealOnce(ctx); done <- err }()
		<-sealed
		if st := segments.StateOf(e.mgr); fmt.Sprint(st.Sealing) != "["+w13+"]" {
			t.Fatalf("state %+v", st)
		}
		checkBounds(t, e.mgr, w13, at12(10), w13End)
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if _, _, ok := e.mgr.ActiveBounds(w13); ok {
			t.Fatal("bounds after the seal")
		}
	})
	t.Run("reopen pending", func(t *testing.T) {
		e := newDiskEnv(t, 10*gib)
		e.flushLate13(t)
		failReopen(e)
		e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
		_, _ = e.mgr.SealOnce(ctx)
		if st := segments.StateOf(e.mgr); fmt.Sprint(st.ReopenPending) != "["+w13+"]" {
			t.Fatalf("state %+v", st)
		}
		checkBounds(t, e.mgr, w13, at12(10), w13End)
	})
	t.Run("unresolved", func(t *testing.T) {
		e := newDiskEnv(t, 10*gib)
		e.flushLate13(t)
		segments.SetDiskHooks(e.mgr, segments.DiskHooks{
			MarkSealed: func(string, error) error { return errors.New("injected") },
			GetSegment: func(string) error { return errors.New("injected read failure") },
		})
		e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
		_, _ = e.mgr.SealOnce(ctx)
		if st := segments.StateOf(e.mgr); fmt.Sprint(st.Unresolved) != "["+w13+"]" {
			t.Fatalf("state %+v", st)
		}
		checkBounds(t, e.mgr, w13, at12(10), w13End)
	})
}

// failReopen makes the next seal of e fail and its reopen fail, which
// leaves the segment waiting for a reopen.
func failReopen(e *diskEnv) {
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{
		MarkSealed: func(id string, err error) error {
			_ = e.cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
			return errors.New("injected")
		},
		BeforeReopen: func(string) error { return syscall.ENOSPC },
	})
}

// A cursor on a late event stays valid while its segment seals: the
// segment is still selected, and only yields no rows (#209).
func TestLateEvents_CursorDuringSeal(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flushLate13(t)
	exec := query.NewExecutor(e.cat, e.mgr, nil)
	resp, got := searchRaw(t, ctx, exec, at12(0), at12(30), "")
	if fmt.Sprint(got) != "[late-20]" || resp.NextCursor == "" {
		t.Fatalf("page 1: %v, cursor %q", got, resp.NextCursor)
	}
	sealed, release := make(chan struct{}), make(chan struct{})
	segments.SetTestHooks(e.mgr, segments.TestHooks{AfterExport: func(string) { close(sealed); <-release }})
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	done := make(chan error, 1)
	go func() { _, err := e.mgr.SealOnce(ctx); done <- err }()
	<-sealed
	if _, err := exec.Run(ctx, query.Request{From: at12(0), To: at12(30), Limit: 1, Cursor: resp.NextCursor, MaxTimeRange: 24 * time.Hour}); err != nil {
		t.Fatalf("page 2 while the segment seals: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// The cursor's position was in the open segment, which no longer
	// fits the Parquet, so the resume keeps the segment's rows at the
	// cursor's timestamp: late-20 itself comes back once (#232).
	seen := map[string]int{}
	for cursor, i := resp.NextCursor, 0; cursor != ""; i++ {
		if i > 5 {
			t.Fatal("too many pages after the seal")
		}
		var got []string
		resp, got = searchRaw(t, ctx, exec, at12(0), at12(30), cursor)
		for _, r := range got {
			seen[r]++
		}
		cursor = resp.NextCursor
	}
	if seen["late-10"] != 1 || seen["late-20"] != 1 || len(seen) != 2 {
		t.Fatalf("pages after the seal: %v", seen)
	}
}

// A segment waiting for a reopen that holds late events in range is
// reported unavailable by search and count, which alerts rely on to
// refuse a wrong count.
func TestLateEvents_ReopenPendingUnavailable(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flushLate13(t)
	failReopen(e)
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	_, _ = e.mgr.SealOnce(ctx)
	if st := segments.StateOf(e.mgr); fmt.Sprint(st.ReopenPending) != "["+w13+"]" {
		t.Fatalf("state %+v", st)
	}
	exec := query.NewExecutor(e.cat, e.mgr, nil)
	req := query.Request{From: at12(0), To: at12(30), Limit: 10, MaxTimeRange: 24 * time.Hour}
	resp, err := exec.Run(ctx, req)
	if err != nil || fmt.Sprint(resp.Unavailable) != "["+w13+"]" {
		t.Fatalf("search: unavailable %v, %v", resp.Unavailable, err)
	}
	cctx, un := query.WithUnavailable(ctx)
	if _, _, _, _, err := exec.Count(cctx, req, 0); err != nil || fmt.Sprint(un.IDs()) != "["+w13+"]" {
		t.Fatalf("count: unavailable %v, %v", un.IDs(), err)
	}
}

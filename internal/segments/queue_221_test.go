package segments_test

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// #221: the leftover queue runs one job at a time by construction, and
// a job on the current window's own files, which ingest waits for, runs
// ahead of the others.

func at(h, m, s int) time.Time { return time.Date(2026, 5, 12, h, m, s, 0, time.UTC) }

func windowID(h int) string { return fmt.Sprintf("20260512%02d00", h) }

// flushAt writes one event at the clock's time into the current window.
func (e *diskEnv) flushAt(t *testing.T, ts time.Time, raw string) {
	t.Helper()
	e.clock.Set(ts)
	if err := e.mgr.Flush(context.Background(), []ingest.Event{{Timestamp: ts, Source: "default", Attributes: map[string]any{}, Rest: raw}}); err != nil {
		t.Fatal(err)
	}
}

// tryFlush writes one event at the clock's time.
func (e *diskEnv) tryFlush(raw string) error {
	return e.mgr.Flush(context.Background(), []ingest.Event{{Timestamp: e.clock.Now(), Source: "default", Attributes: map[string]any{}, Rest: raw}})
}

// queuedEnv writes one event into each of the windows at hours closed
// and current, restarts, and marks current's row sealed with no Parquet
// (what a clock gone backwards leaves). After Recover at now, closed
// windows are open and sealable, and current has a queued late seal.
func queuedEnv(t *testing.T, free int64, closed []int, current int, now time.Time) *diskEnv {
	t.Helper()
	e := newDiskEnv(t, free)
	for _, h := range closed {
		e.flushAt(t, at(h, 30, 0), "closed")
	}
	e.flushAt(t, at(current, 30, 0), "current")
	e.restart(t)
	if err := e.cat.UpdateSegmentState(context.Background(), windowID(current), catalog.StateSealed); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(now)
	if _, err := e.mgr.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.mgr.QueueLen() != 1 {
		t.Fatalf("%d jobs queued, want the current window's late seal", e.mgr.QueueLen())
	}
	return e
}

// #221 nit 1: while a job abandoned by a cancelled ctx still runs, no
// second job starts.
func TestRunQueueOnce_OneJobWhileAbandonedJobRuns(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flushAt(t, at(12, 30, 0), "a")
	e.flushAt(t, at(13, 30, 0), "b")
	e.restart(t)
	for _, id := range []string{windowID(12), w13} {
		if err := e.cat.UpdateSegmentState(ctx, id, catalog.StateLost); err != nil {
			t.Fatal(err)
		}
	}
	e.clock.Set(at(14, 30, 0))
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if e.mgr.QueueLen() != 2 {
		t.Fatalf("%d jobs queued, want 2", e.mgr.QueueLen())
	}
	var entries atomic.Int32
	entered := make(chan struct{})
	block := make(chan struct{})
	var unblock sync.Once
	release := func() { unblock.Do(func() { close(block) }) }
	defer release()
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{QueueJob: func(string) {
		if entries.Add(1) == 1 {
			close(entered)
			<-block
		}
	}})

	cctx, cancel := context.WithCancel(ctx)
	first := make(chan bool, 1)
	go func() { first <- e.mgr.RunQueueOnce(cctx) }()
	<-entered
	cancel()
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("RunQueueOnce did not return on a cancelled ctx")
	}

	second := make(chan bool, 1)
	go func() { second <- e.mgr.RunQueueOnce(ctx) }()
	select {
	case ran := <-second:
		if ran {
			t.Fatal("a second job started while the abandoned one ran")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunQueueOnce did not return while the abandoned job ran")
	}
	if n := entries.Load(); n != 1 {
		t.Fatalf("%d jobs entered while the first ran, want 1", n)
	}

	release()
	deadline := time.Now().Add(5 * time.Second)
	for !e.mgr.RunQueueOnce(ctx) {
		if time.Now().After(deadline) {
			t.Fatal("no job ran after the abandoned one ended")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n := entries.Load(); n != 2 {
		t.Fatalf("%d jobs entered, want 2", n)
	}
}

// #229 (was #221 nit 2): a Flush while the current window's files are
// queued is not refused: it writes to the window's late segment at once,
// opens none of the window's files, and the queued job then reserves
// those files under other late numbers.
func TestFlush_QueuedCurrentWindowWritesLate(t *testing.T) {
	e := queuedEnv(t, 10*gib, []int{12}, 13, at(13, 30, 0))
	var opened []string
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{OpenFile: func(path string) error {
		opened = append(opened, filepath.Base(path))
		return nil
	}})
	if err := e.tryFlush("x"); err != nil {
		t.Fatalf("Flush refused while the window's files are queued: %v", err)
	}
	lid := w13 + "-late-1"
	if fmt.Sprint(opened) != "["+lid+".duckdb]" {
		t.Fatalf("opened %v, want only the late segment", opened)
	}
	if n := e.countOpen(t, lid); n != 1 {
		t.Fatalf("%d rows in %s, want 1", n, lid)
	}
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{})
	segments.DrainQueue(context.Background(), e.mgr, nil)
	if n := e.countOpen(t, lid); n != 1 {
		t.Fatalf("%d rows in %s after the job, want 1", n, lid)
	}
	segs, err := e.cat.ListSegments(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var lates []string
	for _, s := range segs {
		if strings.HasPrefix(s.ID, w13+"-late-") {
			lates = append(lates, s.ID+":"+s.State)
		}
	}
	// The window's empty B takes -late-2 and writes nothing; its A, the
	// "current" row, is sealed as -late-3.
	sort.Strings(lates)
	if want := "[" + lid + ":active " + w13 + "-late-3:sealed]"; fmt.Sprint(lates) != want {
		t.Fatalf("late rows %v, want %s", lates, want)
	}
}

// #221 nit 2: a current window's job that becomes due during a seal pass
// runs before the pass's next seal.
func TestSealOnce_RunsCurrentWindowJobBetweenSeals(t *testing.T) {
	// At 12:59:59 the current window is 12, so 13's job is not the
	// current window's when the pass starts.
	e := queuedEnv(t, 10*gib, []int{10, 11}, 13, at(12, 59, 59))
	var mu sync.Mutex
	var order []string
	add := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, s)
	}
	entered := make(chan struct{})
	block := make(chan struct{})
	var once, unblock sync.Once
	release := func() { unblock.Do(func() { close(block) }) }
	defer release()
	segments.SetTestHooks(e.mgr, segments.TestHooks{AfterExport: func(id string) {
		add("seal:" + id)
		if id == windowID(10) {
			once.Do(func() { close(entered) })
			<-block
		}
	}})
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{QueueJob: func(kind string) { add("job:" + kind) }})

	done := make(chan error, 1)
	go func() {
		_, err := e.mgr.SealOnce(context.Background())
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first seal did not start")
	}
	e.clock.Set(at(13, 0, 30))
	// The window's files are queued: the Flush goes to its late segment
	// (#229).
	if err := e.tryFlush("x"); err != nil {
		t.Fatal(err)
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SealOnce did not finish")
	}
	mu.Lock()
	got := strings.Join(order, ",")
	mu.Unlock()
	want := "seal:" + windowID(10) + ",job:late_seal,seal:" + windowID(11)
	if got != want {
		t.Fatalf("order %s, want %s", got, want)
	}
	if err := e.tryFlush("y"); err != nil {
		t.Fatal(err)
	}
}

// #221 review: a current window's job already due when a pass starts
// runs before the pass's first seal.
func TestSealOnce_RunsDueCurrentWindowJobFirst(t *testing.T) {
	e := queuedEnv(t, 10*gib, []int{10, 11}, 13, at(13, 30, 0))
	var mu sync.Mutex
	var order []string
	add := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, s)
	}
	segments.SetTestHooks(e.mgr, segments.TestHooks{AfterExport: func(id string) { add("seal:" + id) }})
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{QueueJob: func(kind string) { add("job:" + kind) }})
	if _, err := e.mgr.SealOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := strings.Join(order, ",")
	mu.Unlock()
	want := "job:late_seal,seal:" + windowID(10) + ",seal:" + windowID(11)
	if got != want {
		t.Fatalf("order %s, want %s", got, want)
	}
	if err := e.tryFlush("x"); err != nil {
		t.Fatal(err)
	}
}

// #221 nit 2: the current window's job runs while a closed window's
// seal is delayed for disk.
func TestRunQueueOnce_CurrentWindowAheadOfDelayedSeal(t *testing.T) {
	// The clock went back from 14:30 to 13:30: 14's files are queued
	// for a late seal and 12 is closed.
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flushAt(t, at(12, 30, 0), "closed")
	e.flushAt(t, at(14, 30, 0), "ahead")
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, windowID(14), catalog.StateSealed); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(at(13, 30, 0))
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.free.Store(gib)
	if sealed, err := e.mgr.SealOnce(ctx); err != nil || len(sealed) != 0 {
		t.Fatalf("seal with too little space: %v %v", sealed, err)
	}
	if e.obs.delayed.Load() != 1 {
		t.Fatalf("delayed %d, want 1", e.obs.delayed.Load())
	}
	e.free.Store(10 * gib)
	e.clock.Set(at(14, 0, 30))
	var kinds []string
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{QueueJob: func(kind string) { kinds = append(kinds, kind) }})
	if !e.mgr.RunQueueOnce(ctx) {
		t.Fatal("the current window's job waited for the delayed seal")
	}
	if fmt.Sprint(kinds) != "[late_seal]" {
		t.Fatalf("ran %v, want the late seal", kinds)
	}
	if err := e.tryFlush("x"); err != nil {
		t.Fatal(err)
	}
}

// #221 nit 2: once the late seal has reserved the window's files, a
// Flush is taken while the reserved file's seal waits. The window's row
// is sealed, so it goes to a late segment under a number the reserved
// files do not use (#229).
func TestFlush_OpensWhileReservedLateFileWaits(t *testing.T) {
	e := queuedEnv(t, 10*gib, nil, 13, at(13, 30, 0))
	ctx := context.Background()
	if !e.mgr.RunQueueOnce(ctx) {
		t.Fatal("the late seal did not run")
	}
	if e.mgr.QueueLen() == 0 {
		t.Fatal("no reserved late file queued")
	}
	reserved := activeNames(t, e.dir)
	if err := e.tryFlush("fresh"); err != nil {
		t.Fatalf("Flush refused while only the reserved file's seal is queued: %v", err)
	}
	st := segments.StateOf(e.mgr)
	if len(st.Active) != 1 || !strings.HasPrefix(st.Active[0], w13+"-late-") {
		t.Fatalf("open %v, want one late segment of %s", st.Active, w13)
	}
	for _, name := range reserved {
		if strings.HasPrefix(name, st.Active[0]+".") {
			t.Fatalf("the late segment %s took a reserved file's number: %v", st.Active[0], reserved)
		}
	}
	if n := e.countOpen(t, st.Active[0]); n != 1 {
		t.Fatalf("%d rows in the fresh file, want 1", n)
	}
}

// #221: a window with an active row whose only file is a reserved late
// file is not marked lost at startup.
func TestRecover_PendingLateFileWindowNotLost(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	w12 := windowID(12)
	e.flushAt(t, at(12, 30, 0), "a")
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, w12, catalog.StateSealed); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(at(14, 30, 0))
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if !e.mgr.RunQueueOnce(ctx) {
		t.Fatal("the late seal did not run")
	}
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, w12, catalog.StateActive); err != nil {
		t.Fatal(err)
	}
	rec, err := e.mgr.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if e.mgr.QueueLen() == 0 {
		t.Fatalf("the reserved late file was not queued: %+v", rec)
	}
	row, err := e.cat.GetSegment(ctx, w12)
	if err != nil {
		t.Fatal(err)
	}
	if row.State != catalog.StateActive {
		t.Fatalf("row %s, want active", row.State)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) lines(msg string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, l := range strings.Split(s.b.String(), "\n") {
		if strings.Contains(l, msg) {
			out = append(out, l)
		}
	}
	return out
}

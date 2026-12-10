package segments_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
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
	if err := e.mgr.Flush(context.Background(), []ingest.Event{{Timestamp: ts, Source: "default", Attributes: map[string]any{}, Raw: raw}}); err != nil {
		t.Fatal(err)
	}
}

// tryFlush writes one event at the clock's time.
func (e *diskEnv) tryFlush(raw string) error {
	return e.mgr.Flush(context.Background(), []ingest.Event{{Timestamp: e.clock.Now(), Source: "default", Attributes: map[string]any{}, Raw: raw}})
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

// #221 nit 2: a refused Flush wakes the seal loop to run the current
// window's job alone, with no seal pass, though a closed window is
// sealable.
func TestFlush_QueuedCurrentWindowRunsAtOnce(t *testing.T) {
	e := queuedEnv(t, 10*gib, []int{12}, 13, at(13, 30, 0))
	var exports atomic.Int32
	block := make(chan struct{})
	var unblock sync.Once
	release := func() { unblock.Do(func() { close(block) }) }
	defer release()
	segments.SetTestHooks(e.mgr, segments.TestHooks{AfterExport: func(string) {
		exports.Add(1)
		<-block
	}})
	if ids := e.mgr.SealableNow(); len(ids) != 1 {
		t.Fatalf("sealable %v, want the closed window", ids)
	}
	lctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	go func() { e.mgr.RunSealLoop(lctx, time.Hour); close(loopDone) }()
	defer func() {
		cancel()
		release()
		<-loopDone
	}()

	if err := e.tryFlush("x"); err == nil {
		t.Fatal("Flush opened a window with a queued job")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := e.tryFlush("x")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Flush still refused after 2s: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := exports.Load(); n != 0 {
		t.Fatalf("the wake-up started %d seals", n)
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
	if err := e.tryFlush("x"); err == nil {
		t.Fatal("Flush opened a window with a queued job")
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

// #221 nit 2: once the late seal has reserved the window's files, the
// window opens; its reserved file's seal does not hold it.
func TestFlush_OpensWhileReservedLateFileWaits(t *testing.T) {
	e := queuedEnv(t, 10*gib, nil, 13, at(13, 30, 0))
	ctx := context.Background()
	if !e.mgr.RunQueueOnce(ctx) {
		t.Fatal("the late seal did not run")
	}
	if e.mgr.QueueLen() == 0 {
		t.Fatal("no reserved late file queued")
	}
	if err := e.tryFlush("fresh"); err != nil {
		t.Fatalf("Flush refused while only the reserved file's seal is queued: %v", err)
	}
	if n := e.countOpen(t, w13); n != 1 {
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

// #221 nit 2: a refusal that lasts is warned about after 30 seconds,
// then every 10 minutes; the record goes with the job, and a clock gone
// backwards starts it again.
func TestFlush_WarnsWhenQueuedRefusalLasts(t *testing.T) {
	const msg = "ingest waiting: the current window's leftover files are queued for recovery"
	buf := &syncBuffer{}
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.logger = slog.New(slog.NewTextHandler(buf, nil))
	e.flushAt(t, at(13, 30, 0), "a")
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateSealed); err != nil {
		t.Fatal(err)
	}
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	// No room for its WAL: the job is delayed and backs off a minute.
	e.free.Store(1 << 20)
	if !e.mgr.RunQueueOnce(ctx) {
		t.Fatal("the job did not run")
	}
	refuse := func(ts time.Time) {
		t.Helper()
		e.clock.Set(ts)
		if err := e.tryFlush("x"); err == nil {
			t.Fatalf("Flush at %s opened a window with a queued job", ts)
		}
	}
	expect := func(n int, when string) {
		t.Helper()
		if got := buf.lines(msg); len(got) != n {
			t.Fatalf("%s: %d warnings, want %d: %v", when, len(got), n, got)
		}
	}

	refuse(at(13, 30, 0))
	refuse(at(13, 30, 10))
	expect(0, "after 10s")
	refuse(at(13, 30, 31))
	expect(1, "after 31s")
	got := buf.lines(msg)[0]
	for _, want := range []string{"id=" + w13, "job=late_seal", "retry_in="} {
		if !strings.Contains(got, want) {
			t.Fatalf("warning %q lacks %s", got, want)
		}
	}
	refuse(at(13, 35, 0))
	expect(1, "after 5m")
	refuse(at(13, 41, 0))
	expect(2, "after 11m")

	// The job succeeds, and its record goes with it.
	e.free.Store(10 * gib)
	if !e.mgr.RunQueueOnce(ctx) {
		t.Fatal("the job did not run again")
	}
	segments.EnqueueLateSeal(e.mgr, w13)
	refuse(at(13, 42, 0))
	refuse(at(13, 42, 5))
	expect(2, "a new job's first refusals")
	refuse(at(13, 42, 31))
	expect(3, "a new job refused for 31s")

	// A clock gone backwards starts the count again.
	refuse(at(13, 40, 0))
	expect(3, "after the clock went back")
	refuse(at(13, 40, 31))
	expect(4, "31s after the clock went back")
}

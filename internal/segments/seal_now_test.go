package segments_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// #392: sealing the open segments on demand.

// startSealLoop runs m's seal loop with a tick long enough that only
// SealNow's kick starts a pass, and stops it at the end of the test.
func startSealLoop(t *testing.T, mgr *segments.Manager) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.RunSealLoop(ctx, time.Hour)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// newLoggedTestManager is newTestManager with its log in buf.
func newLoggedTestManager(t *testing.T, clock *fakeClock, buf *syncBuffer) (*segments.Manager, *catalog.Catalog) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: clock.Now, Logger: slog.New(slog.NewTextHandler(buf, nil)),
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr, cat
}

func sealNow(t *testing.T, mgr *segments.Manager) []segments.SealResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := mgr.SealNow(ctx, segments.SealWatch{})
	if err != nil {
		t.Fatalf("SealNow: %v", err)
	}
	return res
}

func flushRaw(t *testing.T, mgr *segments.Manager, ts time.Time, raws ...string) {
	t.Helper()
	evs := make([]ingest.Event, len(raws))
	for i, r := range raws {
		evs[i] = raceEvent(ts, r)
	}
	if err := mgr.Flush(context.Background(), evs); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// TestSealNow_NothingOpen: no open segment is no results and no error.
func TestSealNow_NothingOpen(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	if res := sealNow(t, mgr); len(res) != 0 {
		t.Fatalf("SealNow with nothing open = %+v, want none", res)
	}
}

// TestSealNow_CurrentWindow: the current window seals before its window
// closes, through the normal seal, and the events after it go to a new
// active late segment, marked late, which the next SealNow seals.
func TestSealNow_CurrentWindow(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, cat, dir := newTestManager(t, clock)
	startSealLoop(t, mgr)
	w := windowID(14)

	flushRaw(t, mgr, clock.Now(), "a-0", "a-1")
	res := sealNow(t, mgr)
	if len(res) != 1 || res[0].ID != w || res[0].Status != segments.SealStatusSealed || res[0].Err != nil {
		t.Fatalf("SealNow = %+v, want %s sealed", res, w)
	}
	if res[0].Segment.State != catalog.StateSealed || res[0].Segment.RowCount != 2 || !res[0].Segment.LocalPath.Valid {
		t.Fatalf("sealed row = %+v, want sealed with 2 rows and a local path", res[0].Segment)
	}
	if row, err := cat.GetSegment(ctx, w); err != nil || row.State != catalog.StateSealed {
		t.Fatalf("catalog row of %s: %+v err=%v, want sealed", w, row, err)
	}

	clock.Set(at(14, 31, 0))
	flushRaw(t, mgr, clock.Now(), "b-0")
	lid := w + "-late-1"
	if row, err := cat.GetSegment(ctx, lid); err != nil || row.State != catalog.StateActive {
		t.Fatalf("after the seal, %s: %+v err=%v, want a new active segment", lid, row, err)
	}

	res = sealNow(t, mgr)
	if len(res) != 1 || res[0].ID != lid || res[0].Status != segments.SealStatusSealed || res[0].Segment.RowCount != 1 {
		t.Fatalf("second SealNow = %+v, want %s sealed with 1 row", res, lid)
	}
	late := parquetRows(t, latePath(dir, lid))
	if attrs, ok := late["b-0"]; !ok || len(late) != 1 || !strings.Contains(attrs, `"logpond_late":true`) || !strings.Contains(attrs, w) {
		t.Fatalf("late Parquet holds %v, want b-0 marked late for %s", late, w)
	}
	if res := sealNow(t, mgr); len(res) != 0 {
		t.Fatalf("SealNow after everything sealed = %+v, want none", res)
	}
}

// TestSealNow_EventsDuringSeal: events flushed while the seal runs are
// all stored once, in the sealed segment or the late segment after it,
// and the switch to the late segment during the seal is logged at info.
func TestSealNow_EventsDuringSeal(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	logs := &syncBuffer{}
	mgr, cat := newLoggedTestManager(t, clock, logs)
	w := windowID(14)

	ready := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	segments.SetSealingHooks(mgr, segments.SealingHooks{SealReady: func(id string) {
		if id == w {
			once.Do(func() { close(ready) })
			<-release
		}
	}})
	startSealLoop(t, mgr)

	flushRaw(t, mgr, clock.Now(), "before-0", "before-1", "before-2")
	var sent atomic.Int64
	sent.Store(3)
	stop := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				writerDone <- nil
				return
			default:
			}
			if err := mgr.Flush(ctx, []ingest.Event{raceEvent(clock.Now(), fmt.Sprintf("during-%d", i))}); err != nil {
				writerDone <- err
				return
			}
			sent.Add(1)
		}
	}()

	resCh := make(chan []segments.SealResult, 1)
	go func() {
		res, err := mgr.SealNow(ctx, segments.SealWatch{})
		if err != nil {
			t.Errorf("SealNow: %v", err)
		}
		resCh <- res
	}()
	waitFor(t, ready, "the seal to start")
	// The seal is frozen: what is written now goes to a late segment.
	time.Sleep(50 * time.Millisecond)
	close(release)
	var res []segments.SealResult
	select {
	case res = <-resCh:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for SealNow")
	}
	close(stop)
	if err := <-writerDone; err != nil {
		t.Fatalf("flush during the seal: %v", err)
	}
	if len(res) != 1 || res[0].ID != w || res[0].Status != segments.SealStatusSealed {
		t.Fatalf("SealNow = %+v, want %s sealed", res, w)
	}

	// Seal what came after, then count every row once.
	rest := sealNow(t, mgr)
	total := res[0].Segment.RowCount
	for _, r := range rest {
		if r.Status != segments.SealStatusSealed || !strings.HasPrefix(r.ID, w+"-late-") {
			t.Fatalf("second SealNow result %+v, want a sealed late segment of %s", r, w)
		}
		total += r.Segment.RowCount
	}
	if len(rest) == 0 {
		t.Fatalf("no late segment took the events written during the seal")
	}
	if total != sent.Load() {
		t.Fatalf("stored %d rows across the seals, sent %d", total, sent.Load())
	}
	if row, err := cat.GetSegment(ctx, w); err != nil || row.RowCount != res[0].Segment.RowCount {
		t.Fatalf("catalog row of %s: %+v err=%v", w, row, err)
	}
	if got := logs.lines("the current window was sealed on demand; writing its new events to a late segment"); len(got) != 1 || !strings.Contains(got[0], "level=INFO") {
		t.Errorf("info lines for the switch = %q, want one", got)
	}
	if got := logs.lines("the current window is not writable"); len(got) != 0 {
		t.Errorf("the switch during a seal on demand logged %q", got)
	}
}

// TestSealNow_EveryOpenSegment: a closed window still in its seal grace
// and the current window both seal, oldest first.
func TestSealNow_EveryOpenSegment(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(13, 59, 0))
	mgr, _, _ := newTestManager(t, clock)
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "old-0")
	clock.Set(at(14, 0, 0))
	flushRaw(t, mgr, clock.Now(), "new-0", "new-1")

	res := sealNow(t, mgr)
	if len(res) != 2 || res[0].ID != windowID(13) || res[1].ID != windowID(14) {
		t.Fatalf("SealNow = %+v, want %s and %s", res, windowID(13), windowID(14))
	}
	for i, want := range []int64{1, 2} {
		if res[i].Status != segments.SealStatusSealed || res[i].Segment.RowCount != want {
			t.Errorf("result %d = %+v, want sealed with %d rows", i, res[i], want)
		}
	}
}

// TestSealNow_Failure: a seal that fails is reported with its error and
// the segment stays open; the next SealNow retries it at once, past the
// failure's backoff.
func TestSealNow_Failure(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, cat, _ := newTestManager(t, clock)
	w := windowID(14)
	var fail atomic.Bool
	fail.Store(true)
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(string) error {
		if fail.Load() {
			return errors.New("export broke")
		}
		return nil
	}})
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a-0")

	res := sealNow(t, mgr)
	if len(res) != 1 || res[0].Status != segments.SealStatusFailed || res[0].Err == nil || !strings.Contains(res[0].Err.Error(), "export broke") {
		t.Fatalf("SealNow = %+v, want %s failed with the export's error", res, w)
	}
	if row, err := cat.GetSegment(ctx, w); err != nil || row.State != catalog.StateActive {
		t.Fatalf("after a failed seal, %s: %+v err=%v, want still active", w, row, err)
	}

	fail.Store(false)
	res = sealNow(t, mgr)
	if len(res) != 1 || res[0].Status != segments.SealStatusSealed {
		t.Fatalf("SealNow after the failure = %+v, want %s sealed", res, w)
	}
}

// TestSealNow_JoinsRunningSeal: a second SealNow while the first one's
// seal runs waits for that seal and reports it too.
func TestSealNow_JoinsRunningSeal(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	w := windowID(14)
	ready := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	segments.SetSealingHooks(mgr, segments.SealingHooks{SealReady: func(string) {
		once.Do(func() { close(ready) })
		<-release
	}})
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a-0")

	first := make(chan []segments.SealResult, 1)
	go func() {
		res, _ := mgr.SealNow(ctx, segments.SealWatch{})
		first <- res
	}()
	waitFor(t, ready, "the seal to start")
	second := make(chan []segments.SealResult, 1)
	go func() {
		res, _ := mgr.SealNow(ctx, segments.SealWatch{})
		second <- res
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)
	for name, ch := range map[string]chan []segments.SealResult{"first": first, "second": second} {
		select {
		case res := <-ch:
			if len(res) != 1 || res[0].ID != w || res[0].Status != segments.SealStatusSealed {
				t.Errorf("%s SealNow = %+v, want %s sealed", name, res, w)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("timed out waiting for the %s SealNow", name)
		}
	}
}

// TestSealNow_ContextEnds: SealNow returns when its context ends, and
// the seal it asked for still runs on the next pass.
func TestSealNow_ContextEnds(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	flushRaw(t, mgr, clock.Now(), "a-0")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := mgr.SealNow(ctx, segments.SealWatch{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SealNow with no seal loop = %v, want the context's error", err)
	}
	ids, err := mgr.SealOnce(context.Background())
	if err != nil || len(ids) != 1 || ids[0] != windowID(14) {
		t.Fatalf("the next pass sealed %v, %v; want %s", ids, err, windowID(14))
	}
}

// TestSealNow_Closing: SealNow after Close has begun is refused, and a
// call waiting when Close begins ends with ErrManagerClosing.
func TestSealNow_Closing(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	flushRaw(t, mgr, clock.Now(), "a-0")

	resCh := make(chan error, 1)
	go func() {
		_, err := mgr.SealNow(context.Background(), segments.SealWatch{})
		resCh <- err
	}()
	time.Sleep(50 * time.Millisecond)
	_ = mgr.Close()
	select {
	case err := <-resCh:
		if !errors.Is(err, segments.ErrManagerClosing) {
			t.Fatalf("SealNow across Close = %v, want ErrManagerClosing", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("SealNow did not return when Close began")
	}
	if _, err := mgr.SealNow(context.Background(), segments.SealWatch{}); !errors.Is(err, segments.ErrManagerClosing) {
		t.Fatalf("SealNow after Close = %v, want ErrManagerClosing", err)
	}
}

// TestSealNow_LoopStops: a call waiting when the seal loop stops ends
// with ErrManagerClosing, and a call after it is refused.
func TestSealNow_LoopStops(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	w := windowID(14)
	ready := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	ctx, cancel := context.WithCancel(context.Background())
	// The stop interrupts the seal: one that commits first is reported as
	// sealed instead.
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(string) error {
		once.Do(func() { close(ready) })
		<-release
		return ctx.Err()
	}})
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunSealLoop(ctx, time.Hour)
	}()
	flushRaw(t, mgr, clock.Now(), "a-0")

	errCh := make(chan error, 1)
	go func() {
		_, err := mgr.SealNow(context.Background(), segments.SealWatch{})
		errCh <- err
	}()
	waitFor(t, ready, "the seal of "+w+" to start")
	cancel()
	close(release)
	select {
	case err := <-errCh:
		if !errors.Is(err, segments.ErrManagerClosing) {
			t.Fatalf("SealNow across the seal loop's stop = %v, want ErrManagerClosing", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("SealNow did not return when the seal loop stopped")
	}
	<-loopDone
	if _, err := mgr.SealNow(context.Background(), segments.SealWatch{}); !errors.Is(err, segments.ErrManagerClosing) {
		t.Fatalf("SealNow after the seal loop stopped = %v, want ErrManagerClosing", err)
	}
}

// TestSealNow_RequestDuringPass: a call made while a pass seals the
// current window joins that seal, and the late segment opened during it,
// which that pass did not ask for, is sealed by the next pass.
func TestSealNow_RequestDuringPass(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	w := windowID(14)
	lid := w + "-late-1"
	ready := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	segments.SetSealingHooks(mgr, segments.SealingHooks{SealReady: func(id string) {
		if id == w {
			once.Do(func() { close(ready) })
			<-release
		}
	}})
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a-0")

	first := make(chan []segments.SealResult, 1)
	go func() {
		res, _ := mgr.SealNow(ctx, segments.SealWatch{})
		first <- res
	}()
	waitFor(t, ready, "the seal to start")
	flushRaw(t, mgr, clock.Now(), "b-0") // opens the late segment
	second := make(chan []segments.SealResult, 1)
	go func() {
		res, _ := mgr.SealNow(ctx, segments.SealWatch{})
		second <- res
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)

	select {
	case res := <-first:
		if len(res) != 1 || res[0].ID != w || res[0].Status != segments.SealStatusSealed {
			t.Errorf("first SealNow = %+v, want %s sealed", res, w)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for the first SealNow")
	}
	select {
	case res := <-second:
		if len(res) != 2 || res[0].ID != w || res[1].ID != lid ||
			res[0].Status != segments.SealStatusSealed || res[1].Status != segments.SealStatusSealed || res[1].Segment.RowCount != 1 {
			t.Errorf("second SealNow = %+v, want %s and %s sealed", res, w, lid)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for the second SealNow: the late segment was not sealed by the next pass")
	}
}

// TestSealNow_DelayedForDisk: a seal delayed for lack of free disk is
// reported, and so is the segment the delay kept the pass from.
func TestSealNow_DelayedForDisk(t *testing.T) {
	e := newDiskEnv(t, gib)
	e.flush13(t, "a", 10)
	e.clock.Set(at(14, 0, 10))
	e.flushAt(t, e.clock.Now(), "b-0")
	startSealLoop(t, e.mgr)

	res := sealNow(t, e.mgr)
	if len(res) != 2 || res[0].ID != w13 || res[1].ID != windowID(14) {
		t.Fatalf("SealNow = %+v, want %s and %s", res, w13, windowID(14))
	}
	if res[0].Status != segments.SealStatusFailed || !strings.Contains(res[0].Err.Error(), "stays open") {
		t.Errorf("delayed seal = %+v", res[0])
	}
	if res[1].Status != segments.SealStatusFailed || !strings.Contains(res[1].Err.Error(), "delayed for lack of free disk") {
		t.Errorf("seal after the delayed one = %+v", res[1])
	}
}

// TestSealNow_RecoveryPausedAndLeftovers: a reopen waiting for free
// disk is reported as a leftover, and pauses the pass, which reports
// the open segment it did not seal.
func TestSealNow_RecoveryPausedAndLeftovers(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.clock.Set(at(13, 40, 0))
	e.flush13(t, "a", 5)
	e.restart(t)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{OpenFile: func(path string) error {
		if strings.Contains(path, w13) {
			return fmt.Errorf("IO Error: Could not write file: %w", syscall.ENOSPC)
		}
		return nil
	}})
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(at(14, 10, 0))
	e.flushAt(t, e.clock.Now(), "b-0")
	startSealLoop(t, e.mgr)

	res := sealNow(t, e.mgr)
	if len(res) != 2 || res[0].ID != w13 || res[1].ID != windowID(14) {
		t.Fatalf("SealNow = %+v, want %s and %s", res, w13, windowID(14))
	}
	if res[0].Status != segments.SealStatusFailed || !strings.Contains(res[0].Err.Error(), "reopen at startup is waiting for free disk") {
		t.Errorf("pending reopen = %+v", res[0])
	}
	if res[1].Status != segments.SealStatusFailed || !strings.Contains(res[1].Err.Error(), "recovery work waits for free disk") {
		t.Errorf("open segment in a paused pass = %+v", res[1])
	}
}

// TestSealNow_QueuedLeftover: a queued leftover job's files are
// reported, not passed over as nothing to seal.
func TestSealNow_QueuedLeftover(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	id := windowID(13) + "-late-1"
	segments.EnqueueLateSeal(mgr, id)
	res := sealNow(t, mgr)
	if len(res) != 1 || res[0].ID != id || res[0].Status != segments.SealStatusFailed || !strings.Contains(res[0].Err.Error(), "leftover job") {
		t.Fatalf("SealNow with a queued job = %+v", res)
	}
}

// TestSortSegmentIDs: late segments sort by number, after their window.
func TestSortSegmentIDs(t *testing.T) {
	w := windowID(14)
	ids := []string{w + "-late-10", windowID(15), w + "-late-2", w, w + "-late-1"}
	segments.SortSegmentIDs(ids)
	want := []string{w, w + "-late-1", w + "-late-2", w + "-late-10", windowID(15)}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Fatalf("sorted = %v, want %v", ids, want)
	}
}

// TestSealNow_ReservedLateFile: a reserved late file whose seal is
// queued is reported under its own id.
func TestSealNow_ReservedLateFile(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, dir := newTestManager(t, clock)
	w := windowID(13)
	lid := w + "-late-1"
	segments.EnqueueSealReserved(mgr, w, lid, filepath.Join(dir, "segments", "active", lid+".duckdb.b"))
	res := sealNow(t, mgr)
	if len(res) != 1 || res[0].ID != lid || res[0].Status != segments.SealStatusFailed || !strings.Contains(res[0].Err.Error(), "leftover events") {
		t.Fatalf("SealNow with a reserved late file queued = %+v", res)
	}
}

// TestSealNow_UnconfirmedCatalogWrite: a seal whose catalog write can
// be neither confirmed nor ruled out is reported as such, and the next
// call reports it as a leftover while it is unresolved.
func TestSealNow_UnconfirmedCatalogWrite(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	flushRaw(t, mgr, clock.Now(), "a-0")
	segments.SetDiskHooks(mgr, segments.DiskHooks{
		MarkSealed: func(string, error) error { return errors.New("injected: write lost") },
		GetSegment: func(string) error { return errors.New("injected: read failed") },
	})
	startSealLoop(t, mgr)
	res := sealNow(t, mgr)
	if len(res) != 1 || res[0].Status != segments.SealStatusFailed || !strings.Contains(res[0].Err.Error(), "could not be confirmed") {
		t.Fatalf("SealNow with an unconfirmed write = %+v", res)
	}
	res = sealNow(t, mgr)
	if len(res) != 1 || res[0].ID != windowID(14) || !strings.Contains(res[0].Err.Error(), "earlier seal could not be confirmed") {
		t.Fatalf("SealNow with the seal unresolved = %+v", res)
	}
}

// wantSwitches checks the log for n Info lines for a switch to a late
// segment after a seal on demand, and no warning.
func wantSwitches(t *testing.T, logs *syncBuffer, n int) {
	t.Helper()
	info := logs.lines("the current window was sealed on demand; writing its new events to a late segment")
	warn := logs.lines("the current window is not writable")
	if len(info) != n || len(warn) != 0 {
		t.Fatalf("info lines %q, warnings %q; want %d and none", info, warn, n)
	}
}

// TestSealNow_SecondSealInWindow: sealing the current window's late
// segment on demand logs the switch to the next one at info too.
func TestSealNow_SecondSealInWindow(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	logs := &syncBuffer{}
	mgr, _ := newLoggedTestManager(t, clock, logs)
	startSealLoop(t, mgr)
	for i, raw := range []string{"a", "b", "c"} {
		flushRaw(t, mgr, clock.Now(), raw)
		wantSwitches(t, logs, i)
		sealNow(t, mgr)
	}
}

// TestSealNow_EmptyLateSegment: removing an empty late segment leaves
// its window sealed on demand, so the next switch is logged at info.
func TestSealNow_EmptyLateSegment(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	logs := &syncBuffer{}
	mgr, _ := newLoggedTestManager(t, clock, logs)
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a")
	sealNow(t, mgr)
	if err := segments.OpenSegment(context.Background(), mgr, windowID(14)+"-late-1"); err != nil {
		t.Fatal(err)
	}
	if res := sealNow(t, mgr); len(res) != 1 || res[0].Status != segments.SealStatusEmpty {
		t.Fatalf("SealNow of an empty late segment = %+v", res)
	}
	flushRaw(t, mgr, clock.Now(), "b")
	wantSwitches(t, logs, 1)
}

// sealObserverFunc is a SealObserver from a function.
type sealObserverFunc func(ok bool)

func (f sealObserverFunc) ObserveSeal(ok bool, _ time.Duration) { f(ok) }

// TestSealNow_RequestAfterFailedSeal: a call made after a seal nobody
// asked for has failed and put its segment back, and before reportSeal
// hands out that outcome, is kept: the next pass seals the segment,
// past its backoff.
func TestSealNow_RequestAfterFailedSeal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clock := &fakeClock{}
	clock.Set(at(13, 30, 0))
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	type answer struct {
		res []segments.SealResult
		err error
	}
	got := make(chan answer, 1)
	var mgr *segments.Manager
	// The observer runs in sealOne once the failed segment is back, just
	// before the pass calls reportSeal.
	obs := sealObserverFunc(func(ok bool) {
		if ok {
			return
		}
		go func() {
			res, err := mgr.SealNow(ctx, segments.SealWatch{})
			got <- answer{res, err}
		}()
		for segments.SealWaiters(mgr) == 0 && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
	})
	mgr, err = segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: clock.Now, SealObserver: obs,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	var failed atomic.Bool
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(string) error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("export broke")
		}
		return nil
	}})
	flushRaw(t, mgr, clock.Now(), "a")
	clock.Set(at(14, 30, 0))
	if _, err := mgr.SealOnce(ctx); err == nil {
		t.Fatal("the first pass did not fail")
	}
	if n := segments.SealWaiters(mgr); n != 1 {
		t.Fatalf("%d calls waiting after the failed pass, want the one made during it", n)
	}
	if ids, err := mgr.SealOnce(ctx); err != nil || len(ids) != 1 || ids[0] != windowID(13) {
		t.Fatalf("the next pass sealed %v, %v; want %s", ids, err, windowID(13))
	}
	if a := <-got; a.err != nil || len(a.res) != 1 || a.res[0].Status != segments.SealStatusSealed {
		t.Fatalf("SealNow = %+v, %v; want %s sealed", a.res, a.err, windowID(13))
	}
}

// TestSealNow_ReopenPending: a segment whose seal and reopen both
// failed is reported as a leftover, with the reopen's error.
func TestSealNow_ReopenPending(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(string) error { return errors.New("export broke") }})
	segments.SetDiskHooks(mgr, segments.DiskHooks{BeforeReopen: func(string) error { return errors.New("reopen broke") }})
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a")
	if res := sealNow(t, mgr); len(res) != 1 || res[0].Status != segments.SealStatusFailed {
		t.Fatalf("SealNow with a failing export = %+v", res)
	}
	res := sealNow(t, mgr)
	if len(res) != 1 || res[0].ID != windowID(14) || res[0].Status != segments.SealStatusFailed ||
		!strings.Contains(res[0].Err.Error(), "reopen broke") || strings.Contains(res[0].Err.Error(), "disk") {
		t.Fatalf("SealNow with a reopen pending = %+v, want the reopen's error", res)
	}
}

// TestSealNow_ReservedFileUnsynced: a leftover file renamed to its late
// id is queued, and so reported, even when syncing its folder failed.
func TestSealNow_ReservedFileUnsynced(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a folder without read permission")
	}
	e := queuedEnv(t, 10*gib, nil, 13, at(15, 30, 0))
	active := filepath.Join(e.dir, "segments", "active")
	// Renames still work without read permission; opening the folder to
	// sync it does not.
	if err := os.Chmod(active, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(active, 0o700) })
	if !e.mgr.RunQueueOnce(context.Background()) {
		t.Fatal("no job ran")
	}
	if err := os.Chmod(active, 0o700); err != nil {
		t.Fatal(err)
	}
	late, err := filepath.Glob(filepath.Join(active, "*-late-*.duckdb.b"))
	if err != nil || len(late) != 1 {
		t.Fatalf("reserved files %v, %v; want one", late, err)
	}
	lid := strings.TrimSuffix(filepath.Base(late[0]), ".duckdb.b")
	for _, r := range sealNow(t, e.mgr) {
		if r.ID == lid && r.Status == segments.SealStatusFailed {
			return
		}
	}
	t.Fatalf("SealNow did not report the reserved file %s", lid)
}

// TestSealNow_Watch: the watch learns the ids a call waits for before
// the seals end, and every outcome once, although its caller has gone.
func TestSealNow_Watch(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(13, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	flushRaw(t, mgr, clock.Now(), "a-0")
	clock.Set(at(14, 0, 0))
	flushRaw(t, mgr, clock.Now(), "b-0")
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(id string) error {
		if id == windowID(14) {
			return errors.New("export broke")
		}
		return nil
	}})
	var accepted []string
	var ended [][]segments.SealResult
	watch := segments.SealWatch{
		Accepted: func(ids []string) { accepted = ids },
		Ended: func(res []segments.SealResult, err error) {
			if err != nil {
				t.Errorf("Ended with %v", err)
			}
			ended = append(ended, res)
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := mgr.SealNow(ctx, watch); !errors.Is(err, context.Canceled) {
		t.Fatalf("SealNow = %v, want the context's error", err)
	}
	if want := []string{windowID(13), windowID(14)}; !slices.Equal(accepted, want) || len(ended) != 0 {
		t.Fatalf("accepted %v (want %v), %d outcomes before the pass", accepted, want, len(ended))
	}
	if _, err := mgr.SealOnce(context.Background()); err == nil {
		t.Fatal("the pass did not fail")
	}
	if len(ended) != 1 || len(ended[0]) != 2 || ended[0][0].Status != segments.SealStatusSealed || ended[0][1].Status != segments.SealStatusFailed {
		t.Fatalf("outcomes = %+v, want one with %s sealed and %s failed", ended, windowID(13), windowID(14))
	}
	if n := segments.SealWaiters(mgr); n != 0 {
		t.Errorf("%d calls still waiting", n)
	}
}

// TestSealNow_TooManyCalls: calls over the cap are refused, callers that
// have gone still count, and the place is free once the seals end.
func TestSealNow_TooManyCalls(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	flushRaw(t, mgr, clock.Now(), "a-0")
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	for i := range segments.MaxSealCalls {
		if _, err := mgr.SealNow(gone, segments.SealWatch{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("call %d = %v, want the context's error", i, err)
		}
	}
	refused := segments.SealWatch{
		Accepted: func([]string) { t.Error("a refused call was accepted") },
		Ended:    func([]segments.SealResult, error) { t.Error("a refused call ended") },
	}
	if _, err := mgr.SealNow(gone, refused); !errors.Is(err, segments.ErrTooManySealCalls) {
		t.Fatalf("a call over the cap = %v, want ErrTooManySealCalls", err)
	}
	if _, err := mgr.SealOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	flushRaw(t, mgr, clock.Now(), "b-0")
	if _, err := mgr.SealNow(gone, segments.SealWatch{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("a call after the seals ended = %v, want the context's error", err)
	}
}

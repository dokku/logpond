package segments_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

func wantLimit(t *testing.T, mgr *segments.Manager, id, want string) {
	t.Helper()
	c := segments.Conn(mgr, id)
	if c == nil {
		t.Fatalf("%s is not open", id)
	}
	if got := c.MemoryLimit(); got != want {
		t.Errorf("%s runs under %s, want %s", id, got, want)
	}
}

// failSeals makes every seal's export fail while the returned flag is
// set.
func failSeals(mgr *segments.Manager, during func()) *atomic.Bool {
	var fail atomic.Bool
	fail.Store(true)
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(string) error {
		if !fail.Load() {
			return nil
		}
		if during != nil {
			during()
		}
		return errors.New("export broke")
	}})
	return &fail
}

// #409: a failed seal on demand of the window that takes all ingest
// leaves it on its full limit, and once its window has closed a failed
// seal caps it.
func TestRestore_FailedSealOnDemand(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 5, 0))
	mgr, _, _ := newTestManager(t, clock)
	failSeals(mgr, nil)
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a")
	sealNow(t, mgr)
	wantLimit(t, mgr, windowID(14), "128MB")
	clock.Set(at(15, 5, 0))
	sealNow(t, mgr)
	wantLimit(t, mgr, windowID(14), "64MB")
}

// #409: events written during a seal that then fails go to a late
// segment. The window's own takes the writes again, on its full limit,
// and the late one is shrunk; it gets its limit back while it is the
// target again.
func TestRestore_LateSegmentBesideFailedSeal(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 5, 0))
	mgr, _, _ := newTestManager(t, clock)
	w := windowID(14)
	late := w + "-late-1"
	var during string
	failSeals(mgr, func() {
		if during == "" { // the window's own seal, which comes first
			flushRaw(t, mgr, clock.Now(), "b")
			segments.WaitForShrink(mgr)
			during = segments.Conn(mgr, late).MemoryLimit()
		}
	})
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a")
	sealNow(t, mgr)
	flushRaw(t, mgr, clock.Now(), "c")
	segments.WaitForShrink(mgr)
	wantLimit(t, mgr, w, "128MB")
	wantLimit(t, mgr, late, "64MB")
	if during != "64MB" {
		t.Errorf("the late segment ran under %s beside the seal, want the hold's 64MB", during)
	}
}

// #409: the clock goes back behind a late segment that a seal on demand
// made its window's target, and returns.
func TestRestore_LateSegmentAheadOfClock(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 5, 0))
	mgr, _, _ := newTestManager(t, clock)
	startSealLoop(t, mgr)
	late := windowID(14) + "-late-1"
	flushRaw(t, mgr, clock.Now(), "a")
	sealNow(t, mgr)
	flushRaw(t, mgr, clock.Now(), "b")
	wantLimit(t, mgr, late, "128MB")

	clock.Set(at(13, 50, 0))
	flushRaw(t, mgr, clock.Now(), "c")
	segments.WaitForShrink(mgr)
	wantLimit(t, mgr, late, "64MB")

	clock.Set(at(14, 10, 0))
	flushRaw(t, mgr, clock.Now(), "d")
	segments.WaitForShrink(mgr)
	wantLimit(t, mgr, late, "128MB")
	wantLimit(t, mgr, windowID(13), "64MB")
}

// #409: a window that closed and was shrunk, and that the clock goes
// back into before it seals, gets its full limit back.
func TestRestore_ClosedWindowReentered(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(13, 59, 59))
	mgr, _, _ := newTestManager(t, clock)
	flushRaw(t, mgr, clock.Now(), "a")
	clock.Set(at(14, 0, 0))
	flushRaw(t, mgr, clock.Now(), "b")
	segments.WaitForShrink(mgr)
	wantLimit(t, mgr, windowID(13), "64MB")
	clock.Set(at(13, 59, 59))
	flushRaw(t, mgr, clock.Now(), "c")
	segments.WaitForShrink(mgr)
	wantLimit(t, mgr, windowID(13), "128MB")
	wantLimit(t, mgr, windowID(14), "64MB")
}

// #409: a restore in progress when a seal of the segment starts ends
// before the seal sets its own limit. 13:00 is the oldest open segment,
// so its seal is the first and nothing else waits for the restore.
func TestRestore_SealWaitsForRestore(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(13, 59, 59))
	mgr, _, _ := newTestManager(t, clock)
	w13 := windowID(13)
	flushRaw(t, mgr, clock.Now(), "a")
	clock.Set(at(14, 0, 0))
	flushRaw(t, mgr, clock.Now(), "b")
	segments.WaitForShrink(mgr)
	wantLimit(t, mgr, w13, "64MB")

	restoring, release := make(chan struct{}), make(chan struct{})
	segments.SetTestHooks(mgr, segments.TestHooks{BeforeRestore: func(id string) {
		if id == w13 {
			close(restoring)
			<-release
		}
	}})
	var limit string
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(id string) error {
		if id == w13 {
			// Long enough for a restore the seal did not wait for.
			<-release
			time.Sleep(200 * time.Millisecond)
			limit = segments.SealingConn(mgr, id).MemoryLimit()
		}
		return nil
	}})
	clock.Set(at(13, 59, 59))
	flushed := make(chan error, 1)
	go func() {
		flushed <- mgr.Flush(context.Background(), []ingest.Event{raceEvent(at(13, 59, 59), "c")})
	}()
	waitFor(t, restoring, "the restore")
	startSealLoop(t, mgr)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = mgr.SealNow(context.Background(), segments.SealWatch{})
	}()
	time.Sleep(300 * time.Millisecond)
	close(release)
	waitFor(t, done, "the seals")
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
	if limit != "64MB" {
		t.Errorf("the seal ran under %q, want 64MB", limit)
	}
}

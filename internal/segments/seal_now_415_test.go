package segments_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/segments"
)

func trySealNow(mgr *segments.Manager) ([]segments.SealResult, error) { return trySealNowAs(mgr, "") }

func trySealNowAs(mgr *segments.Manager, caller string) ([]segments.SealResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return mgr.SealNow(ctx, segments.SealWatch{Caller: caller})
}

// #415: calls whose seals keep failing are refused after a while, with
// the time until the next one is let in. Once the cause is fixed that
// one seals, and a call that seals costs nothing.
func TestSealNow_BudgetForFailures(t *testing.T) {
	clock, wall := &fakeClock{}, &fakeClock{}
	clock.Set(at(14, 30, 0))
	wall.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	segments.SetSealBudgetClock(mgr, wall.Now)
	var broken atomic.Bool
	broken.Store(true)
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(string) error {
		if broken.Load() {
			return errors.New("export broke")
		}
		return nil
	}})
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a")
	for i := range segments.SealBudgetMax {
		if res, err := trySealNow(mgr); err != nil || res[0].Status != segments.SealStatusFailed {
			t.Fatalf("failing call %d = %+v, %v", i, res, err)
		}
	}
	wall.Set(wall.Now().Add(10 * time.Second))
	var spent *segments.SealBudgetError
	if _, err := trySealNow(mgr); !errors.As(err, &spent) || spent.RetryAfter != segments.SealBudgetEvery-10*time.Second {
		t.Fatalf("a call after %d failures = %v, want it refused for %s", segments.SealBudgetMax, err, segments.SealBudgetEvery-10*time.Second)
	}

	broken.Store(false)
	wall.Set(wall.Now().Add(spent.RetryAfter))
	for i := range 3 {
		if res, err := trySealNow(mgr); err != nil || res[0].Status != segments.SealStatusSealed {
			t.Fatalf("call %d after the fix = %+v, %v; want it to seal", i, res, err)
		}
		flushRaw(t, mgr, clock.Now(), "b")
	}
}

// #415: calls that find nothing to seal are limited the same way, and
// the budget is whole again after a quiet time.
func TestSealNow_BudgetForNothingOpen(t *testing.T) {
	clock, wall := &fakeClock{}, &fakeClock{}
	clock.Set(at(14, 30, 0))
	wall.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	segments.SetSealBudgetClock(mgr, wall.Now)
	for range 2 {
		for i := range segments.SealBudgetMax {
			if res, err := trySealNow(mgr); err != nil || len(res) != 0 {
				t.Fatalf("call %d with nothing open = %+v, %v", i, res, err)
			}
		}
		var spent *segments.SealBudgetError
		if _, err := trySealNow(mgr); !errors.As(err, &spent) {
			t.Fatalf("one more call = %v, want it refused", err)
		}
		wall.Set(wall.Now().Add(time.Hour))
	}
}

// #415: a call that joins a seal about to end is told that it was
// accepted before it is told the outcome.
func TestSealNow_AcceptedBeforeEnded(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	ready, release, sealed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	segments.SetSealingHooks(mgr, segments.SealingHooks{
		SealReady:    func(string) { close(ready); <-release },
		BeforeRetire: func(string) { close(sealed) },
	})
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a")
	go func() { _, _ = trySealNow(mgr) }()
	waitFor(t, ready, "the seal to start")

	var mu sync.Mutex
	var order []string
	add := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
	_, err := mgr.SealNow(context.Background(), segments.SealWatch{
		Accepted: func([]string) {
			// The seal it joined ends while this runs.
			close(release)
			<-sealed
			time.Sleep(200 * time.Millisecond)
			add("accepted")
		},
		Ended: func([]segments.SealResult, error) { add("ended") },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != "accepted" {
		t.Errorf("told %v, want accepted then ended", order)
	}
}

// #415: a leftover whose job stays queued is reported as failed, but a
// call that sealed what it waited for costs nothing all the same.
func TestSealNow_BudgetIgnoresLeftovers(t *testing.T) {
	clock, wall := &fakeClock{}, &fakeClock{}
	clock.Set(at(14, 30, 0))
	wall.Set(at(14, 30, 0))
	mgr, _, dir := newTestManager(t, clock)
	segments.SetSealBudgetClock(mgr, wall.Now)
	leftover := windowID(13) + "-late-1"
	// The job fails at once, which keeps it
	// queued, with its back-off on a clock that stands still.
	segments.SetDiskHooks(mgr, segments.DiskHooks{GetSegment: func(id string) error {
		if id == leftover {
			return errors.New("read broke")
		}
		return nil
	}})
	path := plantReserved(t, mgr, dir, windowID(13), leftover)
	startSealLoop(t, mgr)
	for i := range segments.SealBudgetMax + 4 {
		flushRaw(t, mgr, clock.Now(), "a")
		res, err := trySealNow(mgr)
		if err != nil || len(res) != 2 || res[0].ID != leftover || res[0].Status != segments.SealStatusFailed ||
			res[1].Status != segments.SealStatusSealed {
			t.Fatalf("call %d = %+v, %v; want %s failed and the open segment sealed", i, res, err, leftover)
		}
	}
	if _, err := os.Stat(path); err != nil {
		t.Errorf("the leftover file: %v", err)
	}
	// Calls that only report the leftover seal nothing, and count.
	for i := range segments.SealBudgetMax {
		if _, err := trySealNow(mgr); err != nil {
			t.Fatalf("call %d with only a leftover: %v", i, err)
		}
	}
	var spent *segments.SealBudgetError
	if _, err := trySealNow(mgr); !errors.As(err, &spent) {
		t.Fatalf("one more call = %v, want it refused", err)
	}
}

// plantReserved queues the seal of an unreadable reserved late file.
func plantReserved(t *testing.T, mgr *segments.Manager, dir, window, lid string) string {
	t.Helper()
	path := filepath.Join(dir, "segments", "active", lid+".duckdb.b")
	if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	segments.EnqueueSealReserved(mgr, window, lid, path)
	return path
}

// #415: a caller that used its budget up does not keep another out.
// Callers past the ones tracked share one budget, so any number of them
// is bounded, and a place is free again once its budget is whole.
func TestSealNow_BudgetPerCaller(t *testing.T) {
	clock, wall := &fakeClock{}, &fakeClock{}
	clock.Set(at(14, 30, 0))
	wall.Set(at(14, 30, 0))
	mgr, _, _ := newTestManager(t, clock)
	segments.SetSealBudgetClock(mgr, wall.Now)
	spend := func(caller string) (n int) {
		t.Helper()
		for ; n < 1000; n++ {
			var spent *segments.SealBudgetError
			if _, err := trySealNowAs(mgr, caller); errors.As(err, &spent) {
				return n
			} else if err != nil {
				t.Fatal(err)
			}
		}
		return n
	}
	if n := spend("loop"); n != segments.SealBudgetMax {
		t.Fatalf("one caller got %d calls, want %d", n, segments.SealBudgetMax)
	}
	if _, err := trySealNowAs(mgr, "admin"); err != nil {
		t.Fatalf("another caller = %v, want it let in", err)
	}
	// "loop" and "admin" hold two places.
	total := 0
	for i := range 200 {
		total += spend(fmt.Sprintf("address-%d", i))
	}
	if want := (segments.SealBudgetCallers - 2 + 1) * segments.SealBudgetMax; total != want {
		t.Errorf("200 more callers got %d calls, want %d", total, want)
	}
	if n := spend("admin"); n != segments.SealBudgetMax-1 {
		t.Errorf("a tracked caller had %d calls left, want %d", n, segments.SealBudgetMax-1)
	}
	wall.Set(wall.Now().Add(segments.SealBudgetEvery * segments.SealBudgetMax))
	if n := spend("new"); n != segments.SealBudgetMax {
		t.Errorf("a new caller after a quiet time got %d calls, want %d", n, segments.SealBudgetMax)
	}
}

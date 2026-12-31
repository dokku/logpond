package segments_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

type sealObservation struct {
	ok       bool
	duration time.Duration
}

type recordingSealObserver struct {
	mu  sync.Mutex
	obs []sealObservation
}

func (r *recordingSealObserver) ObserveSeal(ok bool, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.obs = append(r.obs, sealObservation{ok: ok, duration: d})
}

func (r *recordingSealObserver) all() []sealObservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sealObservation(nil), r.obs...)
}

func newObservedManager(t *testing.T, clock *fakeClock, obs segments.SealObserver) (*segments.Manager, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{
		DataDir:      dir,
		Window:       time.Hour,
		SealGrace:    time.Second,
		MemoryLimit:  "128MB",
		Catalog:      cat,
		Now:          clock.Now,
		SealObserver: obs,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr, dir
}

func flushOne(t *testing.T, mgr *segments.Manager, ts time.Time) {
	t.Helper()
	if err := mgr.Flush(context.Background(), []ingest.Event{{
		Timestamp: ts, Source: "default", Level: "info", Rest: "{}",
	}}); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

func TestManager_SealObserverRecordsSuccess(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	obs := &recordingSealObserver{}
	mgr, _ := newObservedManager(t, clock, obs)
	flushOne(t, mgr, clock.Now())

	// Nothing is sealable yet, so nothing is observed.
	if _, err := mgr.SealOnce(context.Background()); err != nil {
		t.Fatalf("early seal: %v", err)
	}
	if got := obs.all(); len(got) != 0 {
		t.Fatalf("observations before the window closed = %v, want none", got)
	}

	clock.Set(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(context.Background()); err != nil {
		t.Fatalf("seal: %v", err)
	}
	got := obs.all()
	if len(got) != 1 {
		t.Fatalf("observations = %v, want 1", got)
	}
	if !got[0].ok {
		t.Errorf("ok = false, want true")
	}
	if got[0].duration <= 0 {
		t.Errorf("duration = %v, want > 0", got[0].duration)
	}
}

func TestManager_SealObserverRecordsFailure(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	obs := &recordingSealObserver{}
	mgr, dir := newObservedManager(t, clock, obs)
	flushOne(t, mgr, clock.Now())

	// Without the sealed directory the final rename fails.
	if err := os.RemoveAll(filepath.Join(dir, "segments", "sealed")); err != nil {
		t.Fatalf("remove sealed dir: %v", err)
	}
	clock.Set(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(context.Background()); err == nil {
		t.Fatalf("seal succeeded, want an error")
	}
	got := obs.all()
	if len(got) != 1 {
		t.Fatalf("observations = %v, want 1", got)
	}
	if got[0].ok {
		t.Errorf("ok = true, want false")
	}
}

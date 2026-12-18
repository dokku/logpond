package segments

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// clockManager is a manager whose clock the test moves, with a one
// second seal grace and opts applied on top.
func clockManager(t *testing.T, now *time.Time, mu *sync.Mutex, apply func(*Options)) *Manager {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	opts := Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB", Catalog: cat,
		Now: func() time.Time { mu.Lock(); defer mu.Unlock(); return *now }}
	if apply != nil {
		apply(&opts)
	}
	m, err := New(opts)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// TestSealExportOptions: a seal's copy threads are t_s whatever limit
// the seal runs under (#141): derived as 2 at 32KB and 100/s on 4 CPUs,
// with slices of L_s / 16 (#322), duckdb.seal_threads with 8MB slices
// when it is set, 1 at 8KB, and none without limits.
func TestSealExportOptions(t *testing.T) {
	r := limits.Derive(limits.Load{EventSize: 32768, Rate: 100}, limits.Overrides{}, limits.GoMem{}, limits.Host{CPUs: 4}, limits.PRD86)
	m, _ := limitsTestManager(t, r)
	if got := m.sealExportOptions(); got != (duckdb.SealExportOptions{CopyThreads: 2, ThreadedSliceBytes: r.Seal.Bytes / 16}) {
		t.Errorf("derived at 32KB: %+v, want 2 threads and slices of %d", got, r.Seal.Bytes/16)
	}
	r = limits.Derive(limits.Load{EventSize: 8192, Rate: 1000}, limits.Overrides{}, limits.GoMem{}, limits.Host{CPUs: 4}, limits.PRD86)
	m, _ = limitsTestManager(t, r)
	if got := m.sealExportOptions(); got != (duckdb.SealExportOptions{CopyThreads: 1}) {
		t.Errorf("derived at 8KB: %+v, want 1 thread", got)
	}
	r = limits.Derive(limits.Load{EventSize: 32768, Rate: 100}, limits.Overrides{SealThreads: 3}, limits.GoMem{}, limits.Host{CPUs: 4}, limits.PRD86)
	m, _ = limitsTestManager(t, r)
	if got := m.sealExportOptions(); got != (duckdb.SealExportOptions{CopyThreads: 3}) {
		t.Errorf("set to 3: %+v, want 3 threads and 8MB slices", got)
	}
	m.sealThreads, m.sealSliceBytes = 0, 0
	if got := m.sealExportOptions().CopyThreads; got != 0 {
		t.Errorf("no limits: %d threads, want 0", got)
	}
}

type copyObservation struct {
	threads  int
	fallback bool
}

type recordingCopyObserver struct {
	mu  sync.Mutex
	obs []copyObservation
}

func (r *recordingCopyObserver) ObserveSealCopy(threads int, fallback bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.obs = append(r.obs, copyObservation{threads, fallback})
}

// TestSealCopyThreadsObserved: a window's seal copies on the threads it
// is given and reports how its copy ran.
func TestSealCopyThreadsObserved(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	obs := &recordingCopyObserver{}
	m := clockManager(t, &now, &mu, func(o *Options) {
		o.SealThreads = 2
		o.SealCopyObserver = obs
	})
	holdTestFlush(t, m, now)
	mu.Lock()
	now = time.Date(2026, 5, 12, 14, 0, 5, 0, time.UTC)
	mu.Unlock()
	sealed, err := m.SealOnce(context.Background())
	if err != nil || len(sealed) != 1 {
		t.Fatalf("sealed %v, err %v", sealed, err)
	}
	if len(obs.obs) != 1 || obs.obs[0] != (copyObservation{2, false}) {
		t.Errorf("observed %v, want one copy on 2 threads", obs.obs)
	}
}

// TestSealBacklog: a closed window counts from its end plus the grace;
// a queued late seal counts once per window, from when it was queued,
// however long ago its window ended; a failed startup reopen counts
// from its window's end.
func TestSealBacklog(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	m := clockManager(t, &now, &mu, nil)
	set := func(t time.Time) {
		mu.Lock()
		defer mu.Unlock()
		now = t
	}
	check := func(at time.Time, wantN int, wantLag time.Duration) {
		t.Helper()
		if n, lag := m.SealBacklog(at); n != wantN || lag != wantLag {
			t.Errorf("at %s: %d pending, lag %s; want %d, %s", at.Format(time.TimeOnly), n, lag, wantN, wantLag)
		}
	}
	holdTestFlush(t, m, now)
	check(now, 0, 0)
	// Within the grace the window is not pending yet.
	check(time.Date(2026, 5, 12, 14, 0, 0, 500_000_000, time.UTC), 0, 0)
	at := time.Date(2026, 5, 12, 14, 0, 31, 0, time.UTC)
	check(at, 1, 30*time.Second)

	// A late seal of a window that ended hours ago, queued now: one more
	// pending, and no jump in the lag. Its reservation's seal job, of the
	// same window, does not count twice.
	set(at)
	m.enqueue(leftoverJob{kind: jobLateSeal, id: "202605120900"})
	m.enqueue(leftoverJob{kind: jobSealReserved, id: "202605120900", lid: "202605120900-late-1", path: "x"})
	m.enqueue(leftoverJob{kind: jobCopyCheck, id: "202605120800"})
	check(at, 2, 30*time.Second)
	// While a job runs it is off the queue and still counts.
	m.mu.Lock()
	j := m.queue[1]
	m.queue = []leftoverJob{m.queue[2]}
	m.running = &j
	m.mu.Unlock()
	check(at.Add(10*time.Second), 2, 40*time.Second)

	// A reopen that failed at startup counts from its window's end.
	m.mu.Lock()
	m.openPending["202605121200"] = true
	m.mu.Unlock()
	check(at, 3, time.Hour+30*time.Second)
}

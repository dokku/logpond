package retention

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
)

// #207: the retention policy is swapped on reload, every pass works
// from one snapshot, and RunLoop follows the new schedule.

var reloadNow = time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)

// seedSealed inserts n sealed segments of 1KB each, a day apart and
// sealed long before reloadNow, with a local file each. ids are
// "s0" (oldest) to "s<n-1>".
func seedSealed(t *testing.T, c *catalog.Catalog, n int) {
	t.Helper()
	dir := t.TempDir()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("s%d", i)
		path := filepath.Join(dir, id+".parquet")
		if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		start := reloadNow.Add(time.Duration(-10+i) * 24 * time.Hour)
		insertSegment(t, c, id, start, segOpts{localPath: path, sizeBytes: 1024})
	}
}

func segState(t *testing.T, c *catalog.Catalog, id string) string {
	t.Helper()
	s, err := c.GetSegment(context.Background(), id)
	if err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	return s.State
}

func TestSetPolicy_NextRunUsesNewMaxSize(t *testing.T) {
	c := openCatalog(t)
	seedSealed(t, c, 3)
	e, err := New(Options{Catalog: c, MaxSize: 10 << 30, Now: fixedNow(reloadNow), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := e.Run(ctx, false)
	if err != nil || len(res.Actions) != 0 {
		t.Fatalf("before reload: %d actions, err %v; want none", len(res.Actions), err)
	}

	e.SetPolicy(Policy{MaxSize: 2048})
	res, err = e.Run(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Actions) != 1 || res.Actions[0].SegmentID != "s0" || !res.Actions[0].Executed {
		t.Fatalf("after lowering max_size: %+v; want s0 deleted", res.Actions)
	}
	if got := segState(t, c, "s0"); got != catalog.StateLost {
		t.Fatalf("s0 state = %s, want lost", got)
	}

	e.SetPolicy(Policy{MaxSize: 10 << 30})
	res, err = e.Run(ctx, false)
	if err != nil || len(res.Actions) != 0 {
		t.Fatalf("after raising max_size: %d actions, err %v; want none", len(res.Actions), err)
	}
}

func TestSetPolicy_ArchiveBeforeDeleteToggles(t *testing.T) {
	c := openCatalog(t)
	seedSealed(t, c, 2)
	e, err := New(Options{
		Catalog: c, MaxSize: 1024, ArchiveBeforeDelete: true, BackendActive: true,
		Backend: &fakeBackend{}, Now: fixedNow(reloadNow), Logger: silentLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := e.Plan(ctx)
	if err != nil || len(res.Actions) != 1 || res.Actions[0].Action != ActionArchiveThenDelete {
		t.Fatalf("archive_before_delete on: %+v, err %v", res.Actions, err)
	}
	e.SetPolicy(Policy{MaxSize: 1024, ArchiveBeforeDelete: false})
	res, err = e.Plan(ctx)
	if err != nil || len(res.Actions) != 1 || res.Actions[0].Action != ActionDelete {
		t.Fatalf("archive_before_delete off: %+v, err %v", res.Actions, err)
	}
}

// gateBackend blocks its first Archive call until release is closed.
type gateBackend struct {
	fakeBackend
	mu      sync.Mutex
	n       int
	started chan struct{}
	release chan struct{}
}

func newGateBackend() *gateBackend {
	return &gateBackend{started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gateBackend) Archive(ctx context.Context, ref archive.SegmentRef) (archive.ArchiveResult, error) {
	g.mu.Lock()
	g.n++
	first := g.n == 1
	g.mu.Unlock()
	if first {
		close(g.started)
		<-g.release
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fakeBackend.Archive(ctx, ref)
}

func (g *gateBackend) archived() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.calls...)
}

func TestRun_KeepsItsSnapshotAcrossReload(t *testing.T) {
	c := openCatalog(t)
	seedSealed(t, c, 3)
	first := newGateBackend()
	second := &fakeBackend{}
	live := archive.NewLive(first)
	e, err := New(Options{
		Catalog: c, MaxSize: 1024, ArchiveBeforeDelete: true, BackendActive: true,
		Backend: live, Now: fixedNow(reloadNow), Logger: silentLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	done := make(chan Result)
	go func() {
		res, err := e.Run(ctx, false)
		if err != nil {
			t.Error(err)
		}
		done <- res
	}()
	<-first.started
	e.SetPolicy(Policy{MaxSize: 10 << 30, ArchiveBeforeDelete: false})
	live.Store(second)
	close(first.release)
	res := <-done

	if len(res.Actions) != 2 {
		t.Fatalf("running pass: %d actions, want 2 (old max_size)", len(res.Actions))
	}
	for _, a := range res.Actions {
		if a.Action != ActionArchiveThenDelete || !a.Executed {
			t.Fatalf("running pass action %+v; want archive_then_delete executed", a)
		}
	}
	if got := first.archived(); len(got) != 2 {
		t.Fatalf("first backend archived %v, want both", got)
	}
	if len(second.calls) != 0 {
		t.Fatalf("second backend archived %v during the old pass", second.calls)
	}
	res, err = e.Run(ctx, false)
	if err != nil || len(res.Actions) != 0 {
		t.Fatalf("next pass: %+v, err %v; want none under the new policy", res.Actions, err)
	}
}

// passRecorder counts scheduled passes and records when each started.
type passRecorder struct {
	mu    sync.Mutex
	times []time.Time
	ch    chan struct{}
}

func recordPasses(e *Evaluator) *passRecorder {
	r := &passRecorder{ch: make(chan struct{}, 100)}
	e.onScheduledPass = func() {
		r.mu.Lock()
		r.times = append(r.times, time.Now())
		r.mu.Unlock()
		r.ch <- struct{}{}
	}
	return r
}

func (r *passRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.times)
}

func (r *passRecorder) at(i int) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.times[i]
}

func (r *passRecorder) wait(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case <-r.ch:
	case <-time.After(within):
		t.Fatalf("no scheduled pass within %s", within)
	}
}

func startLoop(t *testing.T, e *Evaluator) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		e.RunLoop(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestRunLoop_StartsAndPausesWithPolicy(t *testing.T) {
	c := openCatalog(t)
	seedSealed(t, c, 2)
	e, err := New(Options{Catalog: c, EvaluationInterval: 20 * time.Millisecond, Now: fixedNow(reloadNow), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	rec := recordPasses(e)
	startLoop(t, e)

	time.Sleep(100 * time.Millisecond)
	if n := rec.count(); n != 0 {
		t.Fatalf("%d passes with no policy, want 0", n)
	}

	e.SetPolicy(Policy{MaxSize: 1024, Interval: 20 * time.Millisecond})
	deadline := time.Now().Add(5 * time.Second)
	for segState(t, c, "s0") != catalog.StateLost {
		if time.Now().After(deadline) {
			t.Fatal("policy set by reload never deleted s0")
		}
		time.Sleep(10 * time.Millisecond)
	}

	e.SetPolicy(Policy{Interval: 20 * time.Millisecond})
	time.Sleep(50 * time.Millisecond)
	n := rec.count()
	time.Sleep(150 * time.Millisecond)
	if got := rec.count(); got != n {
		t.Fatalf("passes went from %d to %d after the policy was cleared", n, got)
	}
}

func TestRunLoop_ShorterIntervalAppliesPromptly(t *testing.T) {
	c := openCatalog(t)
	e, err := New(Options{Catalog: c, MaxSize: 1 << 30, EvaluationInterval: time.Hour, Now: fixedNow(reloadNow), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	rec := recordPasses(e)
	startLoop(t, e)
	time.Sleep(20 * time.Millisecond)
	e.SetPolicy(Policy{MaxSize: 1 << 30, Interval: 20 * time.Millisecond})
	rec.wait(t, time.Second)
}

// loopWithGate starts a loop whose first scheduled pass blocks in the
// archive backend until the gate is released.
func loopWithGate(t *testing.T, interval time.Duration) (*Evaluator, *passRecorder, *gateBackend) {
	t.Helper()
	c := openCatalog(t)
	seedSealed(t, c, 3)
	gate := newGateBackend()
	e, err := New(Options{
		Catalog: c, MaxSize: 1024, ArchiveBeforeDelete: true, BackendActive: true, Backend: gate,
		EvaluationInterval: interval, Now: fixedNow(reloadNow), Logger: silentLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := recordPasses(e)
	startLoop(t, e)
	rec.wait(t, 2*time.Second)
	<-gate.started
	return e, rec, gate
}

func TestRunLoop_PassOutlastingNewIntervalRunsNextAtOnce(t *testing.T) {
	e, rec, gate := loopWithGate(t, 20*time.Millisecond)
	e.SetPolicy(Policy{MaxSize: 1024, ArchiveBeforeDelete: true, Interval: 100 * time.Millisecond})
	time.Sleep(300 * time.Millisecond)
	released := time.Now()
	close(gate.release)
	rec.wait(t, 2*time.Second)
	if d := rec.at(1).Sub(released); d > 250*time.Millisecond {
		t.Fatalf("next pass %s after the long pass ended; want at once (the new interval had passed)", d)
	}
	rec.wait(t, 2*time.Second)
	if d := rec.at(2).Sub(rec.at(1)); d < 80*time.Millisecond {
		t.Fatalf("pass after that came %s later; want about the 100ms interval", d)
	}
}

func TestRunLoop_ShortPassKeepsScheduleFromReload(t *testing.T) {
	e, rec, gate := loopWithGate(t, 20*time.Millisecond)
	changed := time.Now()
	e.SetPolicy(Policy{MaxSize: 1024, ArchiveBeforeDelete: true, Interval: time.Second})
	time.Sleep(300 * time.Millisecond)
	close(gate.release)
	rec.wait(t, 3*time.Second)
	d := rec.at(1).Sub(changed)
	if d < 950*time.Millisecond || d >= 1500*time.Millisecond {
		t.Fatalf("next pass %s after the reload; want about 1s (not 1s after the pass ended)", d)
	}
}

func TestSetPolicy_SameEffectiveIntervalDoesNotReschedule(t *testing.T) {
	c := openCatalog(t)
	e, err := New(Options{Catalog: c, MaxSize: 1024, Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	before := e.state.Load().changedAt
	e.SetPolicy(Policy{MaxSize: 2048, Interval: DefaultEvaluationInterval})
	e.SetPolicy(Policy{MaxSize: 4096})
	if len(e.wake) != 0 {
		t.Fatal("unchanged effective interval sent a wake")
	}
	if got := e.state.Load().changedAt; !got.Equal(before) {
		t.Fatalf("changedAt moved from %s to %s", before, got)
	}
	if got := e.Policy().Interval; got != DefaultEvaluationInterval {
		t.Fatalf("interval = %s, want the default", got)
	}
}

func TestEvaluator_ConcurrentPolicyAndRuns(t *testing.T) {
	c := openCatalog(t)
	seedSealed(t, c, 3)
	e, err := New(Options{Catalog: c, MaxSize: 10 << 30, Now: fixedNow(reloadNow), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(4)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				e.SetPolicy(Policy{MaxSize: 10 << 30, Interval: time.Duration(1+(i+j)%3) * time.Minute})
			}
		}(i)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = e.Policy()
				_ = e.Configured()
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if _, err := e.Plan(ctx); err != nil {
					t.Error(err)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if _, err := e.Run(ctx, false); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	if len(e.wake) != 1 {
		t.Fatal("interval changes left no wake pending")
	}
}

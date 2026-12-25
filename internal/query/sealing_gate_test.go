package query_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// The sealing-read gate on a real pool (#209 review S1): what the
// segment manager's reader statements and WAL replays take from
// memory_limits.sealed_reads.

const gateMiB = int64(1) << 20

func gateExec(t *testing.T, limit, spill int64) *query.Executor {
	t.Helper()
	exec := query.NewExecutor(nil, nil, nil)
	t.Cleanup(exec.Close)
	if err := exec.SetSealedReads(query.SealedReadOptions{
		Limit: limit, EventSize: 1024, MaxThreads: 4, Floor: limits.SealedReadFloor,
		TempDir: filepath.Join(t.TempDir(), "query-tmp"), SpillBytes: spill,
	}); err != nil {
		t.Fatal(err)
	}
	return exec
}

// A statement's spill share is S_spill in proportion to its grant; a
// replay's reserved spill comes out of it exactly, and releasing the
// reservation twice gives it back once.
func TestSealingGate_SpillShareAndReservation(t *testing.T) {
	ctx := context.Background()
	const L, S = 64 * gateMiB, 1024 * gateMiB
	exec := gateExec(t, L, S)
	g, err := exec.AcquireSealing(ctx, 16*gateMiB, 2)
	if err != nil {
		t.Fatal(err)
	}
	if g.Threads != 2 || g.Bytes != 32*gateMiB || g.SpillCap != S*32/64 {
		t.Fatalf("grant = %+v, want 2 threads, 32MiB, spill %d", g, S*32/64)
	}
	g.Release()
	g.Release()
	if n := exec.SealedPoolInUseForTest(); n != 0 {
		t.Fatalf("in use after a double release = %d", n)
	}
	whole := func() int64 {
		g, err := exec.AcquireSealing(ctx, L, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer g.Release()
		return g.SpillCap
	}
	if s := whole(); s != S {
		t.Fatalf("spill share of the whole pool = %d, want %d", s, S)
	}
	const n = 100 * gateMiB
	release := exec.ReserveSealingSpill(n)
	if s := whole(); s != S-n {
		t.Fatalf("spill share with %d reserved = %d, want %d", n, s, S-n)
	}
	release()
	release()
	if s := whole(); s != S {
		t.Fatalf("spill share after the reservation = %d, want %d", s, S)
	}
}

// A replay that does not fit beside the running grants, or with its
// headroom not in the pool at all, is refused at once and leaves the
// running grant alone; one that fits holds only its own bytes, the
// headroom back at once, and its release gives every byte back.
func TestSealingGate_Replay(t *testing.T) {
	ctx := context.Background()
	const L, S = 64 * gateMiB, 1024 * gateMiB
	exec := gateExec(t, L, S)
	running, err := exec.AcquireSealing(ctx, 16*gateMiB, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ bytes, headroom int64 }{
		{L - gateMiB, 16 * gateMiB},  // more than the pool
		{24 * gateMiB, 16 * gateMiB}, // more than is free
	} {
		start := time.Now()
		if _, ok := exec.AcquireSealingReplay(ctx, tc.bytes, tc.headroom); ok {
			t.Fatalf("replay of %d+%d granted beside %d", tc.bytes, tc.headroom, running.Bytes)
		}
		if d := time.Since(start); d > 200*time.Millisecond {
			t.Fatalf("refusing the replay took %s", d)
		}
	}
	if n := exec.SealedPoolInUseForTest(); n != running.Bytes {
		t.Fatalf("in use after refused replays = %d, want the running %d", n, running.Bytes)
	}
	running.Release()
	g, ok := exec.AcquireSealingReplay(ctx, 30*gateMiB, 16*gateMiB)
	if !ok {
		t.Fatal("a replay that fits was refused")
	}
	if n := exec.SealedPoolInUseForTest(); n != 30*gateMiB {
		t.Fatalf("in use during the replay = %d, want its 30MiB without the headroom", n)
	}
	if g.SpillCap != S {
		t.Fatalf("replay spill cap = %d, want %d", g.SpillCap, S)
	}
	release := exec.ReserveSealingSpill(200 * gateMiB)
	defer release()
	g2, ok := exec.AcquireSealingReplay(ctx, 8*gateMiB, 8*gateMiB)
	if !ok || g2.SpillCap != S-200*gateMiB {
		t.Fatalf("second replay = %+v, %v; want spill %d", g2, ok, S-200*gateMiB)
	}
	g2.Release()
	g.Release()
	g.Release()
	if n := exec.SealedPoolInUseForTest(); n != 0 {
		t.Fatalf("in use after the replays = %d", n)
	}
}

// execGate hands the executor's gate to the segment manager, as
// cmd/logpond does.
type execGate struct{ e *query.Executor }

func (g execGate) Acquire(ctx context.Context, b int64, t int) (segments.SealingGrant, error) {
	x, err := g.e.AcquireSealing(ctx, b, t)
	return segments.SealingGrant(x), err
}

func (g execGate) AcquireReplay(ctx context.Context, b, h int64) (segments.SealingGrant, bool) {
	x, ok := g.e.AcquireSealingReplay(ctx, b, h)
	return segments.SealingGrant(x), ok
}

func (g execGate) ReserveSpill(n int64) func() { return g.e.ReserveSealingSpill(n) }

// countingGate is execGate counting its statements' grants.
type countingGate struct {
	execGate
	grants atomic.Int64
}

func (g *countingGate) Acquire(ctx context.Context, b int64, t int) (segments.SealingGrant, error) {
	g.grants.Add(1)
	return g.execGate.Acquire(ctx, b, t)
}

// busyGate answers every reader statement ErrSealedReadsBusy.
type busyGate struct{ execGate }

func (busyGate) Acquire(context.Context, int64, int) (segments.SealingGrant, error) {
	return segments.SealingGrant{}, query.ErrSealedReadsBusy
}

// A busy pool's answer for a sealing hour comes back through the
// manager's wrap as ErrSealedReadsBusy, so the API answers 503
// sealed_reads_busy.
func TestSealing209_BusyThroughTheReader(t *testing.T) {
	fx, exec, _ := sealingFixture209(t)
	fx.mgr.SetSealingReads(busyGate{execGate{exec}})
	reached, release := holdSeal209(fx)
	defer release()
	done := startSeal209(fx)
	<-reached
	_, _, _, _, err := exec.Count(context.Background(), range209, 0)
	if !errors.Is(err, query.ErrSealedReadsBusy) {
		t.Fatalf("count on a busy pool = %v, want ErrSealedReadsBusy", err)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Facets and the fold on a sealing hour's reader, under real grants,
// answer what they answered on its writer before the seal.
func TestSealing209_FacetsAndFoldOnTheReader(t *testing.T) {
	ctx := context.Background()
	fx := newHourFixture(t, 0)
	for i := range 3 {
		fx.write(t, 13, 20, fmt.Sprintf("h13x%d", i), map[string]any{"k": fmt.Sprintf("v%d", i%2)})
	}
	fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	exec := query.NewExecutor(fx.cat, fx.mgr, nil)
	t.Cleanup(exec.Close)
	if err := exec.SetSealedReads(query.SealedReadOptions{
		Limit: 256 * gateMiB, EventSize: 2048, MaxThreads: 4, Floor: limits.SealedReadFloor,
		TempDir: filepath.Join(fx.dir, "query-tmp"),
	}); err != nil {
		t.Fatal(err)
	}
	gate := &countingGate{execGate: execGate{exec}}
	fx.mgr.SetSealingReads(gate)
	var mu sync.Mutex
	forms := map[string]int{}
	defer query.SetFacetStmtHookForTest(func(seg, form string) error {
		mu.Lock()
		forms[form]++
		mu.Unlock()
		return nil
	})()
	req := range209
	req.Search = "h13x1"
	req.Form, req.DisplayLimit, req.Limit = query.FormUI, 300, 10
	req.Facets = []query.FacetSpec{{Name: "k", Field: "attributes.k"}, {Name: "source", Field: "source"}}
	run := func(when string) (string, string) {
		mu.Lock()
		clear(forms)
		mu.Unlock()
		resp, err := exec.Run(ctx, req)
		if err != nil || len(resp.Unavailable) != 0 {
			t.Fatalf("%s: %v, unavailable %v", when, err, resp.Unavailable)
		}
		mu.Lock()
		defer mu.Unlock()
		if forms["fold"] == 0 {
			t.Fatalf("%s: no fold ran (forms %v)", when, forms)
		}
		var ids []string
		for _, ev := range resp.Events {
			ids = append(ids, ev.Message.String)
		}
		return fmt.Sprint(ids), fmt.Sprint(resp.Facets)
	}
	pageBefore, facetsBefore := run("before the seal")
	reached, release := holdSeal209(fx)
	defer release()
	done := startSeal209(fx)
	<-reached
	before := gate.grants.Load()
	pageDuring, facetsDuring := run("during the seal")
	if gate.grants.Load() == before {
		t.Fatal("no statement ran on the reader during the seal")
	}
	if pageDuring != pageBefore || facetsDuring != facetsBefore {
		t.Fatalf("during the seal:\n page %s\n facets %s\nbefore:\n page %s\n facets %s", pageDuring, facetsDuring, pageBefore, facetsBefore)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

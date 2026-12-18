package query

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// #173: the sealed-read pool never grants more than its limit, serves
// requests round-robin with each request's statements in order, lets a
// head that does not fit block later waiters, gives a first statement
// errPoolBusy after its wait, and returns a cancelled context's error.

const mib = int64(1) << 20

func TestGrantPool_NeverOverLimit(t *testing.T) {
	p := newGrantPool(256 * mib)
	var inUse, peak atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			q := &poolQueue{}
			for j := 0; j < 20; j++ {
				per := int64(16+i*8) * mib
				threads, err := p.acquire(context.Background(), q, per, per, 4, 0)
				if err != nil {
					t.Error(err)
					return
				}
				n := inUse.Add(int64(threads) * per)
				for {
					old := peak.Load()
					if n <= old || peak.CompareAndSwap(old, n) {
						break
					}
				}
				time.Sleep(time.Millisecond)
				inUse.Add(-int64(threads) * per)
				p.release(int64(threads) * per)
			}
		}(i)
	}
	wg.Wait()
	if peak.Load() > 256*mib {
		t.Errorf("peak grant %d over the pool", peak.Load())
	}
	if p.inUse() != 0 {
		t.Errorf("in use after all released: %d", p.inUse())
	}
}

// With less free than two threads' need, a statement runs on one thread
// at once instead of waiting (the one-thread fallback).
func TestGrantPool_OneThreadFallback(t *testing.T) {
	p := newGrantPool(100 * mib)
	held, err := p.acquire(context.Background(), &poolQueue{}, 50*mib, 50*mib, 1, 0)
	if err != nil || held != 1 {
		t.Fatal(held, err)
	}
	got, err := p.acquire(context.Background(), &poolQueue{}, 40*mib, 40*mib, 4, 0)
	if err != nil || got != 1 {
		t.Fatalf("threads = %d, %v; want 1 at once", got, err)
	}
}

// A first statement past its wait gives errPoolBusy only when more than
// busyQueueAhead requests are queued ahead of it in the ring (the user's
// decision after the droplet runs): a page alone, up to five requests,
// never does, however long its statements run.
func TestGrantPool_BusyAndCancel(t *testing.T) {
	defer func(d time.Duration) { busyRecheck = d }(busyRecheck)
	busyRecheck = 5 * time.Millisecond
	p := newGrantPool(64 * mib)
	if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 0); err != nil {
		t.Fatal(err)
	}
	// A page alone: four other requests wait beside it.
	var wg sync.WaitGroup
	for i := 0; i < busyQueueAhead; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 0); err != nil {
				t.Error(err)
				return
			}
			p.release(64 * mib)
		}()
	}
	waitWaiters(t, p, busyQueueAhead)
	got := make(chan error, 1)
	go func() {
		_, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 30*time.Millisecond)
		if err == nil {
			p.release(64 * mib)
		}
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("a page alone past its wait: %v, want to keep waiting", err)
	case <-time.After(150 * time.Millisecond):
	}
	p.release(64 * mib)
	if err := <-got; err != nil {
		t.Fatalf("a page alone: %v, want its grant", err)
	}
	wg.Wait()

	// Two pages: more than busyQueueAhead others wait, so a first
	// statement past its wait is busy.
	if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancelOthers := context.WithCancel(context.Background())
	for i := 0; i < busyQueueAhead+1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.acquire(ctx, &poolQueue{}, 64*mib, 64*mib, 1, 0); err == nil {
				p.release(64 * mib)
			}
		}()
	}
	waitWaiters(t, p, busyQueueAhead+1)
	start := time.Now()
	if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 30*time.Millisecond); !errors.Is(err, errPoolBusy) {
		t.Fatalf("first statement past its wait behind two pages: %v, want errPoolBusy", err)
	}
	if time.Since(start) < 30*time.Millisecond {
		t.Error("gave up before its wait")
	}
	cancelOthers()
	wg.Wait()

	ctx2, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := p.acquire(ctx2, &poolQueue{}, 64*mib, 64*mib, 1, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("later statement: %v, want its context's error", err)
	}
	p.release(64 * mib)
	if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 0); err != nil {
		t.Fatalf("after release: %v", err)
	}
}

// A statement on t threads is granted first + (t-1) × step: a 61MiB
// first thread and 36MiB further ones get two threads in 104MiB, where
// 61MiB a thread would get one.
func TestGrantPool_SteppedGrant(t *testing.T) {
	p := newGrantPool(104 * mib)
	got, err := p.acquire(context.Background(), &poolQueue{}, 61*mib, 36*mib, 4, 0)
	if err != nil || got != 2 {
		t.Fatalf("threads = %d, %v; want 2", got, err)
	}
	if p.inUse() != 97*mib {
		t.Errorf("in use %d, want 97MiB", p.inUse()>>20)
	}
}

// A large head statement is served before later small ones, and two
// requests' statements alternate.
func TestGrantPool_Order(t *testing.T) {
	p := newGrantPool(100 * mib)
	if _, err := p.acquire(context.Background(), &poolQueue{}, 60*mib, 60*mib, 1, 0); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var order []string
	run := func(name string, q *poolQueue, per int64, started chan<- struct{}) {
		if started != nil {
			close(started)
		}
		if _, err := p.acquire(context.Background(), q, per, per, 1, 0); err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		order = append(order, name)
		mu.Unlock()
	}
	// big needs 100MiB: it waits for the held 60MiB. small, later, would
	// fit the 40MiB free but waits behind it.
	big := make(chan struct{})
	done := make(chan struct{}, 2)
	go func() { run("big", &poolQueue{}, 100*mib, big); done <- struct{}{} }()
	<-big
	waitWaiters(t, p, 1)
	go func() { run("small", &poolQueue{}, 10*mib, nil); done <- struct{}{} }()
	waitWaiters(t, p, 2)
	mu.Lock()
	if len(order) != 0 {
		t.Fatalf("served before the head: %v", order)
	}
	mu.Unlock()
	p.release(60 * mib)
	<-done
	mu.Lock()
	if len(order) != 1 || order[0] != "big" {
		t.Fatalf("order %v, want big first", order)
	}
	mu.Unlock()
	p.release(100 * mib)
	<-done
	p.release(10 * mib) // small's grant

	// Two requests, each with three statements needing the whole pool,
	// queued while the pool is held: they alternate.
	if _, err := p.acquire(context.Background(), &poolQueue{}, 100*mib, 100*mib, 1, 0); err != nil {
		t.Fatal(err)
	}
	order = nil
	a, b := &poolQueue{}, &poolQueue{}
	var wg sync.WaitGroup
	enqueue := func(name string, q *poolQueue, want int) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.acquire(context.Background(), q, 100*mib, 100*mib, 1, 0); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			p.release(100 * mib)
		}()
		waitWaiters(t, p, want)
	}
	enqueue("a", a, 1)
	enqueue("a", a, 2)
	enqueue("a", a, 3)
	enqueue("b", b, 4)
	enqueue("b", b, 5)
	enqueue("b", b, 6)
	p.release(100 * mib)
	wg.Wait()
	// The goroutines of one request race for their own queue's turns,
	// so only the alternation between requests is checked.
	for i := 1; i < len(order); i++ {
		if order[i] == order[i-1] {
			t.Fatalf("order %v: requests do not alternate", order)
		}
	}
}

// waitWaiters waits until the pool has n statements waiting.
func waitWaiters(t *testing.T, p *grantPool, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		got := 0
		for _, q := range p.ring {
			got += len(q.waiters)
		}
		p.mu.Unlock()
		if got >= n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("waiters never reached %d", n)
}

// The cut keeps the facetMaxCandidates best scores; ties go by text.
func TestFacetCandidates_Cut(t *testing.T) {
	var passes []phaseA
	for s := 0; s < 30; s++ {
		p := phaseA{rows: 1000}
		for r := 0; r < 200; r++ {
			p.top = append(p.top, string(rune('a'+s%26))+string(rune('A'+s/26))+"-"+string(rune('0'+r/100))+string(rune('0'+r/10%10))+string(rune('0'+r%10)))
		}
		passes = append(passes, p)
	}
	got := facetCandidates(passes, 200)
	if len(got) != facetMaxCandidates {
		t.Fatalf("kept %d, want %d", len(got), facetMaxCandidates)
	}
	if facetK(50) != 200 || facetK(1000) != 1001 || facetK(5000) != 1001 {
		t.Errorf("K = %d %d %d", facetK(50), facetK(1000), facetK(5000))
	}
}

// R2-1 (#173 review round 2): the busy rule counts only the requests
// served before a waiter. The oldest waiter, past its cap with six newer
// requests behind it, keeps waiting; the newest, past its cap with more
// than busyQueueAhead ahead of it, is busy.
func TestGrantPool_BusyCountsOnlyAhead(t *testing.T) {
	defer func(d time.Duration) { busyRecheck = d }(busyRecheck)
	busyRecheck = 5 * time.Millisecond
	p := newGrantPool(64 * mib)
	if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 0); err != nil {
		t.Fatal(err)
	}
	oldest := make(chan error, 1)
	go func() {
		_, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 20*time.Millisecond)
		if err == nil {
			p.release(64 * mib)
		}
		oldest <- err
	}()
	waitWaiters(t, p, 1)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < busyQueueAhead+1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.acquire(ctx, &poolQueue{}, 64*mib, 64*mib, 1, 0); err == nil {
				p.release(64 * mib)
			}
		}()
	}
	waitWaiters(t, p, busyQueueAhead+2)
	// The newest: the oldest and five more ahead of it.
	if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 20*time.Millisecond); !errors.Is(err, errPoolBusy) {
		t.Fatalf("newest past its wait: %v, want errPoolBusy", err)
	}
	select {
	case err := <-oldest:
		t.Fatalf("oldest past its wait with only newer requests behind it: %v, want to keep waiting", err)
	case <-time.After(100 * time.Millisecond):
	}
	p.release(64 * mib)
	if err := <-oldest; err != nil {
		t.Fatalf("oldest: %v, want its grant", err)
	}
	cancel()
	wg.Wait()
}

// R2-2: a statement whose one-thread grant is more than its first
// thread's share of a multi-thread grant (a full-row search) gets the
// whole one-thread figure when the pool holds one thread only.
func TestGrantPool_OneThreadShape(t *testing.T) {
	p := newGrantPool(1023 * mib)
	if got, err := p.acquireShape(context.Background(), &poolQueue{}, 656*mib, 560*mib, 463*mib, 4, 0); err != nil || got != 2 || p.inUse() != 1023*mib {
		t.Fatalf("whole pool: %d threads, %dMiB in use, %v; want 2 and 1023MiB", got, p.inUse()>>20, err)
	}
	p.release(1023 * mib)
	if _, err := p.acquire(context.Background(), &poolQueue{}, 323*mib, 323*mib, 1, 0); err != nil {
		t.Fatal(err)
	}
	// 700MiB free: two threads (1023MiB) do not fit, one thread gets 656.
	if got, err := p.acquireShape(context.Background(), &poolQueue{}, 656*mib, 560*mib, 463*mib, 4, 0); err != nil || got != 1 || p.inUse() != (323+656)*mib {
		t.Fatalf("700MiB free: %d threads, %dMiB in use, %v; want 1 and 979MiB", got, p.inUse()>>20, err)
	}
}

// R3-3: "ahead" wraps around the ring. A request whose first statement
// was just served keeps its place at the front of the ring while the
// ring's next moves past it, so its second statement has every other
// request ahead of it, and past its cap with six of them it is busy.
func TestGrantPool_BusyAheadWraps(t *testing.T) {
	defer func(d time.Duration) { busyRecheck = d }(busyRecheck)
	busyRecheck = 5 * time.Millisecond
	p := newGrantPool(64 * mib)
	if _, err := p.acquire(context.Background(), &poolQueue{}, 64*mib, 64*mib, 1, 0); err != nil {
		t.Fatal(err)
	}
	q := &poolQueue{}
	firstGranted := make(chan error, 1)
	go func() {
		_, err := p.acquire(context.Background(), q, 64*mib, 64*mib, 1, 0)
		firstGranted <- err
	}()
	waitWaiters(t, p, 1)
	second := make(chan error, 1)
	go func() {
		_, err := p.acquire(context.Background(), q, 64*mib, 64*mib, 1, 20*time.Millisecond)
		if err == nil {
			p.release(64 * mib)
		}
		second <- err
	}()
	waitWaiters(t, p, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < busyQueueAhead+2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.acquire(ctx, &poolQueue{}, 64*mib, 64*mib, 1, 0); err == nil {
				p.release(64 * mib)
			}
		}()
	}
	waitWaiters(t, p, busyQueueAhead+4)
	// The holder's release serves q's first statement; next moves past q.
	p.release(64 * mib)
	if err := <-firstGranted; err != nil {
		t.Fatal(err)
	}
	if err := <-second; !errors.Is(err, errPoolBusy) {
		t.Fatalf("second statement with six requests ahead after the wrap: %v, want errPoolBusy", err)
	}
	cancel()
	p.release(64 * mib)
	wg.Wait()
}

// R3-2: a statement's grant on two threads or more is never less than
// its one-thread grant.
func TestGrantPool_MultiThreadNotUnderOne(t *testing.T) {
	p := newGrantPool(1023 * mib)
	got, err := p.acquireShape(context.Background(), &poolQueue{}, 656*mib, 300*mib, 100*mib, 4, 0)
	if err != nil || got != 4 || p.inUse() != 656*mib {
		t.Fatalf("%d threads, %dMiB in use, %v; want 4 threads on 656MiB", got, p.inUse()>>20, err)
	}
	if b := (poolShape{one: 656 * mib, first: 300 * mib, step: 100 * mib}).bytes(2); b != 656*mib {
		t.Errorf("2 threads: %dMiB, want the one-thread 656MiB", b>>20)
	}
}

// #359: a shape with a peak takes and gives back its peaked bytes, on
// the threads the peak leaves room for, under the package's strict
// pool check.
func TestGrantPool_PeakShape(t *testing.T) {
	s := poolShape{one: 464 * mib, first: 464 * mib, step: 464 * mib, threads: 2, peak: 560 * mib}
	if b := s.bytes(1); b != 560*mib {
		t.Fatalf("1 thread: %dMiB, want the 560MiB peak", b>>20)
	}
	if b := s.bytes(2); b != 1008*mib {
		t.Fatalf("2 threads: %dMiB, want 560 + 448MiB", b>>20)
	}
	// 1,000MiB free: one thread at the peak, not two at 928MiB.
	if got := fitThreads(s, 1000*mib); got != 1 {
		t.Errorf("1,000MiB free: %d threads, want 1", got)
	}
	// Under the peak: none, though n fits.
	if got := fitThreads(s, 500*mib); got != 0 {
		t.Errorf("500MiB free: %d threads, want 0", got)
	}
	p := newGrantPool(1024 * mib)
	q := &poolQueue{}
	got, _, err := p.acquireWith(context.Background(), q, s, acquireOpts{})
	if err != nil || got != 2 || p.inUse() != 1008*mib {
		t.Fatalf("%d threads, %dMiB in use, %v; want 2 threads on 1,008MiB", got, p.inUse()>>20, err)
	}
	p.release(s.bytes(got))
	if p.inUse() != 0 {
		t.Errorf("%dMiB in use after release", p.inUse()>>20)
	}
}

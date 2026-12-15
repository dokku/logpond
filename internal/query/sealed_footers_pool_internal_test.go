package query

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMain runs every test of the package with the pool's strict check
// on (#304): a release that would leave free above limit - held -
// reserved, a double release the clamp would hide, panics.
func TestMain(m *testing.M) {
	poolStrict = func(free, bytes, held, reserved, limit int64) {
		panic(fmt.Sprintf("sealed-read pool: release of %d with free %d, held %d, reserved %d over limit %d", bytes, free, held, reserved, limit))
	}
	os.Exit(m.Run())
}

// fakeOwner is a reservation's owner for the pool's own tests: idle
// unless running, and giving back by releasing at once unless skip.
type fakeOwner struct {
	p       *grantPool
	running atomic.Bool
	wanted  atomic.Bool
	calls   atomic.Int32
	skip    bool
}

func (o *fakeOwner) reclaimable() bool { return !o.running.Load() && !o.wanted.Load() }

func (o *fakeOwner) giveBack(r *poolReservation, gen uint64) {
	o.calls.Add(1)
	if o.skip {
		// It started a statement: skipped, and no longer idle.
		o.running.Store(true)
		o.p.giveBackSkipped(r)
		return
	}
	o.p.unreserve(r)
}

// waitingForTest reports a waiting statement.
func (p *grantPool) waitingForTest() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, q := range p.ring {
		if len(q.waiters) > 0 {
			return true
		}
	}
	return false
}

// reserveFor gives r bytes of the pool: a grant moved into it.
func reserveFor(t *testing.T, p *grantPool, r *poolReservation, bytes int64) {
	t.Helper()
	q := &poolQueue{}
	if _, err := p.acquireShape(context.Background(), q, bytes, bytes, 0, 1, 0); err != nil {
		t.Fatal(err)
	}
	p.reserve(r, bytes, 1)
}

// checkInvariant checks free + granted + held + reserved == limit.
func checkInvariant(t *testing.T, p *grantPool, granted int64) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	var sum int64
	if p.resv != nil {
		for e := p.resv.Front(); e != nil; e = e.Next() {
			sum += e.Value.(*poolReservation).bytes
		}
	}
	if sum != p.reserved {
		t.Fatalf("reservations sum to %d, pool counts %d", sum, p.reserved)
	}
	if got := p.free + granted + p.held + p.reserved; got != p.limit {
		t.Fatalf("free %d + granted %d + held %d + reserved %d = %d, want %d", p.free, granted, p.held, p.reserved, got, p.limit)
	}
}

// #304: a no-wait try keeps its reservation only when that costs its
// statement no threads, and is never left queued.
func TestGrantPool_NoWaitThreads(t *testing.T) {
	p := newGrantPool(100 * mib)
	owner := &fakeOwner{p: p}
	self := &poolReservation{owner: owner}
	reserveFor(t, p, self, 30*mib)
	q := &poolQueue{}
	ctx := context.Background()

	// 7 threads now; dropping 30MiB to add a 30MiB parse gives 7 too.
	shape := poolShape{one: 10 * mib, first: 10 * mib, step: 10 * mib, threads: 8}
	drop := poolShape{one: 40 * mib, first: 40 * mib, step: 10 * mib, threads: 8}
	got, avail, err := p.acquireWith(ctx, q, shape, acquireOpts{self: self, noWait: true, drop: drop})
	if err != nil || got != 7 || avail != 70*mib {
		t.Fatalf("same threads: got %d threads, avail %d, %v; want 7, 70MiB", got, avail, err)
	}
	p.release(grantBytes(shape.one, shape.first, shape.step, got))

	// 7 threads now, 9 after dropping 30MiB to add a 10MiB parse.
	shape.threads, drop = 10, poolShape{one: 20 * mib, first: 20 * mib, step: 10 * mib, threads: 10}
	if _, _, err := p.acquireWith(ctx, q, shape, acquireOpts{self: self, noWait: true, drop: drop}); !errors.Is(err, errPoolWouldWait) {
		t.Fatalf("fewer threads: got %v, want errPoolWouldWait", err)
	}
	if len(q.waiters) != 0 || q.inRing {
		t.Fatalf("a refused try stays queued: %d waiters, in ring %v", len(q.waiters), q.inRing)
	}

	// Behind a head that does not fit, it is refused and not queued.
	// (Its owner is busy, so the head does not ask for its bytes.)
	owner.running.Store(true)
	other := &poolQueue{}
	done := make(chan error, 1)
	go func() {
		_, err := p.acquireShape(ctx, other, 90*mib, 90*mib, 0, 1, 0)
		done <- err
	}()
	waitWaiters(t, p, 1)
	small := poolShape{one: mib, first: mib, step: mib, threads: 1}
	if _, _, err := p.acquireWith(ctx, q, small, acquireOpts{self: self, noWait: true, drop: small}); !errors.Is(err, errPoolWouldWait) {
		t.Fatalf("behind a head: got %v, want errPoolWouldWait", err)
	}
	if len(q.waiters) != 0 {
		t.Fatalf("a try behind a head stays queued")
	}
	p.unreserve(self)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, p, 90*mib)
	p.release(90 * mib)
	checkInvariant(t, p, 0)
}

// #304: a head that would get more threads with an idle request's
// reservation waits for it to be given back and gets them; one whose
// threads it would not change is granted at once and leaves it.
func TestGrantPool_ReclaimForThreads(t *testing.T) {
	p := newGrantPool(100 * mib)
	o := &fakeOwner{p: p}
	r := &poolReservation{owner: o}
	reserveFor(t, p, r, 50*mib)
	ctx := context.Background()
	q := &poolQueue{}

	got, err := p.acquireShape(ctx, q, 10*mib, 10*mib, 10*mib, 2, 0)
	if err != nil || got != 2 || o.calls.Load() != 0 {
		t.Fatalf("no gain: got %d threads, %v, %d give-backs; want 2 and none", got, err, o.calls.Load())
	}
	p.release(20 * mib)

	got, avail, err := p.acquireWith(ctx, q, poolShape{one: 10 * mib, first: 10 * mib, step: 10 * mib, threads: 8}, acquireOpts{})
	if err != nil || got != 8 || o.calls.Load() != 1 {
		t.Fatalf("gain: got %d threads, %v, %d give-backs; want 8 and one", got, err, o.calls.Load())
	}
	if avail != 100*mib {
		t.Fatalf("avail %d, want the reclaimed bytes counted: 100MiB", avail)
	}
	checkInvariant(t, p, 80*mib)
	p.release(80 * mib)
	checkInvariant(t, p, 0)
}

// #304: a whole-pool statement waits for an idle request's reservation
// rather than for that request's next statement.
func TestGrantPool_WholePoolReclaims(t *testing.T) {
	p := newGrantPool(100 * mib)
	o := &fakeOwner{p: p}
	r := &poolReservation{owner: o}
	reserveFor(t, p, r, 40*mib)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := p.acquireShape(ctx, &poolQueue{}, 100*mib, 100*mib, 0, 1, 0); err != nil {
		t.Fatalf("whole pool behind an idle reservation: %v", err)
	}
	checkInvariant(t, p, 100*mib)
	p.release(100 * mib)
}

// #304: a give-back skipped because its owner started a statement
// leaves the head granted what fits, not waiting.
func TestGrantPool_SkipThenGrant(t *testing.T) {
	p := newGrantPool(100 * mib)
	o := &fakeOwner{p: p, skip: true}
	r := &poolReservation{owner: o}
	reserveFor(t, p, r, 50*mib)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	got, err := p.acquireShape(ctx, &poolQueue{}, 10*mib, 10*mib, 10*mib, 8, 0)
	if err != nil || got != 5 || o.calls.Load() != 1 {
		t.Fatalf("got %d threads, %v, %d give-backs; want 5 after one skipped", got, err, o.calls.Load())
	}
	checkInvariant(t, p, 50*mib)
	p.release(50 * mib)
	p.unreserve(r)
	checkInvariant(t, p, 0)
}

// #304: a no-wait try that does not fit asks nobody to give back.
func TestGrantPool_NoWaitDoesNotReclaim(t *testing.T) {
	p := newGrantPool(100 * mib)
	o := &fakeOwner{p: p}
	r := &poolReservation{owner: o}
	reserveFor(t, p, r, 50*mib)
	self := &poolReservation{owner: &fakeOwner{p: p}}
	reserveFor(t, p, self, 10*mib)
	big := poolShape{one: 60 * mib, first: 60 * mib, threads: 1}
	if _, _, err := p.acquireWith(context.Background(), &poolQueue{}, big, acquireOpts{self: self, noWait: true, drop: big}); !errors.Is(err, errPoolWouldWait) {
		t.Fatalf("got %v, want errPoolWouldWait", err)
	}
	time.Sleep(10 * time.Millisecond)
	if o.calls.Load() != 0 || p.reservedBytes() != 60*mib {
		t.Fatalf("%d give-backs, %d reserved; want none and 60MiB", o.calls.Load(), p.reservedBytes())
	}
	p.unreserve(r)
	p.unreserve(self)
	checkInvariant(t, p, 0)
}

// #304: releasing a reservation twice, or clearing the pending mark of
// one already released, changes nothing.
func TestGrantPool_RemovedReservation(t *testing.T) {
	p := newGrantPool(100 * mib)
	r := &poolReservation{owner: &fakeOwner{p: p}}
	reserveFor(t, p, r, 30*mib)
	p.unreserve(r)
	p.unreserve(r)
	p.giveBackSkipped(r)
	if p.wantsReclaim(r) {
		t.Fatal("a released reservation is wanted")
	}
	checkInvariant(t, p, 0)
}

// #304: the strict check catches a double release.
func TestGrantPool_StrictCatchesDoubleRelease(t *testing.T) {
	p := newGrantPool(100 * mib)
	var caught atomic.Bool
	p.strict = func(free, bytes, held, reserved, limit int64) { caught.Store(true) }
	if _, err := p.acquireShape(context.Background(), &poolQueue{}, 10*mib, 10*mib, 0, 1, 0); err != nil {
		t.Fatal(err)
	}
	p.release(10 * mib)
	if caught.Load() {
		t.Fatal("a single release was caught")
	}
	p.release(10 * mib)
	if !caught.Load() {
		t.Fatal("a double release was not caught")
	}
}

// #304: many requests reserving, being asked to give back and dropping
// keep the invariant.
func TestGrantPool_ReservationsUnderLoad(t *testing.T) {
	p := newGrantPool(256 * mib)
	var wg sync.WaitGroup
	// granted is what the workers hold: added after a grant and taken
	// off before its release, so it never counts more than the pool.
	var granted atomic.Int64
	stop := make(chan struct{})
	checked := make(chan int)
	go func() {
		// While the workers run: the reservations add up, and free,
		// held, reserved and the workers' grants never exceed the pool
		// (a double release would push free over).
		n := 0
		for {
			select {
			case <-stop:
				checked <- n
				return
			default:
			}
			p.mu.Lock()
			var sum int64
			if p.resv != nil {
				for e := p.resv.Front(); e != nil; e = e.Next() {
					sum += e.Value.(*poolReservation).bytes
				}
			}
			reserved := p.reserved
			over := p.free + granted.Load() + p.held + p.reserved
			p.mu.Unlock()
			if sum != reserved {
				t.Errorf("reservations sum to %d, pool counts %d", sum, reserved)
			}
			if over > p.limit {
				t.Errorf("free + granted + held + reserved = %d, over the pool's %d", over, p.limit)
			}
			n++
			time.Sleep(50 * time.Microsecond)
		}
	}()
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o := &fakeOwner{p: p}
			r := &poolReservation{owner: o}
			q := &poolQueue{}
			for j := 0; j < 50; j++ {
				shape := poolShape{one: 40 * mib, first: 40 * mib, step: 8 * mib, threads: 4}
				opts := acquireOpts{self: r}
				if p.reservedOf(r) > 0 {
					opts.noWait, opts.drop = true, shape
				}
				o.running.Store(true)
				got, _, err := p.acquireWith(context.Background(), q, shape, opts)
				if errors.Is(err, errPoolWouldWait) {
					o.running.Store(false)
					p.unreserve(r)
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
				b := grantBytes(shape.one, shape.first, shape.step, got)
				granted.Add(b)
				// The statement's parsed footer is kept as production keeps
				// it: reserved from free bytes beside the grant, when nothing
				// waits.
				if p.reservedOf(r) == 0 {
					p.reserveFree(r, 16*mib, 1)
				}
				granted.Add(-b)
				p.release(b)
				o.running.Store(false)
			}
			p.unreserve(r)
		}()
	}
	wg.Wait()
	close(stop)
	if n := <-checked; n == 0 {
		t.Error("the invariant was never checked while the workers ran")
	}
	checkInvariant(t, p, 0)
	if p.free != p.limit {
		t.Fatalf("free %d after everything ended, want %d", p.free, p.limit)
	}
}

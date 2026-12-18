package query

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// The sealed-read pool (#173): memory_limits.sealed_reads bytes, handed
// out in per-statement grants. Each request has its own FIFO queue of
// statements, and requests are served round-robin in arrival order: on
// each release the pool offers the next request in the ring its head
// statement. A head that does not fit blocks every later waiter, so a
// large statement is never starved by small ones.
//
// A statement on t threads is granted first + (t-1) × step bytes: the
// first thread's need, then what each further thread adds; on one
// thread it is granted one, which is more than first for a full-row
// search. A shape with a peak (#359) is granted at least peak + (t-1) ×
// (step - 16MiB) as well: one thread at its row-group boundary peak and
// the others at their usual need.

// grantPool is the pool.
type grantPool struct {
	mu    sync.Mutex
	limit int64
	free  int64
	ring  []*poolQueue // requests with a waiting statement, in arrival order
	next  int          // the ring entry offered first
	obs   SealedReadObserver
	// holds is the match cache's bytes (#269), most recently used first,
	// counted as granted; held is their sum. A statement that needs them
	// takes them back, least recently used first.
	holds  *list.List
	held   int64
	tokens uint64
	// resv is the requests' parsed footers (#304), most recently used
	// first, counted as granted; reserved is their sum. Nothing revokes
	// them: an idle request is asked to give its back (reclaim).
	resv     *list.List
	reserved int64
	// strict, in tests, reports a release that would leave free above
	// limit - held - reserved: a double release the clamp would hide.
	strict func(free, bytes, held, reserved, limit int64)
}

// poolReservation is a request's parsed footers (#304): bytes taken
// from its statements' grants and kept while its instance holds the
// footers. Fields other than owner are under the pool's mu.
type poolReservation struct {
	owner reservationOwner
	bytes int64
	// gen is the owner's instance generation the bytes belong to.
	gen uint64
	// pending is set while a give-back the pool asked for is in flight.
	pending bool
	elem    *list.Element // in resv; nil when nothing is reserved
	// markedAt is when the pool last asked for it (poolTrace).
	markedAt time.Time
}

// reservationOwner is the request a reservation belongs to (a session).
type reservationOwner interface {
	// reclaimable reports, without locks, whether the owner may be asked
	// to give its reservation back: no statement running, and no
	// give-back already wanted.
	reclaimable() bool
	// giveBack closes the owner's instance and releases r, if r still
	// belongs to generation gen and the owner is idle. Run on its own
	// goroutine.
	giveBack(r *poolReservation, gen uint64)
}

// poolHold is bytes a statement kept from its grant for the match cache.
// revoked is set when the pool takes them back: the entry is then a
// miss.
type poolHold struct {
	token   uint64
	bytes   int64
	revoked atomic.Bool
	elem    *list.Element // in holds; nil once dropped or revoked
}

// poolQueue is one request's waiting statements.
type poolQueue struct {
	waiters []*poolWaiter
	inRing  bool
}

// poolWaiter is a statement waiting for a grant: the first thread's
// bytes, each further thread's, and the most threads it would use.
type poolWaiter struct {
	poolShape
	granted int // threads granted; 0 while waiting
	ready   chan struct{}
	// self is the waiting request's reservation, never reclaimed for
	// its own statement; nil for none.
	self *poolReservation
	// noWait marks a no-wait try (#304): granted only at once, at the
	// ring's head, on at least as many threads as drop would get with
	// self's bytes free, and never the cause of a reclaim. refused is
	// set when it is not.
	noWait  bool
	drop    poolShape
	refused bool
	// avail is what dispatch had for the grant: free and held, the
	// bytes given back for it included.
	avail int64
	// stalledAt is when it first waited for give-backs (poolTrace).
	stalledAt time.Time
}

// poolShape is a statement's grant shape.
type poolShape struct {
	one, first, step int64
	threads          int
	// peak, when set, is a filter statement's one-thread peak with the
	// footer, at most the pool (#359): at a row-group boundary each
	// filter column holds its previous page while it decodes the next.
	peak int64
}

// bytes is the grant of t threads: one on one thread, first + (t-1) ×
// step on more, never less than one; with a peak, never less than peak
// + (t-1) × (step - needBase) either, the instance's base counted once.
func (s poolShape) bytes(t int) int64 {
	t = max(t, 1)
	b := s.one
	if t > 1 {
		b = max(b, s.first+int64(t-1)*s.step)
	}
	if s.peak > 0 {
		b = max(b, s.peak+int64(t-1)*max(0, s.step-needBase))
	}
	return b
}

// fitThreads is the threads a shape is granted from avail by the pool's
// rule: as many as fit, down to two, or one if one's bytes fit; 0 when
// even that does not.
func fitThreads(s poolShape, avail int64) int {
	t := 0
	switch {
	case s.step == 0:
		if s.bytes(s.threads) <= avail {
			t = s.threads
		}
	case s.threads > 1 && s.bytes(2) <= avail:
		// first and step alone give an upper bound; the loop brings it
		// down to what the shape's bytes allow.
		t = min(1+int((avail-s.first)/s.step), s.threads)
		for t > 2 && s.bytes(t) > avail {
			t--
		}
	}
	if t == 0 && s.bytes(1) <= avail {
		t = 1
	}
	return t
}

func (w *poolWaiter) shape() poolShape { return w.poolShape }

// busyQueueAhead is how many other requests may be served before a first
// statement that has waited its cap, and the statement still keep
// waiting rather than answer busy: one page's
// worth (search, histogram, count and two suggestions), so a page alone
// never gets sealed_reads_busy, however long its statements run.
const busyQueueAhead = 4

// busyRecheck is how often a first statement past its cap checks the
// queue again.
var busyRecheck = time.Second

func newGrantPool(limit int64) *grantPool {
	return &grantPool{limit: limit, free: limit, strict: poolStrict}
}

// poolTrace, when set, is told of the give-back's events (the
// measurement): "giveback" with the time from the pool asking for a
// reservation to its release, "stall_grant" with the time from a head's
// first wait for give-backs to its grant, and the session's skips
// ("skip_trylock", "skip_running", "skip_generation", "skip_closed").
var poolTrace atomic.Pointer[func(event string, d time.Duration)]

func tracePool(event string, d time.Duration) {
	if fn := poolTrace.Load(); fn != nil {
		(*fn)(event, d)
	}
}

// poolStrict is every new pool's strict check: nil in production, where
// releaseLocked's clamp stays; the package's tests set it (#304).
var poolStrict func(free, bytes, held, reserved, limit int64)

// errPoolBusy is acquire's answer when a first statement waited past
// its cap.
var errPoolBusy = errors.New("sealed reads busy")

// acquire waits for a grant of first + (t-1) × step bytes for t threads,
// 1 <= t <= threads, returning t. It gives ctx's error when ctx ends
// first. When maxWait is positive and the statement has waited that
// long, it gives errPoolBusy if more than busyQueueAhead requests with a
// waiting statement are served before its own in the ring, then or at
// any later check; requests queued after it are not counted. Otherwise
// it keeps waiting. A statement runs on fewer threads, down to one, rather
// than wait for more (the one-thread fallback).
func (p *grantPool) acquire(ctx context.Context, q *poolQueue, first, step int64, threads int, maxWait time.Duration) (int, error) {
	return p.acquireShape(ctx, q, first, first, step, threads, maxWait)
}

// acquireShape is acquire with a separate one-thread grant, one.
func (p *grantPool) acquireShape(ctx context.Context, q *poolQueue, one, first, step int64, threads int, maxWait time.Duration) (int, error) {
	t, _, err := p.acquireWith(ctx, q, poolShape{one: one, first: first, step: step, threads: threads}, acquireOpts{maxWait: maxWait})
	return t, err
}

// acquireOpts are acquireWith's options.
type acquireOpts struct {
	maxWait time.Duration
	// self is the request's reservation (#304), not reclaimed for it.
	self *poolReservation
	// noWait asks for a grant only at once (the no-wait try of a
	// request holding a reservation): errPoolWouldWait otherwise, or
	// when the grant would be on fewer threads than drop, the shape
	// with the reservation dropped, would get with self's bytes free.
	noWait bool
	drop   poolShape
}

// errPoolWouldWait is a no-wait try's answer when it is not granted at
// once on enough threads.
var errPoolWouldWait = errors.New("sealed read would wait")

// acquireWith is acquireShape with options. It also returns what the
// pool had for the grant (poolWaiter.avail).
func (p *grantPool) acquireWith(ctx context.Context, q *poolQueue, s poolShape, o acquireOpts) (int, int64, error) {
	if s.threads < 1 {
		s.threads = 1
	}
	if o.drop.threads < 1 {
		o.drop.threads = 1
	}
	maxWait := o.maxWait
	w := &poolWaiter{poolShape: s, ready: make(chan struct{}),
		self: o.self, noWait: o.noWait, drop: o.drop}
	start := time.Now()
	p.mu.Lock()
	q.waiters = append(q.waiters, w)
	if !q.inRing {
		q.inRing = true
		p.ring = append(p.ring, q)
	}
	p.dispatchLocked()
	granted := w.granted
	if granted == 0 && w.noWait {
		// Not granted at once: leave the queue, if dispatch did not take
		// it out already.
		if !w.refused {
			p.removeWaiterLocked(q, w)
			p.dispatchLocked()
		}
		p.mu.Unlock()
		return 0, 0, errPoolWouldWait
	}
	p.mu.Unlock()
	if granted > 0 {
		return granted, w.avail, nil
	}
	if p.obs != nil {
		p.obs.SealedReadWaited()
	}
	var recheck func()
	var timeout <-chan time.Time
	if maxWait > 0 {
		// One timer: the cap, then each recheck.
		t := time.NewTimer(maxWait)
		defer t.Stop()
		timeout = t.C
		recheck = func() { t.Reset(busyRecheck) }
	}
	var err error
wait:
	for {
		select {
		case <-w.ready:
			break wait
		case <-ctx.Done():
			err = ctx.Err()
			break wait
		case <-timeout:
			p.mu.Lock()
			busy := w.granted == 0 && p.aheadLocked(q) > busyQueueAhead
			p.mu.Unlock()
			if busy {
				err = errPoolBusy
				break wait
			}
			recheck()
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.obs != nil {
		p.obs.SealedReadWait(time.Since(start))
	}
	if w.granted > 0 {
		if err != nil {
			// Granted as it gave up: hand it back.
			p.releaseLocked(w.bytes(w.granted))
			return 0, 0, err
		}
		return w.granted, w.avail, nil
	}
	// Still waiting: leave the queue.
	p.removeWaiterLocked(q, w)
	p.dispatchLocked()
	return 0, 0, err
}

// removeWaiterLocked takes w out of q's queue and q out of the ring if
// that leaves it empty.
func (p *grantPool) removeWaiterLocked(q *poolQueue, w *poolWaiter) {
	for i, x := range q.waiters {
		if x == w {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			break
		}
	}
	p.dropEmptyLocked()
}

// release returns bytes to the pool.
func (p *grantPool) release(bytes int64) {
	p.mu.Lock()
	p.releaseLocked(bytes)
	p.mu.Unlock()
}

func (p *grantPool) releaseLocked(bytes int64) {
	if p.strict != nil && p.free+bytes > p.limit-p.held-p.reserved {
		p.strict(p.free, bytes, p.held, p.reserved, p.limit)
	}
	p.free += bytes
	if p.free > p.limit {
		p.free = p.limit
	}
	if p.obs != nil {
		p.obs.SealedReadGranted(p.limit - p.free)
	}
	p.dispatchLocked()
}

// releaseKeeping releases a grant of grant bytes but keep of them, which
// stay granted as a hold for the match cache, and returns the hold.
func (p *grantPool) releaseKeeping(grant, keep int64) *poolHold {
	p.mu.Lock()
	defer p.mu.Unlock()
	keep = max(min(keep, grant), 0)
	p.tokens++
	h := &poolHold{token: p.tokens, bytes: keep}
	if p.holds == nil {
		p.holds = list.New()
	}
	h.elem = p.holds.PushFront(h)
	p.held += keep
	p.releaseLocked(grant - keep)
	return h
}

// reserveFree reserves bytes for r out of the free bytes, for its
// owner's instance generation gen (#304), only when no statement is
// waiting and they fit: a parsed footer its owner keeps after the
// statement that parsed it.
func (p *grantPool) reserveFree(r *poolReservation, bytes int64, gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.free < bytes {
		return false
	}
	for _, q := range p.ring {
		if len(q.waiters) > 0 {
			return false
		}
	}
	p.free -= bytes
	p.reserveLocked(r, bytes, gen)
	return true
}

// reserve moves bytes of a grant its caller holds into r, for its
// owner's instance generation gen (tests). free does not change: the
// caller releases the rest of the grant.
func (p *grantPool) reserve(r *poolReservation, bytes int64, gen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reserveLocked(r, bytes, gen)
}

func (p *grantPool) reserveLocked(r *poolReservation, bytes int64, gen uint64) {
	if bytes <= 0 {
		return
	}
	if p.resv == nil {
		p.resv = list.New()
	}
	if r.elem == nil {
		r.elem = p.resv.PushFront(r)
		r.bytes, r.gen, r.pending = 0, gen, false
	} else {
		p.resv.MoveToFront(r.elem)
	}
	r.bytes += bytes
	p.reserved += bytes
}

// unreserve releases all of r: its owner closed the instance that held
// the footers. Releasing r when nothing is reserved does nothing.
func (p *grantPool) unreserve(r *poolReservation) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.elem == nil {
		return
	}
	p.resv.Remove(r.elem)
	r.elem = nil
	b := r.bytes
	if r.pending {
		tracePool("giveback", time.Since(r.markedAt))
	}
	r.bytes, r.pending = 0, false
	p.reserved -= b
	p.releaseLocked(b)
}

// touchReservation makes r the most recently used reservation.
func (p *grantPool) touchReservation(r *poolReservation) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.elem != nil {
		p.resv.MoveToFront(r.elem)
	}
}

// reservedOf is r's bytes now.
func (p *grantPool) reservedOf(r *poolReservation) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return r.bytes
}

// giveBackSkipped clears r's pending mark after a give-back that did
// not release it, and dispatches again: the head is then granted what
// fits rather than waiting for bytes that are not coming. On a removed
// reservation it only dispatches.
func (p *grantPool) giveBackSkipped(r *poolReservation) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.elem != nil {
		r.pending = false
	}
	p.dispatchLocked()
}

// wantsReclaim reports whether the head waiter would get more threads
// with r's bytes: the test a session that was asked to give back
// applies once it holds its lock.
func (p *grantPool) wantsReclaim(r *poolReservation) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.elem == nil || r.bytes == 0 {
		return false
	}
	w := p.headLocked()
	if w == nil || w.noWait || w.self == r {
		return false
	}
	avail := p.free + p.held + p.pendingLocked(w.self)
	return fitThreads(w.shape(), avail+r.bytes) > fitThreads(w.shape(), avail)
}

// kick dispatches: a session that leaves its lock with a give-back
// wanted but not done calls it.
func (p *grantPool) kick() {
	p.mu.Lock()
	p.dispatchLocked()
	p.mu.Unlock()
}

// headLocked is the waiter dispatch offers a grant first, or nil.
func (p *grantPool) headLocked() *poolWaiter {
	n := len(p.ring)
	for i := 0; i < n; i++ {
		q := p.ring[(p.next+i)%n]
		if len(q.waiters) > 0 {
			return q.waiters[0]
		}
	}
	return nil
}

// pendingLocked is the bytes of give-backs in flight, but self's.
func (p *grantPool) pendingLocked(self *poolReservation) int64 {
	var b int64
	if p.resv == nil {
		return 0
	}
	for e := p.resv.Front(); e != nil; e = e.Next() {
		r := e.Value.(*poolReservation)
		if r.pending && r != self {
			b += r.bytes
		}
	}
	return b
}

// reclaimLocked asks idle requests to give back their reservations
// when that would give head w more threads than avail does (#304). It
// reports whether w should wait for give-backs in flight instead of
// being granted now. Reservations are taken least recently used first,
// as few as reach the threads all of them would give.
func (p *grantPool) reclaimLocked(w *poolWaiter, avail int64) bool {
	if p.resv == nil || p.resv.Len() == 0 {
		return false
	}
	s := w.shape()
	pending := p.pendingLocked(w.self)
	var idle []*poolReservation
	var idleBytes int64
	for e := p.resv.Back(); e != nil; e = e.Prev() {
		r := e.Value.(*poolReservation)
		if r == w.self || r.pending || r.bytes == 0 || !r.owner.reclaimable() {
			continue
		}
		idle = append(idle, r)
		idleBytes += r.bytes
	}
	t0 := fitThreads(s, avail)
	best := fitThreads(s, avail+pending+idleBytes)
	if best <= t0 {
		return false
	}
	got := avail + pending
	for _, r := range idle {
		if fitThreads(s, got) >= best {
			break
		}
		r.pending = true
		r.markedAt = time.Now()
		got += r.bytes
		go r.owner.giveBack(r, r.gen)
	}
	if w.stalledAt.IsZero() {
		w.stalledAt = time.Now()
	}
	return true
}

// touch makes h the most recently used hold.
func (p *grantPool) touch(h *poolHold) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if h != nil && h.elem != nil {
		p.holds.MoveToFront(h.elem)
	}
}

// drop releases h. A hold already dropped or revoked is left alone.
func (p *grantPool) drop(h *poolHold) {
	if h == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if h.elem == nil {
		return
	}
	p.holds.Remove(h.elem)
	h.elem = nil
	p.held -= h.bytes
	p.releaseLocked(h.bytes)
}

// revokeLocked takes holds back, least recently used first, until free
// is at least need or none is left.
func (p *grantPool) revokeLocked(need int64) {
	for p.free < need && p.holds != nil && p.holds.Len() > 0 {
		back := p.holds.Back()
		h := back.Value.(*poolHold)
		p.holds.Remove(back)
		h.elem = nil
		h.revoked.Store(true)
		p.held -= h.bytes
		p.free += h.bytes
	}
}

// dispatchLocked grants waiters in ring order until the next head does
// not fit. Held bytes count as free: a head that needs them revokes
// holds, so the cache never makes a statement wait or take fewer
// threads. Reserved bytes (#304) do not count as free, but a head that
// would get more threads with idle requests' reservations waits for
// them to be given back (reclaimLocked).
func (p *grantPool) dispatchLocked() {
	for len(p.ring) > 0 {
		if p.next >= len(p.ring) {
			p.next = 0
		}
		q := p.ring[p.next]
		if len(q.waiters) == 0 {
			p.dropEmptyLocked()
			continue
		}
		w := q.waiters[0]
		avail := p.free + p.held
		t := fitThreads(w.shape(), avail)
		if w.noWait {
			// A no-wait try keeps its reservation only if that costs its
			// statement no threads; it never asks others to give back.
			var mine int64
			if w.self != nil {
				mine = w.self.bytes
			}
			if t == 0 || t < fitThreads(w.drop, avail+mine) {
				w.refused = true
				q.waiters = q.waiters[1:]
				p.dropEmptyLocked()
				continue
			}
		} else if p.reclaimLocked(w, avail) {
			return
		}
		if t == 0 {
			return
		}
		w.granted = t
		w.avail = avail
		if !w.stalledAt.IsZero() {
			tracePool("stall_grant", time.Since(w.stalledAt))
		}
		p.revokeLocked(w.bytes(t))
		p.free -= w.bytes(w.granted)
		if p.obs != nil {
			p.obs.SealedReadGranted(p.limit - p.free)
		}
		q.waiters = q.waiters[1:]
		close(w.ready)
		p.next++
		p.dropEmptyLocked()
	}
}

// dropEmptyLocked takes requests with no waiting statement out of the
// ring, keeping next on the same request.
func (p *grantPool) dropEmptyLocked() {
	keep := p.ring[:0]
	next := p.next
	for i, q := range p.ring {
		if len(q.waiters) == 0 {
			q.inRing = false
			if i < p.next {
				next--
			}
			continue
		}
		keep = append(keep, q)
	}
	for i := len(keep); i < len(p.ring); i++ {
		p.ring[i] = nil
	}
	p.ring = keep
	p.next = max(next, 0)
	if p.next >= len(p.ring) {
		p.next = 0
	}
}

// aheadLocked is how many requests with a waiting statement the pool
// serves before q: the ring from next up to q, wrapping. A request
// queued after q is not counted, so the oldest waiter is the last to be
// answered busy (#173 review round 2).
func (p *grantPool) aheadLocked(q *poolQueue) int {
	at := -1
	for i, x := range p.ring {
		if x == q {
			at = i
			break
		}
	}
	if at < 0 || len(p.ring) == 0 {
		return 0
	}
	n := 0
	for i := p.next % len(p.ring); i != at; i = (i + 1) % len(p.ring) {
		if len(p.ring[i].waiters) > 0 {
			n++
		}
	}
	return n
}

// heldBytes is the match cache's holds now.
func (p *grantPool) heldBytes() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.held
}

// reservedBytes is the requests' reservations now (#304).
func (p *grantPool) reservedBytes() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reserved
}

// inUse is the bytes granted now, the match cache's holds included.
func (p *grantPool) inUse() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.limit - p.free
}

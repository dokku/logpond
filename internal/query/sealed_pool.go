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
// search.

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
	one     int64
	first   int64
	step    int64
	threads int
	granted int // threads granted; 0 while waiting
	ready   chan struct{}
}

// bytes is the grant of t threads.
func (w *poolWaiter) bytes(t int) int64 { return grantBytes(w.one, w.first, w.step, t) }

// grantBytes is one on one thread, and first + (t-1) × step on more,
// never less than one.
func grantBytes(one, first, step int64, t int) int64 {
	if t <= 1 {
		return one
	}
	return max(one, first+int64(t-1)*step)
}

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
	return &grantPool{limit: limit, free: limit}
}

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
	if threads < 1 {
		threads = 1
	}
	w := &poolWaiter{one: one, first: first, step: step, threads: threads, ready: make(chan struct{})}
	start := time.Now()
	p.mu.Lock()
	q.waiters = append(q.waiters, w)
	if !q.inRing {
		q.inRing = true
		p.ring = append(p.ring, q)
	}
	p.dispatchLocked()
	granted := w.granted
	p.mu.Unlock()
	if granted > 0 {
		return granted, nil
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
			return 0, err
		}
		return w.granted, nil
	}
	// Still waiting: leave the queue.
	for i, x := range q.waiters {
		if x == w {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			break
		}
	}
	p.dropEmptyLocked()
	p.dispatchLocked()
	return 0, err
}

// release returns bytes to the pool.
func (p *grantPool) release(bytes int64) {
	p.mu.Lock()
	p.releaseLocked(bytes)
	p.mu.Unlock()
}

func (p *grantPool) releaseLocked(bytes int64) {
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
// threads.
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
		t := 0
		switch {
		case w.step == 0:
			if w.bytes(w.threads) <= avail {
				t = w.threads
			}
		case w.threads > 1 && w.bytes(2) <= avail:
			t = min(1+int((avail-w.first)/w.step), w.threads)
			for t > 2 && w.bytes(t) > avail {
				t--
			}
		}
		if t == 0 {
			if w.one > avail {
				return
			}
			t = 1
		}
		w.granted = t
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

// inUse is the bytes granted now, the match cache's holds included.
func (p *grantPool) inUse() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.limit - p.free
}

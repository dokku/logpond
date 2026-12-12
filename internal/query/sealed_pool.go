package query

import (
	"context"
	"errors"
	"sync"
	"time"
)

// The sealed-read pool (#173): memory_limits.sealed_reads bytes, handed
// out in per-statement grants. Each request has its own FIFO queue of
// statements, and requests are served round-robin in arrival order: on
// each release the pool offers the next request in the ring its head
// statement. A head that does not fit blocks every later waiter, so a
// large statement is never starved by small ones.

// grantPool is the pool.
type grantPool struct {
	mu    sync.Mutex
	limit int64
	free  int64
	ring  []*poolQueue // requests with a waiting statement, in arrival order
	next  int          // the ring entry offered first
	obs   SealedReadObserver
}

// poolQueue is one request's waiting statements.
type poolQueue struct {
	waiters []*poolWaiter
	inRing  bool
}

// poolWaiter is a statement waiting for a grant: per thread bytes, and
// the most threads it would use.
type poolWaiter struct {
	per     int64
	threads int
	granted int // threads granted; 0 while waiting
	ready   chan struct{}
}

func newGrantPool(limit int64) *grantPool {
	return &grantPool{limit: limit, free: limit}
}

// errPoolBusy is acquire's answer when a first statement waited past
// its cap.
var errPoolBusy = errors.New("sealed reads busy")

// acquire waits for a grant of at least per bytes and at most threads ×
// per, returning the threads granted. It waits up to maxWait when that
// is positive, then gives errPoolBusy; it gives ctx's error when ctx
// ends first. A statement runs on fewer threads, down to one, rather
// than wait for more (the one-thread fallback).
func (p *grantPool) acquire(ctx context.Context, q *poolQueue, per int64, threads int, maxWait time.Duration) (int, error) {
	if threads < 1 {
		threads = 1
	}
	w := &poolWaiter{per: per, threads: threads, ready: make(chan struct{})}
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
	var timeout <-chan time.Time
	if maxWait > 0 {
		t := time.NewTimer(maxWait)
		defer t.Stop()
		timeout = t.C
	}
	var err error
	select {
	case <-w.ready:
	case <-ctx.Done():
		err = ctx.Err()
	case <-timeout:
		err = errPoolBusy
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.obs != nil {
		p.obs.SealedReadWait(time.Since(start))
	}
	if w.granted > 0 {
		if err != nil {
			// Granted as it gave up: hand it back.
			p.releaseLocked(int64(w.granted) * w.per)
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

// dispatchLocked grants waiters in ring order until the next head does
// not fit.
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
		if w.per > p.free {
			return
		}
		t := int(min(int64(w.threads), p.free/w.per))
		w.granted = max(t, 1)
		p.free -= int64(w.granted) * w.per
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

// inUse is the bytes granted now.
func (p *grantPool) inUse() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.limit - p.free
}

package ingest

import (
	"sync"
	"sync/atomic"
)

// InflightLimiter bounds the decoded request-body bytes that ingest
// requests hold in memory at once (memory_limits.ingest_requests). Each
// request takes a Reservation before it reads its body and grows it as
// its buffer grows; a reservation that does not fit is refused, and the
// handler answers 429 instead of reading further.
//
// A reservation is always granted when nothing else is reserved, so a
// single request larger than the whole limit (the body cap is 32MB) is
// served on its own instead of being refused forever. While it runs no
// other request can reserve anything, so the limiter holds either at
// most the limit or exactly one such request. This mirrors the ring
// buffer's rule for oversize batches; see
// docs/internals/notes/136-ingest-inflight.md.
//
// A nil *InflightLimiter places no limit.
type InflightLimiter struct {
	mu    sync.Mutex
	used  int64
	limit int64
	fill  atomic.Int64 // mirrors used for the metric gauge
}

// NewInflightLimiter returns a limiter for limitBytes of in-flight body
// memory. A limit <= 0 is treated as 1 byte, which still serves one
// request at a time.
func NewInflightLimiter(limitBytes int64) *InflightLimiter {
	if limitBytes <= 0 {
		limitBytes = 1
	}
	return &InflightLimiter{limit: limitBytes}
}

// Limit returns the configured limit in bytes.
func (l *InflightLimiter) Limit() int64 {
	if l == nil {
		return 0
	}
	return l.limit
}

// Bytes returns the bytes currently reserved by in-flight requests.
// Cheap; safe to read from the metrics goroutine.
func (l *InflightLimiter) Bytes() int64 {
	if l == nil {
		return 0
	}
	return l.fill.Load()
}

// Reserve starts an empty reservation for one request. Call Release on
// it when the request no longer holds its body or events.
func (l *InflightLimiter) Reserve() *Reservation {
	return &Reservation{l: l}
}

// tryAcquire adds n bytes for a request that already holds held bytes.
func (l *InflightLimiter) tryAcquire(held, n int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	// The sole holder (held == used, which includes nobody holding
	// anything) may always grow, so an oversize request still completes.
	if l.used+n > l.limit && l.used != held {
		return false
	}
	l.used += n
	l.fill.Store(l.used)
	return true
}

func (l *InflightLimiter) release(n int64) {
	l.mu.Lock()
	l.used -= n
	l.fill.Store(l.used)
	l.mu.Unlock()
}

// Reservation is the bytes one request holds against an
// InflightLimiter. It is not safe for concurrent use; each request owns
// its own.
type Reservation struct {
	l    *InflightLimiter
	held int64
}

// Grow adds n bytes to the reservation. It returns false, reserving
// nothing, when the bytes do not fit under the limit.
func (r *Reservation) Grow(n int64) bool {
	if n <= 0 {
		return true
	}
	if r.l == nil {
		r.held += n
		return true
	}
	if !r.l.tryAcquire(r.held, n) {
		return false
	}
	r.held += n
	return true
}

// Shrink returns n of the reserved bytes to the limiter.
func (r *Reservation) Shrink(n int64) {
	if n > r.held {
		n = r.held
	}
	if n <= 0 {
		return
	}
	r.held -= n
	if r.l != nil {
		r.l.release(n)
	}
}

// Held returns the bytes the reservation holds.
func (r *Reservation) Held() int64 { return r.held }

// Release returns everything the reservation holds. Safe to call more
// than once.
func (r *Reservation) Release() { r.Shrink(r.held) }

package query

import (
	"context"
	"errors"
	"sync"
)

// The sealing-read gate (#209). A sealing segment's reader runs its
// statements under grants from the sealed-read pool, as a sealed
// statement does: the segment manager asks through these methods,
// which cmd/logpond hands it as its segments.SealingReadGate.

// SealingGrant is a grant for a statement on a sealing segment's reader.
type SealingGrant struct {
	Threads int
	Bytes   int64
	// SpillCap is the statement's spill share, 0 when no spill is
	// allowed.
	SpillCap int64
	Release  func()
}

// AcquireSealing waits for a grant of up to maxThreads threads of
// bytesPerThread each for a sealing segment's statement, capped at the
// pool. A request's statement waits in its request's turn, and its first
// statement that waits 30s with more than four requests ahead of it
// answers ErrSealedReadsBusy, as a sealed statement does. Without a pool
// it grants one thread at bytesPerThread with no spill.
func (e *Executor) AcquireSealing(ctx context.Context, bytesPerThread int64, maxThreads int) (SealingGrant, error) {
	sr := e.sealed
	if sr == nil {
		return SealingGrant{Threads: 1, Bytes: bytesPerThread, Release: func() {}}, nil
	}
	L := sr.opts.Limit
	b := min(bytesPerThread, L)
	threads := max(1, min(maxThreads, int(L/max(b, 1))))
	shape := poolShape{one: b, first: b, step: b, threads: threads}
	q := &poolQueue{}
	maxWait := sr.opts.FirstWait
	sess := sessionFrom(ctx)
	if sess != nil {
		q = sess.queue
		if sess.granted.Load() {
			maxWait = 0
		}
	}
	t, _, err := sr.pool.acquireWith(ctx, q, shape, acquireOpts{maxWait: maxWait})
	if err != nil {
		if errors.Is(err, errPoolBusy) {
			return SealingGrant{}, ErrSealedReadsBusy
		}
		return SealingGrant{}, err
	}
	if sess != nil {
		sess.granted.Store(true)
	}
	grant := shape.bytes(t)
	return SealingGrant{Threads: t, Bytes: grant, SpillCap: e.spillShare(grant), Release: e.releaseOnce(grant)}, nil
}

// AcquireSealingReplay is a no-wait try for a sealing reader's WAL
// replay of bytes, as its attach runs: granted only at once, and only
// when bytes and headroom, one one-thread statement, are free together;
// the headroom goes back at once. ok is false otherwise, or when no
// spill is allowed. Its spill cap is the spill no other replay holds.
func (e *Executor) AcquireSealingReplay(ctx context.Context, bytes, headroom int64) (SealingGrant, bool) {
	sr := e.sealed
	if sr == nil {
		return SealingGrant{Threads: 1, Bytes: bytes, SpillCap: -1, Release: func() {}}, true
	}
	if bytes+headroom > sr.opts.Limit || !e.spillAllowed() || ctx.Err() != nil {
		return SealingGrant{}, false
	}
	shape := poolShape{one: bytes + headroom, first: bytes + headroom, threads: 1}
	if _, _, err := sr.pool.acquireWith(ctx, &poolQueue{}, shape, acquireOpts{noWait: true, drop: shape}); err != nil {
		return SealingGrant{}, false
	}
	sr.pool.release(headroom)
	spill := max(0, sr.opts.SpillBytes-sr.replaySpill.Load())
	return SealingGrant{Threads: 1, Bytes: bytes, SpillCap: spill, Release: e.releaseOnce(bytes)}, true
}

// ReserveSealingSpill takes n bytes a sealing reader's replay left
// spilled out of the spill every statement shares, until release.
func (e *Executor) ReserveSealingSpill(n int64) (release func()) {
	sr := e.sealed
	if sr == nil || n <= 0 {
		return func() {}
	}
	sr.replaySpill.Add(n)
	var once sync.Once
	return func() { once.Do(func() { sr.replaySpill.Add(-n) }) }
}

// releaseOnce is a function that releases bytes to the pool once.
func (e *Executor) releaseOnce(bytes int64) func() {
	var once sync.Once
	return func() { once.Do(func() { e.sealed.pool.release(bytes) }) }
}

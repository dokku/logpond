package archive

import (
	"context"
	"sync/atomic"
)

// Live holds the archive backend in use and lets a config reload swap
// it (#207). It implements Backend by delegating each call to the
// backend current at that call. Work that makes more than one call, such
// as an archive or rehydrate job, resolves the backend once with Resolve
// and keeps using that value, so a job started before a reload finishes
// with the backend it started with.
type Live struct {
	cur atomic.Pointer[backendBox]
}

type backendBox struct{ b Backend }

// NewLive returns a Live holding b.
func NewLive(b Backend) *Live {
	l := &Live{}
	l.Store(b)
	return l
}

// Store makes b the current backend.
func (l *Live) Store(b Backend) { l.cur.Store(&backendBox{b: b}) }

// Current returns the current backend.
func (l *Live) Current() Backend {
	box := l.cur.Load()
	if box == nil {
		return nil
	}
	return box.b
}

// Resolve returns the backend b stands for right now: the current
// backend of a *Live, or b itself.
func Resolve(b Backend) Backend {
	if l, ok := b.(*Live); ok {
		return l.Current()
	}
	return b
}

func (l *Live) Capabilities() Capabilities { return l.Current().Capabilities() }

func (l *Live) CapabilityDetail() CapabilityDetail { return l.Current().CapabilityDetail() }

func (l *Live) Archive(ctx context.Context, ref SegmentRef) (ArchiveResult, error) {
	return l.Current().Archive(ctx, ref)
}

func (l *Live) Retrieve(ctx context.Context, ref SegmentRef, outDir string) (RetrieveResult, error) {
	return l.Current().Retrieve(ctx, ref, outDir)
}

func (l *Live) Verify(ctx context.Context, segIDs []string) (VerifyResult, error) {
	return l.Current().Verify(ctx, segIDs)
}

// InvocationLock lets one script invocation run at a time across every
// script backend that shares it (PRD §7.9.3), including the backends a
// reload builds (#207). Unlike a mutex, a waiter gives up when its
// context ends.
type InvocationLock struct {
	ch chan struct{}
}

// NewInvocationLock returns an unheld lock.
func NewInvocationLock() *InvocationLock {
	return &InvocationLock{ch: make(chan struct{}, 1)}
}

// Acquire takes the lock, or returns ctx's error if ctx ends first. A
// context that is already done never takes the lock.
func (l *InvocationLock) Acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case l.ch <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release frees the lock. Releasing a lock that is not held panics.
func (l *InvocationLock) Release() {
	select {
	case <-l.ch:
	default:
		panic("archive: InvocationLock released while not held")
	}
}

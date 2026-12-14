package duckdb

import (
	"context"
	"errors"
	"sync"
	"time"
)

// readGate keeps reads off the instance while a memory release evicts
// its cached blocks (#297). The eviction sets memory_limit to 1MB for a
// moment, and memory_limit applies to the whole DuckDB instance (it
// cannot be set per connection), so a statement started on another
// pooled connection in that moment runs under 1MB and can fail out of
// memory.
//
// A read enters the gate only once it holds a pool connection, and
// leaves it as soon as its statement is done, before it waits on
// anything else (a background operation, a reopen, mu). So a counted
// read is always one that is running, and the eviction, which runs on
// the writer's own connection, waits only for statements to finish.
// Reads that arrive while the gate is held wait at it, holding their
// connection, until the eviction ends.
//
// Results Query returned are not counted: they are computed before
// Query returns, so reading them starts no statement.
//
// Lock order: the gate is held (hold) before mu is taken, and nothing
// waits on the gate with mu, hmu or set.mu held.
type readGate struct {
	evict   sync.Mutex // one eviction holds the gate at a time
	mu      sync.Mutex
	running int           // reads inside the gate
	held    chan struct{} // non-nil while an eviction holds the gate; closed when it lets go
	idle    chan struct{} // closed when running reaches 0 while held
}

// enter waits while an eviction holds the gate, then counts the caller
// as a running read. It returns ctx's error if ctx ends first.
func (g *readGate) enter(ctx context.Context) error {
	for {
		g.mu.Lock()
		if g.held == nil {
			g.running++
			g.mu.Unlock()
			return nil
		}
		ch := g.held
		g.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// leave ends a read that entered.
func (g *readGate) leave() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.running--
	if g.running == 0 && g.idle != nil {
		close(g.idle)
		g.idle = nil
	}
}

// errReadsRunning is hold's error when reads were still running at the
// bound.
var errReadsRunning = errors.New("reads kept running")

// hold stops new reads entering and waits for the running ones to
// leave, for at most wait. It always returns with the gate held, and
// the caller must call release, whatever the error: nil once no read
// runs, errReadsRunning at the bound, ctx's error, or errClosed when
// quit closes (nil quit for none).
func (g *readGate) hold(ctx context.Context, wait time.Duration, quit <-chan struct{}) error {
	// File-backed releases already run one at a time on the
	// checkpointer; only in-memory ones (tests) can meet here, and the
	// second waits for the first regardless of its ctx.
	g.evict.Lock()
	g.mu.Lock()
	g.held = make(chan struct{})
	if g.running == 0 {
		g.mu.Unlock()
		return nil
	}
	idle := make(chan struct{})
	g.idle = idle
	g.mu.Unlock()
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-idle:
		return nil
	case <-t.C:
		return errReadsRunning
	case <-ctx.Done():
		return ctx.Err()
	case <-quit:
		return errClosed
	}
}

// release lets reads in again.
func (g *readGate) release() {
	g.mu.Lock()
	if g.held != nil {
		close(g.held)
		g.held = nil
	}
	g.idle = nil
	g.mu.Unlock()
	g.evict.Unlock()
}

// releaseReadWait bounds how long a memory release waits for running
// reads before it gives up the eviction and only caps the limit. A
// variable so tests can shorten it.
var releaseReadWait = 5 * time.Second

// ErrEvictionSkipped is ReleaseMemory's error when reads kept running
// past releaseReadWait: the memory limit was capped, which frees the
// cache above it, but the cache under it was not emptied.
var ErrEvictionSkipped = errors.New("reads kept running, so the memory limit was capped without emptying the cache")

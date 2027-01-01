package duckdb

import (
	"context"
	"database/sql"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// commitReadWait is the longest a commit waits, in all, for the reads
// running on its segment. A variable so tests can shorten it.
var commitReadWait = 5 * time.Second

// reopenReadWait is the longest a reopen waits for the statements running
// on the old instance before it stops them. It is also how long a try of
// a read runs before losing it to a reopen counts as a long one, which is
// read again once. A variable so tests can shorten it.
var reopenReadWait = 5 * time.Second

// commitGate keeps a segment's commits and reads apart (#449). A COMMIT
// that runs out of memory while it writes the WAL takes its rows out of
// the table again, and DuckDB frees them under a read that has already
// reached them, which crashes the process: duckdb/duckdb#30370, open and in
// 2.0.1 too. The gate can go once the DuckDB that Logpond uses has the fix.
//
// A commit closes the gate and waits for the reads running, and reads
// that come then wait behind it, so neither many short reads nor steady
// commits keep the other waiting: a gate that opens lets in every read
// that waits, and the next commit waits for those. After commitReadWait
// the commit goes ahead beside the reads left, and the gate opens. A read
// that outlasted one wait is not waited for again, so a slow search costs
// ingest one wait, however many commits it runs beside.
//
// What is left is a read of more than commitReadWait beside a commit
// that runs out of memory.
//
// Lock order: a commit waits with no lock held, and takes mu with the
// gate closed. A read enters last, once it has its connection and is in
// the readGate, and waits for nothing until it leaves.
type commitGate struct {
	mu      sync.Mutex
	cur     *commitHold            // the commit that closed the gate, nil while it is open
	running map[*gateRead]struct{} // reads that entered
	waiting []*gateRead            // reads behind the closed gate, in order
}

type gateRead struct {
	admitted  chan struct{} // closed when a waiting read may run
	in        bool
	outlasted bool        // a commit or a reopen has waited for it in vain
	stop      func()      // ends its statement, for a reopen
	stopped   bool        // stop was called
	hold      *commitHold // the commit that waits for it
}

// commitHold is one commit's turn at the gate.
type commitHold struct {
	reads  int           // reads it still waits for
	idle   chan struct{} // closed when reads reaches 0
	done   chan struct{} // closed when the gate opens again
	beside bool          // the wait ran out: it commits beside the reads left
}

// enter counts the caller as a running read, once the gate is open.
// waited reports whether it had to wait. It returns ctx's error if ctx
// ends first.
func (g *commitGate) enter(ctx context.Context, r *gateRead) (_ *gateRead, waited bool, err error) {
	g.mu.Lock()
	if g.cur == nil {
		g.admitLocked(r)
		g.mu.Unlock()
		return r, false, nil
	}
	r.admitted = make(chan struct{})
	g.waiting = append(g.waiting, r)
	g.mu.Unlock()
	select {
	case <-r.admitted:
		return r, true, nil
	case <-ctx.Done():
	}
	g.mu.Lock()
	in := r.in
	for i, w := range g.waiting {
		if w == r {
			g.waiting = append(g.waiting[:i], g.waiting[i+1:]...)
			break
		}
	}
	g.mu.Unlock()
	if in {
		g.leave(r)
	}
	return nil, true, ctx.Err()
}

func (g *commitGate) admitLocked(r *gateRead) {
	if g.running == nil {
		g.running = map[*gateRead]struct{}{}
	}
	r.in = true
	g.running[r] = struct{}{}
	if r.admitted != nil {
		close(r.admitted)
	}
}

// stopReads ends the statements of the running reads that something has
// waited for already, or of all of them. A read that has left is not
// running: rows it returned are never cut short.
func (g *commitGate) stopReads(all bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for r := range g.running {
		if (all || r.outlasted) && !r.stopped && r.stop != nil {
			r.outlasted, r.stopped = true, true
			r.stop()
		}
	}
}

// leave ends a read that entered.
func (g *commitGate) leave(r *gateRead) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.running, r)
	if h := r.hold; h != nil {
		r.hold = nil
		if h.reads--; h.reads == 0 {
			close(h.idle)
		}
	}
}

// hold closes the gate for a commit and waits for the running reads that
// no commit has waited for yet, for at most limit; with a limit of 0 it
// waits for none. The caller releases what it returns, and commits only
// if holds then says so: open ends a wait early, and so does stopped,
// which is asked once the gate is closed. The error is ctx's.
func (g *commitGate) hold(ctx context.Context, limit time.Duration, stopped func() bool) (*commitHold, error) {
	t := time.NewTimer(limit)
	defer t.Stop()
	h := &commitHold{idle: make(chan struct{}), done: make(chan struct{})}
	g.mu.Lock()
	for g.cur != nil {
		other := g.cur.done
		g.mu.Unlock()
		select {
		case <-other:
		case <-t.C:
			h.beside = true
			return h, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		g.mu.Lock()
	}
	g.cur = h
	for r := range g.running {
		if !r.outlasted {
			r.hold = h
			h.reads++
		}
	}
	if h.reads == 0 {
		g.mu.Unlock()
		return h, nil
	}
	g.mu.Unlock()
	if stopped() {
		g.release(h)
		return h, nil
	}
	select {
	case <-h.idle:
		return h, nil
	case <-h.done:
		return h, nil
	case <-ctx.Done():
		g.release(h)
		return nil, ctx.Err()
	case <-t.C:
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cur != h || h.reads == 0 {
		return h, nil
	}
	h.beside = true
	for r := range g.running {
		if r.hold == h && limit > 0 {
			r.outlasted = true
		}
	}
	g.openLocked()
	return h, nil
}

// holds reports whether h's commit may run: no read it waited for runs,
// and none starts until release, or its wait ran out.
func (g *commitGate) holds(h *commitHold) bool {
	if h == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cur == h || h.beside
}

// release opens the gate after h's commit, unless it is open already.
func (g *commitGate) release(h *commitHold) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cur == h {
		g.openLocked()
	}
}

// quiet reports whether h still holds the gate and no read runs, not
// even one that was waited for before.
func (g *commitGate) quiet(h *commitHold) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cur == h && len(g.running) == 0
}

// slow reports whether a read runs that was waited for in vain, so
// waiting for quiet would be in vain too.
func (g *commitGate) slow() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for r := range g.running {
		if r.outlasted {
			return true
		}
	}
	return false
}

// open opens the gate whatever holds it, for a freeze, a reopen or a
// close, which must not wait for a commit that waits or for reads behind
// it. The caller holds the connection's mu, so no commit is running.
func (g *commitGate) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cur != nil {
		g.openLocked()
	}
}

func (g *commitGate) openLocked() {
	h := g.cur
	g.cur = nil
	for r := range g.running {
		r.hold = nil
	}
	for _, r := range g.waiting {
		g.admitLocked(r)
	}
	g.waiting = nil
	close(h.done)
}

// holdCommits is commitGate.hold for a write to a database file. left is
// what remains of the write's wait. At a stop it waits for no read.
func (c *Connection) holdCommits(ctx context.Context, left *time.Duration) (*commitHold, error) {
	limit := *left
	if ingest.Stopping(ctx) {
		limit = 0
	}
	start := time.Now()
	h, err := c.commits.hold(ctx, limit, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.closed || c.ck.stopping || c.frozen.Load()
	})
	*left = max(0, *left-time.Since(start))
	return h, err
}

// readLife is what the tries of one read share, in their context: a read
// that a commit or a reopen has waited for once is not waited for again
// when it is read again.
type readLife struct {
	entered   time.Time // when this try's statement could start, zero before
	outlasted bool
	stopped   bool // a reopen stopped this try
}

type readLifeKey struct{}

// enterRead takes a read that holds its connection through both gates.
// stop ends the read's statement; a reopen calls it (stopReads). The
// caller calls leave once its statement is done, which reports whether
// stop was called. Nobody commits to an in-memory connection beside its
// reads.
func (c *Connection) enterRead(ctx context.Context, stop func()) (leave func() (stopped bool), err error) {
	if err := c.reads.enter(ctx); err != nil {
		return nil, err
	}
	if c.path == "" {
		return func() bool { c.reads.leave(); return false }, nil
	}
	life, _ := ctx.Value(readLifeKey{}).(*readLife)
	if life == nil {
		life = &readLife{}
	}
	r, waited, err := c.commits.enter(ctx, &gateRead{stop: stop, outlasted: life.outlasted})
	if err == nil && waited && c.reopening() {
		// The reopen waits for this read's connection: the read lets go
		// of it and runs on the new instance (readRetrying).
		c.commits.leave(r)
		err = sql.ErrConnDone
	}
	if err != nil {
		c.reads.leave()
		return nil, err
	}
	life.entered = time.Now()
	return func() bool {
		c.commits.leave(r)
		c.reads.leave()
		// Nothing changes r once it has left.
		life.outlasted, life.stopped = r.outlasted, r.stopped
		return r.stopped
	}, nil
}

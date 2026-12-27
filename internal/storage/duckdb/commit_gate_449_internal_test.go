package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

func neverStopped() bool { return false }

func enterGate(t *testing.T, g *commitGate) *gateRead {
	t.Helper()
	r, _, err := g.enter(context.Background(), &gateRead{})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func holdGate(t *testing.T, g *commitGate, limit time.Duration) (*commitHold, time.Duration) {
	t.Helper()
	start := time.Now()
	h, err := g.hold(context.Background(), limit, neverStopped)
	if err != nil {
		t.Fatal(err)
	}
	if !g.holds(h) {
		t.Fatal("the commit may not run")
	}
	return h, time.Since(start)
}

const longWait = 30 * time.Second

func (g *commitGate) counts() (running, waiting int, closed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.running), len(g.waiting), g.cur != nil
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(longWait); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("never: %s", what)
		}
	}
}

// A commit waits for the limit once, however many slow reads there are,
// and no later commit waits for the same reads (#449).
func TestCommitGate_SlowReadsAreWaitedForOnce(t *testing.T) {
	var g commitGate
	slow := []*gateRead{enterGate(t, &g), enterGate(t, &g)}
	const limit = 100 * time.Millisecond
	h, d := holdGate(t, &g, limit)
	if !h.beside || d < limit || d > 20*limit {
		t.Fatalf("beside %v after %v, want true after %v", h.beside, d, limit)
	}
	if _, _, closed := g.counts(); closed {
		t.Error("reads still wait once the commit goes ahead")
	}
	g.release(h)
	for range 5 {
		h, _ := holdGate(t, &g, longWait)
		if h.beside {
			t.Fatal("a later commit waited for them again")
		}
		g.release(h)
	}
	// Another slow read is waited for, the first two still are not.
	third := enterGate(t, &g)
	if h, _ := holdGate(t, &g, limit); !h.beside {
		t.Error("a new slow read was not waited for")
	}
	for _, r := range append(slow, third) {
		g.leave(r)
	}
	if running, waiting, closed := g.counts(); running+waiting != 0 || closed {
		t.Errorf("left: %d running, %d waiting, closed %v", running, waiting, closed)
	}
}

func TestCommitGate_ManyShortReadsDontHoldACommit(t *testing.T) {
	var g commitGate
	quit := make(chan struct{})
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for {
				select {
				case <-quit:
					return
				default:
				}
				r, _, _ := g.enter(context.Background(), &gateRead{})
				time.Sleep(time.Millisecond)
				g.leave(r)
			}
		})
	}
	defer func() { close(quit); wg.Wait() }()
	for i := range 100 {
		h, _ := holdGate(t, &g, longWait)
		if running, _, _ := g.counts(); h.beside || running != 0 {
			t.Fatalf("commit %d: beside %v, %d reads running", i, h.beside, running)
		}
		g.release(h)
	}
}

func TestCommitGate_SteadyCommitsDontHoldReads(t *testing.T) {
	var g commitGate
	for range 100 {
		h, _ := holdGate(t, &g, longWait)
		got := make(chan *gateRead, 1)
		go func() {
			r, _, _ := g.enter(context.Background(), &gateRead{})
			got <- r
		}()
		eventually(t, "the read waits", func() bool { _, w, _ := g.counts(); return w == 1 })
		g.release(h)
		// The next commit comes at once, and still finds the read ahead.
		next := make(chan *commitHold, 1)
		go func() {
			h, _ := g.hold(context.Background(), longWait, neverStopped)
			next <- h
		}()
		r := <-got
		select {
		case <-next:
			// Only right when the commit came after the read had left.
			t.Fatal("the next commit passed a read that waited before it")
		case <-time.After(time.Millisecond):
		}
		g.leave(r)
		g.release(<-next)
	}
}

func TestCommitGate_CancelledLeaveAtOnce(t *testing.T) {
	var g commitGate
	running := enterGate(t, &g)
	ctx, cancel := context.WithCancel(context.Background())
	held := make(chan error, 1)
	go func() {
		_, err := g.hold(ctx, longWait, neverStopped)
		held <- err
	}()
	eventually(t, "the commit waits", func() bool { _, _, closed := g.counts(); return closed })

	rctx, rcancel := context.WithCancel(context.Background())
	read := make(chan error, 1)
	go func() {
		_, _, err := g.enter(rctx, &gateRead{})
		read <- err
	}()
	eventually(t, "the read waits", func() bool { _, w, _ := g.counts(); return w == 1 })
	rcancel()
	if err := <-read; !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled read: %v", err)
	}
	if _, waiting, _ := g.counts(); waiting != 0 {
		t.Error("the cancelled read still waits")
	}
	cancel()
	if err := <-held; !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled commit: %v", err)
	}
	if _, _, closed := g.counts(); closed {
		t.Error("the cancelled commit left the gate closed")
	}
	// The read it waited for can still be waited for, and ends a wait
	// when it leaves.
	time.AfterFunc(20*time.Millisecond, func() { g.leave(running) })
	if h, _ := holdGate(t, &g, longWait); h.beside {
		t.Error("the wait didn't end with the read")
	}
}

// No read that a commit has not waited for runs while the gate is held.
func TestCommitGate_Exclusive(t *testing.T) {
	var g commitGate
	var inside, outlasted atomic.Int64
	quit := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			rnd := rand.New(rand.NewSource(int64(i)))
			for {
				select {
				case <-quit:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rnd.Intn(3000))*time.Microsecond)
				if r, _, err := g.enter(ctx, &gateRead{}); err == nil {
					inside.Add(1)
					time.Sleep(time.Duration(rnd.Intn(2000)) * time.Microsecond)
					inside.Add(-1)
					g.leave(r)
				}
				cancel()
			}
		})
	}
	rnd := rand.New(rand.NewSource(99))
	for range 2000 {
		h, _ := g.hold(context.Background(), time.Duration(rnd.Intn(4000))*time.Microsecond, neverStopped)
		g.mu.Lock()
		slow := 0
		for r := range g.running {
			if r.outlasted {
				slow++
			}
		}
		if g.cur == h && slow != len(g.running) {
			t.Errorf("%d reads run beside the commit, %d of them waited for before", len(g.running), slow)
		}
		g.mu.Unlock()
		if n := inside.Load(); !h.beside && slow == 0 && n != 0 {
			t.Errorf("%d reads run beside the commit", n)
		}
		if h.beside {
			outlasted.Add(1)
		}
		if rnd.Intn(10) == 0 {
			g.open()
		}
		g.release(h)
	}
	close(quit)
	wg.Wait()
	if running, waiting, closed := g.counts(); running+waiting != 0 || closed {
		t.Errorf("left: %d running, %d waiting, closed %v", running, waiting, closed)
	}
	t.Logf("%d of 2000 waits ran out", outlasted.Load())
}

func gateConn(t *testing.T, wait time.Duration) *Connection {
	t.Helper()
	old := commitReadWait
	commitReadWait = wait
	c, err := OpenWith(context.Background(), filepath.Join(t.TempDir(), "s.duckdb"), OpenOptions{MemoryLimit: "128MB", MaxThreads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); commitReadWait = old })
	if err := c.InsertBatch(context.Background(), gateEvents(0)); err != nil {
		t.Fatal(err)
	}
	return c
}

func gateEvents(size int) []ingest.Event {
	evs := make([]ingest.Event, 10)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: time.Now(), Source: "s", Message: fmt.Sprint(i) + strings.Repeat("x", size)}
	}
	return evs
}

// slowReads starts two reads that stay in their statement until the
// returned end runs, which returns what each counted. The pool has one
// more connection for searches.
func slowReads(t *testing.T, c *Connection) (end func() []int64) {
	t.Helper()
	release, started := make(chan struct{}), make(chan struct{}, 2)
	block := func() {
		started <- struct{}{}
		<-release
	}
	queryAttemptHook, countReadHook = block, block
	var wg sync.WaitGroup
	got := make([]int64, 2)
	const q = "SELECT count(*) FROM events"
	ctx := context.Background()
	wg.Go(func() {
		rows, err := c.Query(ctx, q)
		if err != nil {
			t.Error("Query:", err)
			return
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			_ = rows.Scan(&got[0])
		}
	})
	wg.Go(func() {
		var err error
		if got[1], err = c.CountUnordered(ctx, q); err != nil {
			t.Error("CountUnordered:", err)
		}
	})
	for range 2 {
		<-started
	}
	queryAttemptHook, countReadHook = nil, nil
	var once sync.Once
	end = func() []int64 {
		once.Do(func() { close(release) })
		wg.Wait()
		return got
	}
	t.Cleanup(func() { end() })
	return end
}

func (c *Connection) gateClosed() bool { _, _, closed := c.commits.counts(); return closed }

// Every way to read an open segment is in the gate for its statement and
// out of it afterwards, while the caller still has the rows.
func TestCommitGate_EveryRead(t *testing.T) {
	c := gateConn(t, longWait)
	ctx := context.Background()
	inside := 0
	look := func() { inside, _, _ = c.commits.counts() }
	queryAttemptHook, countReadHook, queryReadHook = look, look, look
	defer func() { queryAttemptHook, countReadHook, queryReadHook = nil, nil, nil }()
	const q = "SELECT count(*) FROM events"
	check := func(what string, err error) {
		t.Helper()
		after, _, _ := c.commits.counts()
		if err != nil || inside != 1 || after != 0 {
			t.Errorf("%s: %d in the gate during the statement, %d after it, %v", what, inside, after, err)
		}
		inside = 0
	}
	rows, err := c.Query(ctx, q)
	check("Query", err)
	_ = rows.Close()
	_, err = c.CountUnordered(ctx, q)
	check("CountUnordered", err)
	check("QueryUnordered", c.QueryUnordered(ctx, func(r *sql.Rows) error {
		for r.Next() {
		}
		return r.Err()
	}, q))
	_, err = c.CountUnordered(ctx, "SELECT error('no')")
	if err == nil {
		t.Error("no error")
	}
	check("a failed read", nil)
}

// With no time left, as at a shutdown, a commit goes ahead at once and
// the reads count as not waited for.
func TestCommitGate_NoTimeLeft(t *testing.T) {
	var g commitGate
	r := enterGate(t, &g)
	if h, d := holdGate(t, &g, 0); !h.beside || d > time.Second {
		t.Errorf("beside %v after %v", h.beside, d)
	}
	if r.outlasted {
		t.Error("the read counts as waited for")
	}
	g.leave(r)
}

// A write waits for searches for the limit, once, holding no lock, and
// the searches still answer.
func TestInsertBatch_WaitsForReads(t *testing.T) {
	const wait = 300 * time.Millisecond
	c := gateConn(t, wait)
	end := slowReads(t, c)
	insert := func(ctx context.Context) time.Duration {
		start := time.Now()
		if err := c.InsertBatch(ctx, gateEvents(0)); err != nil {
			t.Error(err)
		}
		return time.Since(start)
	}
	took := make(chan time.Duration, 1)
	go func() { took <- insert(context.Background()) }()
	eventually(t, "the write waits", c.gateClosed)
	if !c.mu.TryLock() {
		t.Error("mu is held while the write waits")
	} else {
		c.mu.Unlock()
	}
	if d := <-took; d < wait {
		t.Errorf("the write waited %v, want %v", d, wait)
	}
	commitReadWait = longWait
	for range 3 {
		if d := insert(context.Background()); d > longWait/2 {
			t.Errorf("a later write waited %v for the same searches", d)
		}
	}
	for i, n := range end() {
		if n < 10 || n%10 != 0 {
			t.Errorf("search %d counted %d", i, n)
		}
	}
}

// A freeze, a reopen, a close and a shutdown don't wait for a write that
// waits for searches.
func TestInsertBatch_WaitEndsForOthers(t *testing.T) {
	ctx := context.Background()
	waiting := func(t *testing.T, c *Connection) chan error {
		done := make(chan error, 1)
		go func() { done <- c.InsertBatch(ctx, gateEvents(0)) }()
		eventually(t, "the write waits", c.gateClosed)
		return done
	}
	within := func(t *testing.T, done chan error) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(longWait):
			t.Fatal("still waiting")
			return nil
		}
	}
	t.Run("freeze", func(t *testing.T) {
		c := gateConn(t, time.Hour)
		r, _, _ := c.commits.enter(ctx, &gateRead{})
		done := waiting(t, c)
		if err := c.Freeze(ctx); err != nil {
			t.Fatal(err)
		}
		if err := within(t, done); !errors.Is(err, ErrFrozen) {
			t.Errorf("the write: %v", err)
		}
		c.commits.leave(r)
	})
	t.Run("reopen", func(t *testing.T) {
		c := gateConn(t, time.Hour)
		r, _, _ := c.commits.enter(ctx, &gateRead{})
		done := waiting(t, c)
		// This search waits behind the write with a connection of the
		// instance that the reopen waits for.
		n := make(chan int64, 1)
		go func() {
			got, err := c.CountUnordered(ctx, "SELECT count(*) FROM events")
			if err != nil {
				t.Error(err)
			}
			n <- got
		}()
		eventually(t, "the search waits", func() bool { _, w, _ := c.commits.counts(); return w == 1 })
		c.mu.Lock()
		gen := c.ck.gen
		c.mu.Unlock()
		reopened := make(chan error, 1)
		go func() { reopened <- c.reopen(ctx, gen) }()
		if err := within(t, reopened); err != nil {
			t.Fatal(err)
		}
		c.commits.leave(r)
		if err := within(t, done); err != nil {
			t.Error(err)
		}
		if got := <-n; got != 10 && got != 20 {
			t.Errorf("the search counted %d", got)
		}
	})
	t.Run("close", func(t *testing.T) {
		c := gateConn(t, time.Hour)
		r, _, _ := c.commits.enter(ctx, &gateRead{})
		done := waiting(t, c)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := within(t, done); !errors.Is(err, errClosed) {
			t.Errorf("the write: %v", err)
		}
		c.commits.leave(r)
	})
	t.Run("cancelled", func(t *testing.T) {
		c := gateConn(t, time.Hour)
		r, _, _ := c.commits.enter(ctx, &gateRead{})
		defer c.commits.leave(r)
		cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		if err := c.InsertBatch(cctx, gateEvents(0)); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the write: %v", err)
		}
		if c.gateClosed() {
			t.Error("it left the gate closed")
		}
	})
}

// A commit that runs out of memory waited for the searches that ran, and
// those behind it answer from the reopened segment.
func TestInsertBatch_FailedCommitBesideReads(t *testing.T) {
	ctx := context.Background()
	c := gateConn(t, longWait)
	failed := 0
	for i := range 20 {
		end := slowReads(t, c)
		c.mu.Lock()
		c.inTx = func() {
			if running, _, closed := c.commits.counts(); running != 0 || !closed {
				t.Errorf("%d searches run beside the commit", running)
			}
			_, _ = c.db.ExecContext(ctx, fmt.Sprintf("SET GLOBAL memory_limit='%dKB'", 3000+i*100))
		}
		c.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- c.InsertBatch(ctx, gateEvents(200_000)) }()
		eventually(t, "the write waits", c.gateClosed)
		behind := make(chan int64, 1)
		go func() {
			n, err := c.CountUnordered(ctx, "SELECT count(*) FROM events WHERE length(message) < 100")
			if err != nil && !strings.Contains(err.Error(), "memory") {
				t.Error("a search behind the commit:", err)
			}
			behind <- n
		}()
		eventually(t, "a search waits", func() bool { _, w, _ := c.commits.counts(); return w == 1 })
		for k, n := range end() {
			if n < 10 || n%10 != 0 {
				t.Errorf("search %d counted %d", k, n)
			}
		}
		err := <-done
		<-behind
		c.mu.Lock()
		c.inTx = nil
		c.mu.Unlock()
		if _, serr := c.DB().ExecContext(ctx, "SET GLOBAL memory_limit='128MB'"); serr != nil {
			t.Fatal(serr)
		}
		var ce *commitError
		if errors.As(err, &ce) {
			failed++
		} else if err != nil {
			t.Fatal(err)
		}
		n, err := c.CountUnordered(ctx, "SELECT count(*) FROM events WHERE length(message) < 100")
		if err != nil || n != 10 {
			t.Fatalf("%d of the first 10 events, %v", n, err)
		}
	}
	if failed == 0 {
		t.Error("no commit ran out of memory")
	}
	t.Logf("%d of 20 commits failed", failed)
}

package query

import (
	"context"
	"testing"
	"time"
)

// #269: waiting on another request's match-cache build, and a removal
// during a build.

// awaitEnv is an executor with a match cache and nothing else, and a
// request's context.
func awaitEnv(firstWait time.Duration) (*Executor, *matchCache, *session, context.Context) {
	p := newGrantPool(1 << 20)
	c := newMatchCache(p, 1<<20)
	e := &Executor{sealed: &sealedReads{opts: SealedReadOptions{Limit: 1 << 20, FirstWait: firstWait}, pool: p, matches: c}}
	sess := &session{e: e}
	return e, c, sess, context.WithValue(context.Background(), sessionKey{}, sess)
}

// A waiter waits for another request's build at most what is left of
// its first-wait cap, then goes on without it; once the cap is spent it
// does not wait again.
func TestAwaitMatch_WaitRunsOut(t *testing.T) {
	e, c, sess, ctx := awaitEnv(100 * time.Millisecond)
	key := matchKey{seg: "s", file: "f", where: "w"}
	b, _, _ := c.begin(key)
	defer c.finish(key, b, nil)
	start := time.Now()
	m, err := e.awaitMatch(ctx, key, waitBuild)
	if m != nil || err != nil {
		t.Fatalf("got %v, %v; want no entry and no error once the wait runs out", m, err)
	}
	if took := time.Since(start); took < 100*time.Millisecond {
		t.Errorf("waited %v, want the cap's 100ms", took)
	}
	if got := time.Duration(sess.buildWaited.Load()); got < 100*time.Millisecond {
		t.Errorf("build waits %v, want at least the cap", got)
	}
	start = time.Now()
	if m, err := e.awaitMatch(ctx, key, waitBuild); m != nil || err != nil {
		t.Fatalf("second wait: %v, %v", m, err)
	}
	if took := time.Since(start); took > 50*time.Millisecond {
		t.Errorf("second wait took %v, want none once the cap is spent", took)
	}
	if m, err := e.awaitMatch(ctx, key, noWait); m != nil || err != nil {
		t.Errorf("no wait: %v, %v", m, err)
	}
}

// A build that fails busy answers busy to a waiter that has spent its
// cap (here on another segment's build) and has had no grant; a waiter
// with time left, or one already granted, goes on without the entry.
func TestAwaitMatch_BusyAfterAFullWait(t *testing.T) {
	for _, c := range []struct {
		name    string
		spent   bool
		granted bool
		want    error
	}{
		{"cap spent", true, false, ErrSealedReadsBusy},
		{"time left", false, false, nil},
		{"granted", true, true, nil},
	} {
		e, mc, sess, ctx := awaitEnv(time.Hour)
		sess.granted.Store(c.granted)
		key := matchKey{seg: "s", file: "f", where: "w"}
		b, _, _ := mc.begin(key)
		type res struct {
			m   *matchEntry
			err error
		}
		got := make(chan res, 1)
		go func() {
			m, err := e.awaitMatch(ctx, key, waitBuild)
			got <- res{m, err}
		}()
		deadline := time.Now().Add(5 * time.Second)
		for mc.waiting.Load() != 1 {
			if time.Now().After(deadline) {
				t.Fatalf("%s: not waiting", c.name)
			}
			time.Sleep(time.Millisecond)
		}
		if c.spent {
			sess.buildWaited.Add(int64(time.Hour)) // another segment's wait
		}
		mc.finish(key, b, ErrSealedReadsBusy)
		r := <-got
		if r.m != nil || r.err != c.want {
			t.Errorf("%s: %v, %v; want no entry and %v", c.name, r.m, r.err, c.want)
		}
	}
}

// A removal between a build's begin and its store: nothing is stored,
// the hold the store took is dropped, and the segment's generation goes
// with the build.
func TestMatchCache_RemovalDuringTheBuild(t *testing.T) {
	p := newGrantPool(1000)
	c := newMatchCache(p, 8000)
	ctx := context.Background()
	key := matchKey{seg: "s", file: "f", where: "w"}
	for _, over := range []bool{false, true} {
		if _, err := p.acquire(ctx, &poolQueue{}, 600, 0, 1, 0); err != nil {
			t.Fatal(err)
		}
		b, gen, ok := c.begin(key)
		if !ok {
			t.Fatal("a build in flight")
		}
		c.forget("s")
		if over {
			c.storeOver(key, gen)
			p.release(600)
		} else if kept := c.store(key, gen, matchRows{base: 10, pos: []uint32{1, 2}, ms: []int32{0, 10}}, 600); !kept {
			p.release(600)
		}
		c.finish(key, b, nil)
		if m, _ := c.lookup(key); m != nil {
			t.Errorf("over=%v: an entry stored after the removal", over)
		}
		if got, held := p.inUse(), p.heldBytes(); got != 0 || held != 0 {
			t.Errorf("over=%v: in use %d, held %d, want 0", over, got, held)
		}
		if len(c.gens) != 0 || len(c.refs) != 0 || len(c.builds) != 0 {
			t.Errorf("over=%v: gens %v refs %v builds %d left", over, c.gens, c.refs, len(c.builds))
		}
	}
}

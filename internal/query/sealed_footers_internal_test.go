package query

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #304: a request's parsed footers, its reservation and the give-back.

// footerSession is a session on an executor with a pool of limit bytes,
// holding a reservation of reserved bytes on an open instance, as after
// a statement that parsed a file.
func footerSession(t *testing.T, limit, reserved int64) (*Executor, *session) {
	t.Helper()
	e := NewExecutor(nil, nil, nil)
	if err := e.SetSealedReads(SealedReadOptions{Limit: limit, MaxThreads: 4, Floor: 64_000_000}); err != nil {
		t.Fatal(err)
	}
	ctx, done := e.withSession(context.Background())
	t.Cleanup(done)
	s := sessionFrom(ctx)
	p := e.sealed.pool
	if _, err := p.acquireShape(context.Background(), &poolQueue{}, reserved, reserved, 0, 1, 0); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	if _, err := s.reader(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.parsed = map[string]parsedFile{"/f.parquet": {key: "k1", bytes: reserved}}
	s.parsedBytes = reserved
	p.reserve(&s.res, reserved, s.gen)
	s.mu.Unlock()
	return e, s
}

// wholePool starts a statement that needs the whole pool and returns
// its result.
func wholePool(p *grantPool) <-chan error {
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := p.acquireShape(ctx, &poolQueue{}, p.limit, p.limit, 0, 1, 0)
		if err == nil {
			p.release(p.limit)
		}
		done <- err
	}()
	return done
}

func grantedWithin(t *testing.T, done <-chan error, d time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("head: %v", err)
		}
	case <-time.After(d):
		t.Fatalf("head not granted within %s", d)
	}
}

// An idle session gives its reservation back to a head that needs it:
// its instance is closed first, then the bytes released.
func TestSession_GiveBackIdle(t *testing.T) {
	e, s := footerSession(t, 100*mib, 40*mib)
	var reasons []string
	var mu sync.Mutex
	hook := func(r string) { mu.Lock(); reasons = append(reasons, r); mu.Unlock() }
	footerCloseHook.Store(&hook)
	t.Cleanup(func() { footerCloseHook.Store(nil) })
	grantedWithin(t, wholePool(e.sealed.pool), time.Second)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil || s.parsed != nil || s.parsedBytes != 0 {
		t.Fatalf("instance %v, parsed %v (%d bytes) after the give-back", s.conn, s.parsed, s.parsedBytes)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reasons) != 1 || reasons[0] != closeReclaimed {
		t.Fatalf("closes %v, want one reclaim", reasons)
	}
	if got := e.sealed.pool.reservedBytes(); got != 0 {
		t.Fatalf("reserved %d after the give-back", got)
	}
}

// A running session is not asked; the head is granted once its
// statement ends and the session releases (its next no-wait try, or
// the give-back when it is idle again).
func TestSession_GiveBackWaitsForRunning(t *testing.T) {
	e, s := footerSession(t, 100*mib, 40*mib)
	s.mu.Lock()
	s.running.Store(true)
	done := wholePool(e.sealed.pool)
	time.Sleep(20 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("granted while the holder runs a statement")
	default:
	}
	s.running.Store(false)
	// The statement's release dispatches; here nothing was granted, so
	// kick as its release would.
	s.unlock()
	e.sealed.pool.kick()
	grantedWithin(t, done, time.Second)
}

// R5.1: giveBack sets giveBackWanted before its TryLock, and unlock
// looks at the flag after unlocking, so the give-back is never lost
// whichever runs first. The head needs the whole pool (t0 = 0).
func TestSession_GiveBackInterleavings(t *testing.T) {
	t.Run("try lock fails, holder unlocks after", func(t *testing.T) {
		e, s := footerSession(t, 100*mib, 40*mib)
		// The holder is in a brief lock (shaping, an exit path).
		s.mu.Lock()
		done := wholePool(e.sealed.pool)
		// Wait for the give-back to find the lock held and set the flag.
		deadline := time.Now().Add(time.Second)
		for !s.giveBackWanted.Load() {
			if time.Now().After(deadline) {
				t.Fatal("no give-back asked")
			}
			time.Sleep(time.Millisecond)
		}
		// And for its pending mark to clear (TryLock failed).
		for {
			e.sealed.pool.mu.Lock()
			pending := s.res.pending
			e.sealed.pool.mu.Unlock()
			if !pending {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("give-back still pending")
			}
			time.Sleep(time.Millisecond)
		}
		s.unlock()
		grantedWithin(t, done, time.Second)
		if e.sealed.pool.reservedBytes() != 0 {
			t.Fatal("reservation kept")
		}
	})
	t.Run("holder unlocks, give-back in the gap", func(t *testing.T) {
		e, s := footerSession(t, 100*mib, 40*mib)
		t.Cleanup(func() { unlockGapHook.Store(nil) })
		s.mu.Lock()
		var done <-chan error
		var once sync.Once
		// Between the holder's Unlock and its look at the flag, the
		// head arrives and its give-back runs whole: the lock is free.
		hook := func(x *session) {
			if x != s {
				return
			}
			once.Do(func() {
				done = wholePool(e.sealed.pool)
				deadline := time.Now().Add(time.Second)
				for e.sealed.pool.reservedBytes() != 0 && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
			})
		}
		unlockGapHook.Store(&hook)
		s.unlock()
		grantedWithin(t, done, time.Second)
	})
	t.Run("flag set, then holder unlocks before the try", func(t *testing.T) {
		e, s := footerSession(t, 100*mib, 40*mib)
		t.Cleanup(func() { giveBackGapHook.Store(nil) })
		s.mu.Lock()
		set := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		hook := func(*session) {
			once.Do(func() {
				close(set)
				<-release
			})
		}
		giveBackGapHook.Store(&hook)
		done := wholePool(e.sealed.pool)
		<-set
		// The flag is set; the holder unlocks and acts on it before the
		// give-back tries the lock.
		s.unlock()
		close(release)
		grantedWithin(t, done, time.Second)
		if e.sealed.pool.reservedBytes() != 0 {
			t.Fatal("reservation kept")
		}
	})
}

// A first parse is kept only when its parsed copy can be reserved from
// free bytes with no statement waiting, within the budget; otherwise
// the instance closes (not_kept). The invariant holds throughout.
func TestSession_KeepFromFree(t *testing.T) {
	f := &footer{key: "k1", footerBytes: mib}
	p304 := parsedFooterBytes(mib)
	run := func(t *testing.T, limit int64, setup func(e *Executor) func()) (kept bool, reserved int64) {
		t.Helper()
		e := NewExecutor(nil, nil, nil)
		if err := e.SetSealedReads(SealedReadOptions{Limit: limit, MaxThreads: 4, Floor: 64_000_000}); err != nil {
			t.Fatal(err)
		}
		ctx, done := e.withSession(context.Background())
		defer done()
		s := sessionFrom(ctx)
		pool := e.sealed.pool
		// The statement's own grant, still out when the footer is kept.
		if _, err := pool.acquireShape(ctx, s.queue, 10*mib, 10*mib, 0, 1, 0); err != nil {
			t.Fatal(err)
		}
		cleanup := func() {}
		if setup != nil {
			cleanup = setup(e)
		}
		s.mu.Lock()
		if _, err := s.reader(ctx); err != nil {
			t.Fatal(err)
		}
		s.afterRunLocked(ctx, "/f.parquet", f, false, true, true, nil, s.gen)
		_, kept = s.parsed["/f.parquet"]
		s.mu.Unlock()
		reserved = pool.reservedBytes()
		pool.release(10 * mib)
		cleanup()
		return kept, reserved
	}
	t.Run("idle", func(t *testing.T) {
		if kept, r := run(t, 100*mib, nil); !kept || r != p304 {
			t.Fatalf("kept %v, reserved %d; want kept with %d", kept, r, p304)
		}
	})
	t.Run("waiting", func(t *testing.T) {
		kept, r := run(t, 100*mib, func(e *Executor) func() {
			done := wholePool(e.sealed.pool)
			deadline := time.Now().Add(time.Second)
			for !e.sealed.pool.waitingForTest() && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			return func() { grantedWithin(t, done, time.Second) }
		})
		if kept || r != 0 {
			t.Fatalf("kept %v, reserved %d with a statement waiting", kept, r)
		}
	})
	t.Run("no_room", func(t *testing.T) {
		if kept, r := run(t, 10*mib+p304-1, nil); kept || r != 0 {
			t.Fatalf("kept %v, reserved %d without room", kept, r)
		}
	})
	t.Run("budget", func(t *testing.T) {
		footerBudgetForTest.Store(p304 - 1)
		defer footerBudgetForTest.Store(0)
		if kept, r := run(t, 100*mib, nil); kept || r != 0 {
			t.Fatalf("kept %v, reserved %d past the budget", kept, r)
		}
	})
}

// A statement that did not run, ran out of memory, was cancelled or
// ends its session (a histogram fill) keeps nothing it parsed.
func TestSession_NoKeepAfterFailure(t *testing.T) {
	f := &footer{key: "k1", footerBytes: mib}
	for _, c := range []struct {
		name   string
		ran    bool
		noKeep bool
		err    error
		cancel bool
	}{
		{"not_run", false, false, nil, false},
		{"oom", true, false, errForcedOOM, false},
		{"cancelled", true, false, nil, true},
		{"no_keep", true, true, nil, false},
	} {
		e := NewExecutor(nil, nil, nil)
		if err := e.SetSealedReads(SealedReadOptions{Limit: 100 * mib, MaxThreads: 4, Floor: 64_000_000}); err != nil {
			t.Fatal(err)
		}
		ctx, done := e.withSession(context.Background())
		s := sessionFrom(ctx)
		sctx, cancel := context.WithCancel(ctx)
		if c.cancel {
			cancel()
		}
		s.mu.Lock()
		if _, err := s.reader(ctx); err != nil {
			t.Fatal(err)
		}
		s.afterRunLocked(sctx, "/f.parquet", f, false, c.ran, !c.noKeep, c.err, s.gen)
		_, kept := s.parsed["/f.parquet"]
		s.mu.Unlock()
		cancel()
		if kept || e.sealed.pool.reservedBytes() != 0 {
			t.Errorf("%s: kept %v, reserved %d", c.name, kept, e.sealed.pool.reservedBytes())
		}
		done()
	}
}

// A first parse after the instance was closed (a recycle, a facet
// reset, or the request's end) keeps nothing; the invariant holds.
func TestSession_KeepRacingClose(t *testing.T) {
	e := NewExecutor(nil, nil, nil)
	if err := e.SetSealedReads(SealedReadOptions{Limit: 100 * mib, MaxThreads: 4, Floor: 64_000_000}); err != nil {
		t.Fatal(err)
	}
	p := e.sealed.pool
	ctx, done := e.withSession(context.Background())
	s := sessionFrom(ctx)
	f := &footer{key: "k1", footerBytes: mib}

	for _, c := range []struct {
		name  string
		close func()
	}{
		{"recycle", func() { s.closeInstanceLocked(closeRecycle) }},
		{"end", func() { s.closed = true; s.closeInstanceLocked("") }},
	} {
		if _, err := p.acquireShape(ctx, s.queue, 10*mib, 10*mib, 0, 1, 0); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		if _, err := s.reader(ctx); err != nil {
			t.Fatal(err)
		}
		gen := s.gen
		c.close()
		s.afterRunLocked(ctx, "/f.parquet", f, false, true, true, nil, gen)
		s.mu.Unlock()
		p.release(10 * mib)
		if p.reservedBytes() != 0 || p.inUse() != 0 {
			t.Fatalf("%s: reserved %d, in use %d", c.name, p.reservedBytes(), p.inUse())
		}
	}
	done()
}

// A key change for a path closes the instance before the statement,
// releasing the reservation.
func TestSession_KeyChangeCloses(t *testing.T) {
	e, s := footerSession(t, 100*mib, 10*mib)
	s.mu.Lock()
	gen := s.gen
	parsed := s.beforeRunLocked("/f.parquet", &footer{key: "k2", footerBytes: mib})
	s.mu.Unlock()
	if parsed || s.gen == gen {
		t.Fatalf("parsed %v, gen %d (was %d): want a close", parsed, s.gen, gen)
	}
	if e.sealed.pool.reservedBytes() != 0 {
		t.Fatal("reservation kept after the key change")
	}
}

// A statement that panics closes the instance: whatever it parsed is
// neither recorded nor counted.
func TestSession_PanicCloses(t *testing.T) {
	_, s := footerSession(t, 100*mib, 10*mib)
	s.mu.Lock()
	gen := s.gen
	func() {
		defer func() { _ = recover() }()
		s.runLocked(func() { panic("statement") })
	}()
	closed, running, newGen := s.conn == nil, s.running.Load(), s.gen
	s.mu.Unlock()
	if !closed || running || newGen == gen {
		t.Fatalf("closed %v, running %v, gen %d (was %d): want the instance closed", closed, running, newGen, gen)
	}
}

// DuckDB's footer cache trusts a file whose mtime, in whole seconds,
// has not changed: a replacement at the same path with the same mtime
// reads the old footer until the instance closes. This is why the
// session closes its instance on a key change.
func TestSession_FooterCacheNeedsKeyCheck(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "f.parquet")
	ctx := context.Background()
	write := func(rows int, at time.Time) {
		db, err := duckdb.Open(ctx, "", "64MB")
		if err != nil {
			t.Fatal(err)
		}
		tmp := path + ".tmp"
		if _, err := db.DB().ExecContext(ctx, "COPY (SELECT range AS a FROM range("+itoa(rows)+")) TO '"+tmp+"' (FORMAT parquet)"); err != nil {
			t.Fatal(err)
		}
		_ = db.Close()
		if err := os.Rename(tmp, path); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-time.Minute).Truncate(time.Second)
	write(10, old)
	e := NewExecutor(nil, nil, nil)
	sctx, done := e.withSession(ctx)
	defer done()
	s := sessionFrom(sctx)
	count := func() int64 {
		s.mu.Lock()
		defer s.mu.Unlock()
		db, err := s.reader(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		if err := db.Conn().QueryRowContext(ctx, "SELECT count(*) FROM read_parquet('"+path+"')").Scan(&n); err != nil {
			return -1
		}
		return n
	}
	if n := count(); n != 10 {
		t.Fatalf("first read: %d rows", n)
	}
	write(20, old)
	if n := count(); n == 20 {
		t.Skip("DuckDB re-read the footer of a same-mtime replacement; the key check is still kept")
	}
	s.mu.Lock()
	s.closeInstanceLocked(closeKeyChange)
	s.mu.Unlock()
	if n := count(); n != 20 {
		t.Fatalf("after the close: %d rows, want 20", n)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

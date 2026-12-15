package query

import (
	"context"
	"sync/atomic"
)

// Parsed footers within a request (#304). A request's instance keeps
// parquet_metadata_cache on, so a file's footer is parsed once per
// instance rather than twice per statement. The parsed copy lives
// outside DuckDB's memory_limit, about 3.4 times the footer on disk.
// While a statement runs it is not counted, as before #304; a parsed
// copy the request keeps after the statement is counted against the
// pool, as the request's reservation, until its instance closes. The
// request keeps it only when it can reserve it from free bytes with no
// statement waiting, within the budget; otherwise the instance closes.
//
// The session closes its instance (and so releases its reservation):
//   - before a file not yet parsed would take its parsed footers past
//     the budget (recycle)
//   - when a path's key changes (another file under the path)
//   - after a first parse it cannot keep, a cancelled statement, or a
//     failed SET
//   - on facet_scan's resets
//   - when it holds a reservation and its next grant would wait or get
//     fewer threads than without it (drop)
//   - when the pool asks for its reservation while it is idle (reclaim)
//   - when the request ends

// parsedFile is a file parsed in a session's instance.
type parsedFile struct {
	key string
	// bytes is its parsed size counted in the reservation.
	bytes int64
}

// parsedFooterBytes is a footer's parsed size in DuckDB, from its size
// on disk: 3.35-3.38 times at 1,755, 7,143 and 14,286 row groups.
func parsedFooterBytes(raw int64) int64 { return raw * 34 / 10 }

// minFooterBudget is the least a request's parsed footers may take:
// three 1KB full hours at the smallest pool (#304).
const minFooterBudget int64 = 32 << 20

// footerBudgetForTest, when positive, replaces the budget (tests).
var footerBudgetForTest atomic.Int64

// unboundedFooterBudget is the budget without a pool.
const unboundedFooterBudget int64 = 64 << 20

// footerBudget is how many bytes of parsed footers a request's instance
// keeps: L_read / 8, at least 32MiB; 64MiB without a pool. With a pool, a file
// whose parsed copy alone is over it is not kept.
func (e *Executor) footerBudget() int64 {
	if b := footerBudgetForTest.Load(); b > 0 {
		return b
	}
	if e.sealed == nil {
		return unboundedFooterBudget
	}
	return max(e.sealed.opts.Limit/8, minFooterBudget)
}

// Reasons the session closes its instance, in its Debug line.
const (
	closeRecycle   = "recycle"
	closeKeyChange = "key_change"
	closeNotKept   = "not_kept"
	closeCancel    = "cancel"
	closeSetFailed = "set_failed"
	closeFacet     = "facet_reset"
	closeDrop      = "drop"
	closeReclaimed = "reclaimed"
)

// footerCloseHook, when set, sees each close of a session's instance
// before the request's end, with its reason (tests and the
// measurement). Give-backs close instances on their own goroutines.
var footerCloseHook atomic.Pointer[func(reason string)]

// runLocked runs a statement with mu held, marked running. A statement
// that panics closes the instance: whatever it parsed is neither
// recorded nor counted, so the instance must not outlive it.
func (s *session) runLocked(run func()) {
	finished := false
	defer func() {
		s.running.Store(false)
		if !finished {
			s.closeInstanceLocked(closeCancel)
		}
	}()
	s.running.Store(true)
	run()
	finished = true
}

// closeInstanceLocked closes the session's instance and forgets its
// parsed footers, releasing their reservation; the spill folder stays.
// The next statement opens a new instance. Called with mu held.
func (s *session) closeInstanceLocked(reason string) {
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
	had := len(s.parsed)
	s.parsed = nil
	s.parsedBytes = 0
	s.gen++
	if sr := s.e.sealed; sr != nil {
		sr.pool.unreserve(&s.res)
	}
	if had > 0 && reason != "" {
		s.e.logger.Debug("sealed reader dropped its footers", "reason", reason, "files", had)
	}
	if fn := footerCloseHook.Load(); fn != nil && reason != "" {
		(*fn)(reason)
	}
}

// closeLocked is facet_scan's reset: it closes the instance.
func (s *session) closeLocked() { s.closeInstanceLocked(closeFacet) }

// Hooks for tests of the give-back's interleavings: unlockGapHook runs
// between unlock's Unlock and its look at giveBackWanted; giveBackGapHook
// between giveBack's setting it and its TryLock.
var (
	unlockGapHook   atomic.Pointer[func(*session)]
	giveBackGapHook atomic.Pointer[func(*session)]
)

func runGapHook(h *atomic.Pointer[func(*session)], s *session) {
	if fn := h.Load(); fn != nil {
		(*fn)(s)
	}
}

// unlock unlocks mu and then acts on a give-back the pool asked for
// while the lock was held: it takes the lock again if it can and gives
// the reservation back when a waiter still wants it, or kicks the pool.
// Every unlock of mu goes through it. The flag is read after unlocking
// and giveBack sets it before trying the lock, so whichever runs last
// sees the other's action.
func (s *session) unlock() {
	for {
		s.mu.Unlock()
		runGapHook(&unlockGapHook, s)
		if !s.giveBackWanted.Load() || !s.mu.TryLock() {
			// Clear, or someone else holds the lock: its unlock looks.
			return
		}
		if s.giveBackWanted.Swap(false) {
			s.wantedLocked()
		}
	}
}

// wantedLocked gives the reservation back if a waiter still wants it,
// or kicks the pool so the head is granted what fits. With mu held.
func (s *session) wantedLocked() {
	sr := s.e.sealed
	if sr == nil {
		return
	}
	if !s.closed && s.conn != nil && !s.running.Load() && sr.pool.wantsReclaim(&s.res) {
		s.closeInstanceLocked(closeReclaimed)
		return
	}
	sr.pool.kick()
}

// reclaimable is the pool's test for asking for the reservation.
func (s *session) reclaimable() bool {
	return !s.running.Load() && !s.giveBackWanted.Load()
}

// giveBack is the pool asking for the reservation of generation gen: it
// closes the instance, then releases the bytes. It is skipped when the
// session is running a statement, closed, or on another instance; when
// the lock is held, the holder's unlock acts on the flag.
func (s *session) giveBack(r *poolReservation, gen uint64) {
	pool := s.e.sealed.pool
	s.giveBackWanted.Store(true)
	runGapHook(&giveBackGapHook, s)
	if !s.mu.TryLock() {
		tracePool("skip_trylock", 0)
		pool.giveBackSkipped(r)
		return
	}
	s.giveBackWanted.Store(false)
	if skip := s.giveBackSkipLocked(gen); skip != "" {
		tracePool(skip, 0)
		pool.giveBackSkipped(r)
		s.unlock()
		return
	}
	s.closeInstanceLocked(closeReclaimed)
	s.unlock()
}

// giveBackSkipLocked is why a give-back of generation gen is skipped,
// or "".
func (s *session) giveBackSkipLocked(gen uint64) string {
	switch {
	case s.running.Load():
		return "skip_running"
	case s.closed || s.conn == nil:
		return "skip_closed"
	case s.gen != gen:
		return "skip_generation"
	}
	return ""
}

// shapeFooter is called before a statement on path's file, under the
// session's lock: it closes the instance first when the path's key
// changed, or when parsing this file would take the parsed footers past
// the budget. It returns what the session holds reserved.
func (s *session) shapeFooter(path string, f *footer) int64 {
	s.mu.Lock()
	defer s.unlock()
	if pf, ok := s.parsed[path]; ok && pf.key != f.key {
		s.closeInstanceLocked(closeKeyChange)
	}
	if _, ok := s.parsed[path]; !ok && s.parsedBytes > 0 && s.parsedBytes+parsedFooterBytes(f.footerBytes) > s.e.footerBudget() {
		s.closeInstanceLocked(closeRecycle)
	}
	return s.parsedBytes
}

// beforeRunLocked checks the instance just before a statement runs,
// with mu held: a key change closes it. parsed reports whether the
// file is parsed already.
func (s *session) beforeRunLocked(path string, f *footer) (parsed bool) {
	if pf, ok := s.parsed[path]; ok && pf.key != f.key {
		s.closeInstanceLocked(closeKeyChange)
	}
	if _, ok := s.parsed[path]; ok {
		if sr := s.e.sealed; sr != nil {
			sr.pool.touchReservation(&s.res)
		}
		return true
	}
	return false
}

// afterRunLocked records what a statement that ran on generation gen
// left in the instance, with mu held. Nothing is recorded when the
// statement closed the instance (facet_scan's reset), or when it did not
// run (ran false). A cancelled statement closes the instance. A file
// the statement parsed is kept if keep allows (a statement whose
// session ends after it does not keep), and its parsed copy can be
// reserved from free bytes, with no statement waiting, within the
// budget; otherwise, or when the statement ran out of memory (its retry
// needs the whole pool), the instance closes. err is the statement's.
func (s *session) afterRunLocked(ctx context.Context, path string, f *footer, parsed, ran, keep bool, err error, gen uint64) {
	if s.gen != gen || s.closed || s.conn == nil {
		return
	}
	if ctx.Err() != nil {
		s.closeInstanceLocked(closeCancel)
		return
	}
	if parsed || !ran {
		return
	}
	p := parsedFooterBytes(f.footerBytes)
	sr := s.e.sealed
	if !keep || isOOM(err) || sr != nil && (s.parsedBytes+p > s.e.footerBudget() || !sr.pool.reserveFree(&s.res, p, gen)) {
		s.closeInstanceLocked(closeNotKept)
		return
	}
	if s.parsed == nil {
		s.parsed = map[string]parsedFile{}
	}
	s.parsed[path] = parsedFile{key: f.key, bytes: p}
	s.parsedBytes += p
}

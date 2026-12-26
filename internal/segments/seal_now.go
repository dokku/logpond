package segments

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/dokku/logpond/internal/catalog"
)

// Sealing on demand (#392).
//
// SealNow asks the seal loop to seal every open segment now, without
// waiting for its window to close, and waits for the outcome. The seals
// run on the seal loop through sealOne, one at a time like any other,
// so they keep the seal's limits, checks, catalog write and the archive
// and retention that follow from a sealed row. A seal already running
// is joined. Once the current window has sealed, its new events go to
// a late segment, <window>-late-<n> (#229), which is itself an open
// segment that the next SealNow seals.
//
// Files in the active format that no open segment holds (a seal whose
// catalog write could not be confirmed, a reopen that has not succeeded,
// a queued leftover job) are not sealed here: SealNow reports each one
// as failed with its reason instead of answering that nothing is open.

// ErrManagerClosing is SealNow's answer once Close has begun or the seal
// loop has stopped, and for a call that shutdown ended while it waited.
var ErrManagerClosing = errors.New("the segment manager is shutting down")

// maxSealCalls is how many SealNow calls may be unfinished at once. They
// share the same seals, so more of them only hold connections and write
// audit entries.
const maxSealCalls = 16

// ErrTooManySealCalls is SealNow's answer while maxSealCalls calls are
// unfinished. The refused call asks for no seal.
var ErrTooManySealCalls = fmt.Errorf("%d calls are already waiting for the seals to finish", maxSealCalls)

// SealStatus is how a segment's seal on demand ended.
type SealStatus string

const (
	// SealStatusSealed: the segment was sealed; Segment is its row.
	SealStatusSealed SealStatus = "sealed"
	// SealStatusEmpty: the segment held no events, so there was nothing
	// to seal; its files and row were removed.
	SealStatusEmpty SealStatus = "empty"
	// SealStatusFailed: the segment was not sealed; Err says why. It
	// stays open and searchable unless Err says otherwise.
	SealStatusFailed SealStatus = "failed"
)

// SealResult is one segment's outcome of SealNow.
type SealResult struct {
	ID      string
	Status  SealStatus
	Segment catalog.Segment // the sealed row, for SealStatusSealed
	Err     error
}

// SealWatch follows one SealNow call to its end, which can come after
// the caller has gone, so the audit log can record every seal a request
// caused, and says who called. Either func may be nil. Neither is called for a call that
// waits for no seal: one that is refused, or that finds nothing open.
type SealWatch struct {
	// Caller names who calls, for that caller's share of the budget for
	// calls that seal nothing (sealBudget).
	Caller string
	// Accepted gets the ids the call waits for, before SealNow waits.
	// Ended waits for it to return, on the seal loop, so it must not
	// wait for a seal.
	Accepted func(ids []string)
	// Ended gets every segment's outcome once, when the last one is
	// known, or with ErrManagerClosing when shutdown ends the call first:
	// the results then still say which segments had sealed. It runs
	// before SealNow returns to a caller still waiting, and before
	// RunSealLoop or Close returns.
	Ended func(results []SealResult, err error)
}

// sealRequest is one SealNow call waiting for its segments' outcomes.
type sealRequest struct {
	watch   SealWatch
	ids     []string               // the ids of results, oldest first
	results map[string]*SealResult // id -> outcome, nil until known
	left    int
	// sealFailed is set when a segment the call waited for was not
	// sealed. The leftovers it only reports do not set it.
	sealFailed bool
	share      *sealShare // what the call took from the budget is given back to
	// accepted is closed once watch.Accepted has returned.
	accepted chan struct{}
	done     chan struct{}
	closed   bool // ended by shutdown
}

// SealNow seals every open segment (the current window's, a closed
// window's still in its seal grace, and late segments) and the ones
// already sealing, oldest first, and returns one result per segment,
// sorted the same way. Unsealed files that no open segment holds are
// reported as failed with their reason. It returns no results and no
// error when there is nothing to seal. The seal loop (RunSealLoop) runs
// the seals; when ctx ends first SealNow returns ctx's error, and the
// seals it asked for still run, followed by watch. Once Close has begun
// or the seal loop has stopped, it returns ErrManagerClosing, and while
// maxSealCalls calls are unfinished, ErrTooManySealCalls. Once too many
// recent calls of watch.Caller failed or found nothing to seal it
// returns a *SealBudgetError.
func (m *Manager) SealNow(ctx context.Context, watch SealWatch) ([]SealResult, error) {
	m.mu.Lock()
	if m.closing || m.sealLoopStopped {
		m.mu.Unlock()
		return nil, ErrManagerClosing
	}
	req := &sealRequest{watch: watch, results: map[string]*SealResult{},
		accepted: make(chan struct{}), done: make(chan struct{})}
	for id := range m.active {
		req.results[id] = nil
	}
	for id := range m.sealing {
		req.results[id] = nil
	}
	req.left = len(req.results)
	m.addLeftoversLocked(req)
	// A call whose caller has gone counts until its seals end.
	if req.left > 0 && len(m.sealWaiters) >= maxSealCalls {
		m.mu.Unlock()
		return nil, ErrTooManySealCalls
	}
	share, err := m.sealBudget.take(watch.Caller)
	if err != nil {
		m.mu.Unlock()
		return nil, err
	}
	req.share = share
	if len(req.results) == 0 {
		m.mu.Unlock()
		return nil, nil
	}
	req.ids = sortedKeys(req.results)
	if req.left == 0 {
		out := req.collect()
		m.mu.Unlock()
		return out, nil
	}
	for id := range m.active {
		m.sealWant[id] = true
	}
	m.sealWaiters = append(m.sealWaiters, req)
	m.mu.Unlock()
	req.accept()
	m.logger.Info("sealing the open segments on demand", "ids", req.ids)

	select {
	case m.kick <- struct{}{}:
	default:
	}
	select {
	case <-req.done:
	case <-ctx.Done():
		// req stays in m.sealWaiters, so its watch learns the outcome.
		return nil, ctx.Err()
	}
	if req.closed {
		return nil, ErrManagerClosing
	}
	return req.collect(), nil
}

// addLeftoversLocked records, as failed, the files in the active format
// that hold events no open segment holds, for the ids req does not
// already wait for (#392). m.mu is held.
func (m *Manager) addLeftoversLocked(req *sealRequest) {
	add := func(id, why string) {
		if _, ok := req.results[id]; ok {
			return
		}
		req.results[id] = &SealResult{ID: id, Status: SealStatusFailed,
			Err: fmt.Errorf("segment %s was not sealed: %s", id, why)}
	}
	for id := range m.sealUnresolved {
		add(id, "the catalog write of its earlier seal could not be confirmed; the seal loop resolves it on a later pass")
	}
	for id, seg := range m.reopenPending {
		add(id, fmt.Sprintf("its earlier seal failed and so did reopening it (%v); the seal loop retries the reopen", seg.reopenErr))
	}
	for id := range m.openPending {
		add(id, "its reopen at startup is waiting for free disk")
	}
	for id := range m.unopened {
		add(id, "it could not be opened with the memory Logpond has; the Admin view and the log say what to do")
	}
	for id := range m.queued {
		add(id, "a leftover job (a copy check or a late seal) for its files is queued on the seal loop; run the seal again once it has run")
	}
	// A reserved late file's seal does not own its window's files, so
	// m.queued leaves it out.
	reserved := func(j leftoverJob) {
		if j.kind == jobSealReserved {
			add(j.lid, "it holds leftover events whose seal is queued on the seal loop; run the seal again once it has run")
		}
	}
	for _, j := range m.queue {
		reserved(j)
	}
	if m.running != nil {
		reserved(*m.running)
	}
}

// accept tells the call's watch what it waits for, and then lets its
// outcome be told, also when the watch panics.
func (r *sealRequest) accept() {
	defer close(r.accepted)
	if r.watch.Accepted != nil {
		r.watch.Accepted(append([]string(nil), r.ids...))
	}
}

// collect returns the outcomes in order, once every one is known.
func (r *sealRequest) collect() []SealResult {
	out := make([]SealResult, 0, len(r.ids))
	for _, id := range r.ids {
		out = append(out, *r.results[id])
	}
	return out
}

// endSealRequests tells each finished call's watch its outcome and then
// lets its caller go. The calls have left m.sealWaiters, so nothing else
// changes them. A call that joined a seal about to end can still be in
// its watch's Accepted, which is waited for, so the audit log gets the
// request before its outcome (#415). m.mu must not be held: the watch
// writes to the catalog.
func endSealRequests(reqs []*sealRequest) {
	for _, r := range reqs {
		<-r.accepted
		if r.watch.Ended != nil {
			var err error
			if r.closed {
				err = ErrManagerClosing
			}
			r.watch.Ended(r.collect(), err)
		}
		close(r.done)
	}
}

func sortedKeys(set map[string]*SealResult) []string {
	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sortSegmentIDs(ids)
	return ids
}

// sortSegmentIDs sorts file ids oldest first: by window, and a window's
// late segments after it by number, so <w>-late-10 follows <w>-late-2.
func sortSegmentIDs(ids []string) {
	sort.Slice(ids, func(i, j int) bool {
		wi, ni := lateOrder(ids[i])
		wj, nj := lateOrder(ids[j])
		if wi != wj {
			return wi < wj
		}
		if ni != nj {
			return ni < nj
		}
		return ids[i] < ids[j]
	})
}

func lateOrder(id string) (string, int) {
	if w, n, ok := ParseLateID(id); ok {
		return w, n
	}
	return id, 0
}

// wantedSeals returns the ids a SealNow call has asked to seal, for one
// seal pass. Ids asked for during the pass wait for the next one.
func (m *Manager) wantedSeals() map[string]bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.sealWant) == 0 {
		return nil
	}
	want := make(map[string]bool, len(m.sealWant))
	for id := range m.sealWant {
		want[id] = true
	}
	return want
}

// waitedForLocked reports whether a SealNow call waits for id's
// outcome; m.mu is held.
func (m *Manager) waitedForLocked(id string) bool {
	for _, w := range m.sealWaiters {
		if r, ok := w.results[id]; ok && r == nil {
			return true
		}
	}
	return false
}

// reportSeal hands the outcome of sealOne(id), err, to the SealNow calls
// waiting for id. want is the pass's snapshot of the requested ids. When
// id is not in it and is still open, a request made since is kept for
// the next pass instead of taking this outcome; when id is in it, a
// request made just after the attempt takes the attempt's outcome.
func (m *Manager) reportSeal(ctx context.Context, id string, err error, want map[string]bool) {
	m.mu.Lock()
	if !m.waitedForLocked(id) {
		if want[id] {
			delete(m.sealWant, id)
		}
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()
	res := m.sealResult(ctx, id, err)
	m.mu.Lock()
	if _, open := m.active[id]; open && !want[id] && m.sealWant[id] {
		m.mu.Unlock()
		return
	}
	delete(m.sealWant, id)
	if res.Status == SealStatusEmpty {
		// An empty window has no row left, so its next event opens the
		// window itself. An empty late segment keeps its window's mark:
		// the window is still sealed, and the next event opens another.
		delete(m.sealedOnDemand, id)
	}
	ended := m.resolveWaitersLocked(id, res)
	m.mu.Unlock()
	endSealRequests(ended)
}

// sealResult is the outcome of sealOne(id), err. A nil err with the
// segment still open means sealOne did not seal it.
func (m *Manager) sealResult(ctx context.Context, id string, err error) SealResult {
	res := SealResult{ID: id, Status: SealStatusFailed}
	switch {
	case errors.Is(err, errSealDelayed):
		res.Err = fmt.Errorf("segment %s was not sealed: %w; it stays open and the seal loop retries it", id, err)
	case errors.Is(err, errSealHandedOff):
		res.Err = fmt.Errorf("segment %s was not sealed under its own id: its catalog row is no longer active, so its events are sealed into a late segment in the background", id)
	case err != nil && m.isUnresolved(id):
		res.Err = fmt.Errorf("segment %s: the catalog write of its seal could not be confirmed (%w); the seal loop resolves it on a later pass, and it is not open for writes meanwhile", id, err)
	case err != nil:
		res.Err = fmt.Errorf("sealing segment %s failed: %w", id, err)
	case m.isOpen(id):
		res.Err = fmt.Errorf("segment %s was not sealed; it stays open", id)
	default:
		row, rerr := m.getSegment(context.WithoutCancel(ctx), id)
		switch {
		case errors.Is(rerr, sql.ErrNoRows):
			res.Status = SealStatusEmpty
		case rerr != nil:
			// The seal committed; only the report lacks its row.
			res.Status = SealStatusSealed
			res.Segment = catalog.Segment{ID: id, State: catalog.StateSealed}
			m.logger.Warn("reading a segment sealed on demand", "id", id, "err", rerr)
		case row.State == catalog.StateActive:
			// sealOne left it alone: it was no longer open, or Close began.
			res.Err = fmt.Errorf("segment %s was not sealed: it was no longer open", id)
		default:
			res.Status = SealStatusSealed
			res.Segment = row
		}
	}
	return res
}

// failWanted fails, for the SealNow calls waiting, every id of want the
// pass did not seal, with cause.
func (m *Manager) failWanted(want, reported map[string]bool, cause string) {
	m.mu.Lock()
	var ended []*sealRequest
	for id := range want {
		if reported[id] {
			continue
		}
		delete(m.sealWant, id)
		ended = append(ended, m.resolveWaitersLocked(id, SealResult{ID: id, Status: SealStatusFailed,
			Err: fmt.Errorf("segment %s was not sealed: %s", id, cause)})...)
	}
	m.mu.Unlock()
	endSealRequests(ended)
}

// resolveWaitersLocked records res for every waiting call that wants
// res.ID and has no outcome for it yet, and returns the calls that now
// have every outcome, for endSealRequests; m.mu is held.
func (m *Manager) resolveWaitersLocked(id string, res SealResult) []*sealRequest {
	var ended []*sealRequest
	kept := m.sealWaiters[:0]
	for _, w := range m.sealWaiters {
		if r, ok := w.results[id]; ok && r == nil {
			cp := res
			w.results[id] = &cp
			w.left--
			w.sealFailed = w.sealFailed || res.Status == SealStatusFailed
		}
		if w.left == 0 {
			if !w.sealFailed {
				w.share.giveBack()
			}
			ended = append(ended, w)
			continue
		}
		kept = append(kept, w)
	}
	m.sealWaiters = kept
	return ended
}

// failAllWaitersLocked fails what every waiting call still waits for as
// shutting down, when Close begins or the seal loop stops, and returns
// the calls for endSealRequests; m.mu is held.
func (m *Manager) failAllWaitersLocked() []*sealRequest {
	ended := m.sealWaiters
	for _, w := range ended {
		for id, r := range w.results {
			if r != nil {
				continue
			}
			err := fmt.Errorf("segment %s was not sealed: %w", id, ErrManagerClosing)
			if _, ok := m.sealUnresolved[id]; ok {
				err = fmt.Errorf("segment %s: the catalog write of its seal could not be confirmed before shutdown; the next start resolves it", id)
			}
			w.results[id] = &SealResult{ID: id, Status: SealStatusFailed, Err: err}
		}
		w.closed = true
	}
	m.sealWaiters = nil
	m.sealWant = map[string]bool{}
	return ended
}

// startSealRequests lets SealNow calls in as the seal loop starts.
func (m *Manager) startSealRequests() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sealLoopStopped = false
}

// stopSealRequests ends the waiting calls and refuses new ones as the
// seal loop stops: no pass would run their seals.
func (m *Manager) stopSealRequests() {
	m.mu.Lock()
	m.sealLoopStopped = true
	ended := m.failAllWaitersLocked()
	m.mu.Unlock()
	endSealRequests(ended)
}

func (m *Manager) isOpen(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.active[id]
	return ok
}

func (m *Manager) isUnresolved(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.sealUnresolved[id]
	return ok
}

// markSealedOnDemand sets or clears window's mark as sealed on demand
// while current, for warnReopened's Info line.
func (m *Manager) markSealedOnDemand(window string, on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if on {
		m.sealedOnDemand[window] = true
	} else {
		delete(m.sealedOnDemand, window)
	}
}

// takeSealedOnDemand reports, once, whether window was sealed on demand
// while it was the current window (warnReopened's Info line).
func (m *Manager) takeSealedOnDemand(window string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	ok := m.sealedOnDemand[window]
	delete(m.sealedOnDemand, window)
	return ok
}

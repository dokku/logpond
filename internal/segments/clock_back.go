package segments

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
)

// The clock going back into a sealed window (#229).
//
// The current window takes writes under its own id only while its
// catalog row is active (or it has none) and the manager does not hold
// it as sealing, parked, waiting for a reopen or queued for recovery.
// Otherwise, the clock having gone back into a window that already
// sealed, its events go to a late segment, <window>-late-<n>: a full
// active segment with its own files and active row, covering the
// window, which seals into its own Parquet once the window has closed.
// The window's own row, Parquet and archive are never touched.

// currentTarget returns the segment that takes the current window's
// writes, on its full memory limit: one shrunk while it took none gets
// the limit back here, whatever shrank it (#409).
func (m *Manager) currentTarget(ctx context.Context) (*activeSegment, error) {
	s, err := m.pickTarget(ctx, m.now().UTC())
	if err != nil {
		return nil, err
	}
	if m.isShrunk(s) {
		m.restoreShrunk(ctx, s, false)
	}
	return s, nil
}

// pickTarget picks currentTarget's segment at now: the window's own, or
// its late segment when the window is not writable. The catalog is read
// only when neither is open and the manager holds nothing for the
// window, so the steady state reads nothing, in late mode too.
func (m *Manager) pickTarget(ctx context.Context, now time.Time) (*activeSegment, error) {
	window := m.SegmentID(now)
	m.mu.Lock()
	if s, ok := m.active[window]; ok {
		m.mu.Unlock()
		return s, nil
	}
	if lid, ok := m.lateFor[window]; ok {
		if s, ok := m.active[lid]; ok {
			m.mu.Unlock()
			return s, nil
		}
	}
	reason := ""
	switch {
	case m.sealing[window] != nil, m.sealUnresolved[window] != nil, m.reopenPending[window] != nil, m.retired[window] != nil:
		reason = "sealing"
	case m.unopened[window] != nil:
		reason = "needs memory"
	case m.queued[window]:
		reason = "queued"
	}
	m.mu.Unlock()
	if reason == "" {
		if m.hooks.windowLookup != nil {
			m.hooks.windowLookup(window)
		}
		row, err := m.catalog.GetSegment(ctx, window)
		switch {
		case errors.Is(err, sql.ErrNoRows) || (err == nil && row.State == catalog.StateActive):
			s, oerr := m.openOrCreate(ctx, window)
			switch {
			case errors.Is(oerr, errSealing):
				reason = "sealing"
			case errors.Is(oerr, errQueued):
				reason = "queued"
			case errors.Is(oerr, errIDTaken):
				reason = "imported"
			case needsMemory(oerr):
				reason = "needs memory" // it had waited for disk (#443)
			default:
				return s, oerr
			}
		case err != nil:
			return nil, fmt.Errorf("looking up segment %s: %w", window, err)
		default:
			reason = row.State
		}
	}
	return m.openLate(ctx, window, reason, now)
}

// isTargetLocked reports whether open segment s is the one currentTarget
// picks at now: the current window's own, or its late segment while the
// window's own is not open. m.mu is held.
func (m *Manager) isTargetLocked(s *activeSegment, now time.Time) bool {
	window := m.SegmentID(now)
	return s.id == window || (m.active[window] == nil && m.lateFor[window] == s.id)
}

// restoreShrunk puts a shrunk segment back on its full memory limit, now
// that it takes the current window's writes (#229, #409). A hold in
// progress keeps its cap; releaseHold restores it. again is
// shrinkClosed's re-check after a release that raced the restore: the
// flag is already clear, and the limit is put back if it still is.
//
// holdMu is held from the check until the limit is set, and sealOne
// takes it to start a seal, so a restore never lifts a seal's limit.
func (m *Manager) restoreShrunk(ctx context.Context, s *activeSegment, again bool) {
	m.holdMu.Lock()
	defer m.holdMu.Unlock()
	m.mu.Lock()
	if s.shrunk == again || m.active[s.id] != s {
		m.mu.Unlock()
		return
	}
	s.shrunk = false
	_, held := m.held[s]
	m.mu.Unlock()
	if m.hooks.beforeRestore != nil {
		m.hooks.beforeRestore(s.id)
	}
	if held && m.holdLimit() != "" && m.holdLimit() != m.memoryLimit {
		return
	}
	if err := m.restoreMemoryLimit(ctx, s); err != nil {
		m.logger.Warn("restoring the memory limit of a segment that takes writes again", "id", s.id, "err", err)
		// Still capped: the next flush that writes to it tries again.
		m.markShrunk(s)
	}
}

func (m *Manager) markShrunk(s *activeSegment) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s.shrunk = true
}

// openLate opens the late segment that takes window's writes. Under
// lateMu it first takes an open one, or one whose reopen at startup was
// deferred, and only then picks a new number. A new one is warned about
// and, when the clock went back, counted. When an import takes the id
// before the segment has its row, the next one is tried (#418).
func (m *Manager) openLate(ctx context.Context, window, reason string, now time.Time) (*activeSegment, error) {
	m.lateMu.Lock()
	defer m.lateMu.Unlock()
	for {
		s, err := m.openNextLate(ctx, window, reason, now)
		if !errors.Is(err, errIDTaken) || ctx.Err() != nil {
			return s, err
		}
	}
}

// openNextLate is one try of openLate, with lateMu held.
func (m *Manager) openNextLate(ctx context.Context, window, reason string, now time.Time) (*activeSegment, error) {
	m.mu.Lock()
	if lid, ok := m.lateFor[window]; ok {
		if s, ok := m.active[lid]; ok {
			m.mu.Unlock()
			return s, nil
		}
	}
	pending, pendingN := "", 0
	for id := range m.openPending {
		if w, n, ok := ParseLateID(id); ok && w == window && n > pendingN {
			pending, pendingN = id, n
		}
	}
	m.mu.Unlock()
	if pending != "" {
		if s, err := m.openOrCreate(ctx, pending); !needsMemory(err) {
			return s, err
		}
	}

	if t := m.lateNotBefore(window); m.now().Before(t) {
		return nil, fmt.Errorf("opening a late segment of %s: %w until %s; its events are held and ingest is refused if the buffer fills", window, errTooManyClosed, t.UTC().Format(time.RFC3339))
	}
	known, err := m.knownSegmentIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading the catalog for a late segment of %s: %w", window, err)
	}
	sealed, err := scanIDs(m.sealedDir, ".parquet", "segment-", isSealedID)
	if err != nil {
		return nil, err
	}
	n := 1
	for !m.lateIDFree(lateID(window, n), known, sealed) {
		n++
	}
	lid := lateID(window, n)
	s, err := m.openOrCreate(ctx, lid)
	if err != nil {
		return nil, err
	}
	m.warnReopened(window, lid, reason, now, known)
	return s, nil
}

// lateIDFree reports whether no catalog row, Parquet, file, tombstone or
// segment the manager holds uses late id lid yet. The caller holds
// lateMu, and known and sealed were read under it.
func (m *Manager) lateIDFree(lid string, known, sealed map[string]string) bool {
	if _, ok := known[lid]; ok {
		return false
	}
	if _, ok := sealed[lid]; ok {
		return false
	}
	base := filepath.Join(m.activeDir, lid+".duckdb")
	for _, p := range []string{base, base + ".b", base + tombstoneSuffix, base + ".wal", base + ".b.wal"} {
		if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
			return false
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.active[lid]; ok {
		return false
	}
	if _, ok := m.sealing[lid]; ok {
		return false
	}
	if _, ok := m.reopenPending[lid]; ok {
		return false
	}
	if _, ok := m.sealUnresolved[lid]; ok {
		return false
	}
	if _, ok := m.retired[lid]; ok {
		return false
	}
	return !m.openPending[lid] && m.unopened[lid] == nil && !m.queued[lid]
}

// warnReopened logs a late segment opened for window. When a later
// window is open, sealing or in the catalog, the clock went back: the
// warning says so and the reopen is counted. Otherwise (the window's
// files were removed, say) a neutral line is logged and nothing counted.
func (m *Manager) warnReopened(window, lid, reason string, now time.Time, known map[string]string) {
	newest := m.newestWindowAfter(window, known)
	if newest == "" && m.takeSealedOnDemand(window) {
		// An operator sealed the current window (#392): expected.
		m.logger.Info("the current window was sealed on demand; writing its new events to a late segment",
			"id", window, "late_id", lid)
		return
	}
	if newest == "" {
		m.logger.Warn("the current window is not writable; writing its events to a late segment",
			"id", window, "late_id", lid, "row_state", reason)
		return
	}
	m.logger.Warn("the clock is inside a window that has already sealed; writing its events to a late segment",
		"id", window, "late_id", lid, "row_state", reason, "now", now, "newest_window", newest)
	if m.clockObs != nil {
		m.clockObs.ObserveWindowReopened()
	}
}

// newestWindowAfter returns the latest window, among the segments the
// manager holds and the catalog's ids, that starts after window; "" when
// there is none. Ids are compared by their window, so a late id counts
// as its window.
func (m *Manager) newestWindowAfter(window string, known map[string]string) string {
	start, err := ParseSegmentID(window)
	if err != nil {
		return ""
	}
	var newest time.Time
	consider := func(id string) {
		if t, err := ParseSealedID(id); err == nil && t.After(start) && t.After(newest) {
			newest = t
		}
	}
	m.mu.Lock()
	for _, set := range []map[string]*activeSegment{m.active, m.sealing, m.reopenPending, m.sealUnresolved} {
		for id := range set {
			consider(id)
		}
	}
	m.mu.Unlock()
	for id := range known {
		consider(id)
	}
	if newest.IsZero() {
		return ""
	}
	return newest.UTC().Format(SegmentIDFormat)
}

// noteLateOpen records a late segment just opened as its window's
// current one, unless a higher-numbered one is already. m.mu is held.
func (m *Manager) noteLateOpenLocked(id string) {
	w, n, ok := ParseLateID(id)
	if !ok {
		return
	}
	if cur, ok := m.lateFor[w]; ok {
		if _, cn, _ := ParseLateID(cur); cn > n {
			if _, open := m.active[cur]; open {
				return
			}
		}
	}
	m.lateFor[w] = id
}

// clearLateLocked forgets id as its window's late segment, if it still
// is. m.mu is held.
func (m *Manager) clearLateLocked(id string) {
	if w, _, ok := ParseLateID(id); ok && m.lateFor[w] == id {
		delete(m.lateFor, w)
	}
}

// annotateFor marks each of evs late unless it belongs to seg's own
// window id.
func (m *Manager) annotateFor(seg *activeSegment, evs []ingest.Event) []ingest.Event {
	out := make([]ingest.Event, len(evs))
	for i, ev := range evs {
		if evID := m.SegmentID(ev.Timestamp); evID != seg.id {
			ev = annotateLate(ev, evID)
		}
		out[i] = ev
	}
	return out
}

// fileWindow is the window of file id id: id itself, or a late id's
// window.
func fileWindow(id string) string {
	if w, _, ok := ParseLateID(id); ok {
		return w
	}
	return id
}

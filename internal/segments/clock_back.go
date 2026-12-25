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
// writes: the window's own, or its late segment when the window is not
// writable. The catalog is read only when neither is open and the
// manager holds nothing for the window, so the steady state reads
// nothing, in late mode too.
func (m *Manager) currentTarget(ctx context.Context) (*activeSegment, error) {
	now := m.now().UTC()
	window := m.SegmentID(now)
	m.mu.Lock()
	if s, ok := m.active[window]; ok {
		ahead := s.aheadShrunk && !s.timeStart.After(now)
		m.mu.Unlock()
		if ahead {
			m.restoreAhead(ctx, s, false)
		}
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

// restoreAhead puts a segment shrunk while its window was ahead of the
// clock back on its full memory limit, now that the clock has reached
// its window and it takes the current window's writes (#229). A hold in
// progress keeps its cap; releaseHold restores it. again is
// shrinkClosed's re-check after a release that raced the restore: the
// flags are already clear, and the limit is put back if they still are.
func (m *Manager) restoreAhead(ctx context.Context, s *activeSegment, again bool) {
	m.holdMu.Lock()
	defer m.holdMu.Unlock()
	m.mu.Lock()
	if again {
		if s.shrunk || m.active[s.id] != s {
			m.mu.Unlock()
			return
		}
	} else if !s.aheadShrunk {
		m.mu.Unlock()
		return
	}
	s.aheadShrunk = false
	s.shrunk = false
	_, held := m.held[s]
	m.mu.Unlock()
	if held && m.holdLimit() != "" && m.holdLimit() != m.memoryLimit {
		return
	}
	if err := m.restoreMemoryLimit(ctx, s); err != nil {
		m.logger.Warn("restoring the memory limit of a segment the clock has caught up with", "id", s.id, "err", err)
	}
}

// openLate opens the late segment that takes window's writes. Under
// lateMu it first takes an open one, or one whose reopen at startup was
// deferred, and only then picks a new number. A new one is warned about
// and, when the clock went back, counted.
func (m *Manager) openLate(ctx context.Context, window, reason string, now time.Time) (*activeSegment, error) {
	m.lateMu.Lock()
	defer m.lateMu.Unlock()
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
		return m.openOrCreate(ctx, pending)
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
	return !m.openPending[lid] && !m.queued[lid]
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

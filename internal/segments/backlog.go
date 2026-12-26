package segments

import "time"

// SealBacklog reports the closed windows not yet sealed at now, and how
// far behind the oldest is (#141), for logpond_segment_seals_pending and
// logpond_segment_seal_lag_seconds. It counts:
//
//   - open segments whose window ended at least the seal grace ago,
//     in back-off after a failed seal too;
//   - the segment sealing;
//   - segments whose seal failed and whose reopen failed (reopenPending),
//     seals whose catalog write is unconfirmed (sealUnresolved), and ids
//     whose reopen at startup failed on a full disk (openPending);
//   - closed windows whose files need more memory to open (unopened);
//   - windows with a queued or running late seal (jobLateSeal and
//     jobSealReserved), once per window.
//
// A window's lag runs from its end plus the seal grace; a late seal's
// from when its job was first queued, so leftovers a restart finds of a
// window that ended hours ago don't report hours of lag at once. It
// only copies ids and times under m.mu, for a scrape.
func (m *Manager) SealBacklog(now time.Time) (pending int, lag time.Duration) {
	cutoff := now.UTC().Add(-m.sealGrace)
	since := map[string]time.Time{}
	add := func(key string, t time.Time) {
		if old, ok := since[key]; !ok || t.Before(old) {
			since[key] = t
		}
	}
	m.mu.Lock()
	for id, s := range m.active {
		if !s.timeEnd.After(cutoff) {
			add(id, s.timeEnd.Add(m.sealGrace))
		}
	}
	for _, segs := range []map[string]*activeSegment{m.sealing, m.reopenPending, m.sealUnresolved} {
		for id, s := range segs {
			add(id, s.timeEnd.Add(m.sealGrace))
		}
	}
	for id := range m.openPending {
		if t, err := time.Parse(SegmentIDFormat, fileWindow(id)); err == nil {
			add(id, t.Add(m.window).Add(m.sealGrace))
		} else {
			add(id, now)
		}
	}
	for id := range m.unopened {
		// Only a closed window's: the current one is not due yet.
		if t, err := time.Parse(SegmentIDFormat, fileWindow(id)); err == nil && !t.Add(m.window).After(cutoff) {
			add(id, t.Add(m.window).Add(m.sealGrace))
		}
	}
	jobs := make([]leftoverJob, 0, len(m.queue)+1)
	jobs = append(jobs, m.queue...)
	if m.running != nil {
		jobs = append(jobs, *m.running)
	}
	m.mu.Unlock()
	for _, j := range jobs {
		if j.kind == jobLateSeal || j.kind == jobSealReserved {
			add("late:"+j.window, j.queuedAt)
		}
	}
	for _, t := range since {
		if d := now.Sub(t); d > lag {
			lag = d
		}
	}
	return len(since), lag
}

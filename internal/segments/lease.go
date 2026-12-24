package segments

import (
	"sync"
	"time"
)

// retiredMax is the longest a retired segment stays readable for the
// queries that hold it (#209). Past it the reaper closes it anyway, with
// a warning, so a stuck query never keeps a sealed segment's files.
const retiredMax = 15 * time.Minute

// Lease holds the segment id the manager holds, open, sealing, with an
// unresolved seal or retired, for one query (#209): while the lease
// lasts, a seal that commits retires the segment instead of closing it,
// so the query keeps reading the copy it chose, through the segment's
// reader, until it releases the lease. ok is false when the manager does
// not hold id. A lease never closes anything, and release is safe to
// call more than once.
func (m *Manager) Lease(id string) (release func(), ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var s *activeSegment
	for _, set := range []map[string]*activeSegment{m.active, m.sealing, m.sealUnresolved, m.retired} {
		if x, found := set[id]; found {
			s = x
			break
		}
	}
	if s == nil {
		return nil, false
	}
	if m.hooks.leasesOff {
		return func() {}, true
	}
	if s.rstate == readerClosing {
		if _, retired := m.retired[id]; retired {
			// The reaper is closing it.
			return nil, false
		}
	}
	s.leases++
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			s.leases--
			m.mu.Unlock()
		})
	}, true
}

// reapRetired closes the retired segments no query holds, and those
// retired for retiredMax whatever holds them, or all of them: each
// reader is closed and drained, then the files are removed through the
// tombstone. It runs on the seal loop, at each pass and after each seal,
// and at Close.
func (m *Manager) reapRetired(all bool) {
	now := m.now()
	type reaped struct {
		s      *activeSegment
		leases int
	}
	var segs []reaped
	m.mu.Lock()
	for _, s := range m.retired {
		if s.rstate == readerClosing {
			continue // another pass is closing it
		}
		if all || s.leases == 0 || now.Sub(s.retiredAt) >= retiredMax {
			segs = append(segs, reaped{s: s, leases: s.leases})
			s.setStateLocked(readerClosing)
		}
	}
	m.mu.Unlock()
	for _, r := range segs {
		if r.leases > 0 && !all {
			m.logger.Warn("closing a sealed segment that queries still hold: it was retired too long ago",
				"id", r.s.id, "leases", r.leases, "retired_for", now.Sub(r.s.retiredAt))
		}
		m.closeReader(r.s)
		m.removeSegmentFiles(r.s.id, r.s.conn.Path())
		m.mu.Lock()
		delete(m.retired, r.s.id)
		r.s.setStateLocked(readerNone)
		m.mu.Unlock()
	}
}

package segments

import (
	"context"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// SealingTestHooks are the seams other packages' tests use to hold a
// seal and to widen its switch to the Parquet (#209). Production code
// never sets them.
type SealingTestHooks struct {
	// AfterExport runs once a seal's export has returned.
	AfterExport func(id string)
	// BeforeRetire runs between a seal's catalog write and the
	// segment's retirement.
	BeforeRetire func(id string)
	// LeasesOff makes Lease count nothing, so a seal closes a segment
	// queries still read.
	LeasesOff bool
	// SealLimitSet runs once a seal has set its memory limit, right
	// after the freeze and before the checkpoint at freeze.
	SealLimitSet func(id string)
	// SealReady runs once a seal has let reads go to the segment's
	// reader, after its checkpoint at freeze.
	SealReady func(id string)
}

// SetSealingTestHooks installs h on m. Call it before the seal starts.
func SetSealingTestHooks(m *Manager, h SealingTestHooks) {
	m.hooks.afterExport = h.AfterExport
	m.hooks.beforeRetire = h.BeforeRetire
	m.hooks.leasesOff = h.LeasesOff
	m.hooks.sealLimitSet = h.SealLimitSet
	m.hooks.sealReady = h.SealReady
}

// SealingReaderMemoryForTest is what the reader of the segment id holds
// now; ok is false while it has none.
func SealingReaderMemoryForTest(m *Manager, id string) (n int64, ok bool) {
	m.mu.Lock()
	s := m.sealing[id]
	if s == nil {
		s = m.retired[id]
	}
	m.mu.Unlock()
	if s == nil {
		return 0, false
	}
	s.rd.mu.Lock()
	r := s.rd.r
	s.rd.mu.Unlock()
	if r == nil {
		return 0, false
	}
	n, err := r.MemoryBytes(context.Background())
	return n, err == nil
}

// SealingConnForTest is the writer of the sealing segment id, or nil,
// for a measurement that samples the seal instance's memory.
func SealingConnForTest(m *Manager, id string) *duckdb.Connection {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.sealing[id]; ok {
		return s.conn
	}
	return nil
}

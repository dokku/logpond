package segments

import (
	"context"

	"github.com/dokku/logpond/internal/catalog"
)

// sealCounts counts a frozen segment's events per minute and level for
// the catalog to store with its seal (#130). A failure is logged and
// the segment seals without counts; histograms then count it from its
// file the first time they need it.
func (m *Manager) sealCounts(ctx context.Context, seg *activeSegment) *catalog.SegmentCounts {
	sc, err := seg.conn.MinuteCounts(ctx)
	if err == nil && m.hooks.minuteCounts != nil {
		err = m.hooks.minuteCounts(seg.id)
	}
	if err != nil {
		m.logger.Warn("sealing segment: counting its events per minute failed; sealing it without the counts",
			"id", seg.id, "err", err)
		return nil
	}
	return &sc
}

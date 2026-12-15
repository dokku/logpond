package main

import (
	"context"
	"log/slog"
)

// countsPruner is the catalog call pruneSegmentCounts makes.
type countsPruner interface {
	PruneSegmentCounts(ctx context.Context) (int64, error)
}

// pruneSegmentCounts removes stored per-minute counts that no longer
// describe their segment's file (#130), such as those an older Logpond
// left for segments it marked lost. Reads ignore them anyway, so a
// failure only warns.
func pruneSegmentCounts(ctx context.Context, cat countsPruner, logger *slog.Logger) {
	n, err := cat.PruneSegmentCounts(ctx)
	switch {
	case err != nil:
		logger.Warn("removing stale segment counts", "err", err)
	case n > 0:
		logger.Info("removed stale segment counts", "segments", n)
	}
}

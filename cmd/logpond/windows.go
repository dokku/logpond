package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/segments"
)

// windowFiller is the catalog calls backfillWindows makes; tests
// replace it to reach the full-disk branch.
type windowFiller interface {
	RepairSegmentTimes(ctx context.Context) (int, error)
	BackfillSegmentWindows(ctx context.Context, derive catalog.WindowFunc) (int, error)
}

// backfillWindows fills the window of catalog rows that have none
// (#231): rows from before migration v9, or ones an older Logpond wrote
// after a downgrade. It runs at startup, after segment_window is parsed
// and before the segment manager, recovery and retention read the
// catalog. On a full disk it warns and startup goes on: such rows read
// their time bounds as their window, and the next start fills them.
//
// Before that it repairs rows whose times lie outside the years the
// catalog sorts (#435), which the window may be taken from, and rows that
// start after they end. On a full disk
// those segments stay hidden from searches until the next start.
func backfillWindows(ctx context.Context, cat windowFiller, window time.Duration, logger *slog.Logger) error {
	n, err := cat.RepairSegmentTimes(ctx)
	switch {
	case err == nil:
		if n > 0 {
			logger.Info("repaired segment times", "segments", n)
		}
	case ctx.Err() != nil:
		return ctx.Err()
	case diskspace.IsFull(err):
		logger.Warn("the disk is full: segment times that searches cannot use are repaired at the next start; until then searches can miss those segments", "err", err)
	default:
		return err
	}
	n, err = cat.BackfillSegmentWindows(ctx, segments.WindowBounds(window))
	switch {
	case err == nil:
		if n > 0 {
			logger.Info("filled segment windows", "segments", n)
		}
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case diskspace.IsFull(err):
		logger.Warn("the disk is full: segment windows are filled at the next start; until then those segments age by their events' times", "err", err)
		return nil
	default:
		return fmt.Errorf("filling segment windows: %w", err)
	}
}

package api

import (
	"context"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/segmentlock"
)

// Evictor enforces the rehydrated-segment TTL described in PRD §7.10.
// Every interval it scans rehydrated rows with evict_after < now and
// removes them. Busy segments are skipped and retried next pass.
type Evictor struct {
	catalog  *catalog.Catalog
	executor *query.Executor
	logger   interface {
		Warn(msg string, args ...any)
		Info(msg string, args ...any)
	}
	now   func() time.Time
	audit *audit.Recorder
}

// EvictorOptions configures an Evictor.
type EvictorOptions struct {
	Catalog  *catalog.Catalog
	Executor *query.Executor
	Logger   interface {
		Warn(msg string, args ...any)
		Info(msg string, args ...any)
	}
	Now func() time.Time
	// Audit records each eviction as a system event (#157). Nil
	// records nothing.
	Audit *audit.Recorder
}

// NewEvictor constructs an Evictor.
func NewEvictor(opts EvictorOptions) *Evictor {
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}
	return &Evictor{
		catalog:  opts.Catalog,
		executor: opts.Executor,
		logger:   opts.Logger,
		now:      opts.Now,
		audit:    opts.Audit,
	}
}

// Run blocks until ctx ends, sweeping the rehydrated set every interval.
func (e *Evictor) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_, _ = e.Sweep(ctx)
		}
	}
}

// Sweep evicts every expired rehydrated segment. Returns the count
// evicted and the first error encountered (the loop continues past
// per-segment errors so a transient failure doesn't block the rest).
func (e *Evictor) Sweep(ctx context.Context) (int, error) {
	segs, err := e.catalog.ListRehydratedSegments(ctx)
	if err != nil {
		return 0, err
	}
	now := e.now().UTC()
	evicted := 0
	var firstErr error
	for _, seg := range segs {
		if !seg.EvictAfter.Valid {
			// Persistent rehydrated rows: leave alone.
			continue
		}
		if seg.EvictAfter.Time.After(now) {
			continue
		}
		if e.executor != nil && e.executor.IsSegmentBusy(seg.ID) {
			if e.logger != nil {
				e.logger.Warn("evictor: skipping busy segment", "id", seg.ID)
			}
			continue
		}
		// A rehydrate job holding the segment (#156) wins; retry next pass.
		unlock, ok := segmentlock.TryLock(seg.ID)
		if !ok {
			if e.logger != nil {
				e.logger.Info("evictor: skipping segment being rehydrated", "id", seg.ID)
			}
			continue
		}
		// Claims only if evict_after still holds the value read above, so
		// an Extend that landed since keeps the segment.
		claimed, err := rehydration.EvictExpired(ctx, e.catalog, seg)
		unlock()
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if e.logger != nil {
				e.logger.Warn("evictor: evict failed", "id", seg.ID, "err", err)
			}
			if !claimed {
				continue
			}
		}
		if !claimed {
			continue
		}
		if e.logger != nil {
			e.logger.Info("evictor: evicted", "id", seg.ID)
		}
		sys := audit.System
		e.audit.Record(ctx, audit.Event{Actor: &sys, Action: "rehydrated.evict",
			Target:  audit.Target{Type: "segment", ID: seg.ID},
			Details: map[string]any{"evict_after": seg.EvictAfter.Time.UTC().Format(time.RFC3339)}})
		evicted++
	}
	return evicted, firstErr
}

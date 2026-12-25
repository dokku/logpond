package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/segments"
)

// seedBatch is how many events the seed writes per Flush, a few seconds
// of ingest at the PRD target rate.
const seedBatch = 5000

// seedOptions configures runSeed.
type seedOptions struct {
	Config    *config.Config
	Source    string
	Span      time.Duration
	PerMinute float64
	Seed      uint64
	Now       time.Time
	Logger    *slog.Logger
	// SealedAgo moves every sealed segment's sealed_at to Now minus
	// this (#158). The seed seals with the real clock, so its segments
	// are all inside retention's protected hour; a test stack that
	// needs retention to plan them passes more than an hour. Zero
	// leaves sealed_at alone. Only sealed_at moves, so for the newest
	// windows it can land before the window's end; retention only
	// compares it with the protected cutoff.
	SealedAgo time.Duration
}

// seedResult summarizes what runSeed wrote.
type seedResult struct {
	Events int
	Sealed []string
	Active string
}

// seedClock is the controllable clock handed to the segment manager.
type seedClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *seedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *seedClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t.UTC()
}

// runSeed writes Span worth of generated history ending at Now into the
// configured data directory. Each past segment window is written through
// the real segment manager with a clock pinned inside that window and then
// sealed to Parquet, exactly as a long-running Logpond would have done. The
// window containing Now is left active for Logpond to recover on start.
//
// Events go through the same Extractor the HTTP ingest path uses, so
// seeded rows are indistinguishable from ingested ones.
func runSeed(ctx context.Context, opts seedOptions) (seedResult, error) {
	var res seedResult
	cfg := opts.Config
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Span <= 0 {
		return res, errors.New("span must be > 0")
	}
	if opts.PerMinute <= 0 {
		return res, errors.New("per-minute rate must be > 0")
	}
	if opts.SealedAgo < 0 {
		return res, errors.New("sealed-ago must not be negative")
	}

	src, err := findSource(cfg, opts.Source)
	if err != nil {
		return res, err
	}
	window, err := config.ParseDuration(cfg.SegmentWindow)
	if err != nil {
		return res, fmt.Errorf("parsing segment_window: %w", err)
	}
	grace, err := config.ParseDuration(cfg.SealingInterval)
	if err != nil {
		return res, fmt.Errorf("parsing sealing_interval: %w", err)
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return res, fmt.Errorf("creating data dir: %w", err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(cfg.DataDir, "catalog.db"), nil)
	if err != nil {
		return res, fmt.Errorf("opening catalog: %w", err)
	}
	defer func() { _ = cat.Close() }()

	existing, err := cat.ListSegments(ctx)
	if err != nil {
		return res, err
	}
	if len(existing) > 0 {
		return res, fmt.Errorf("data dir %s already contains %d segments; seed into an empty data dir", cfg.DataDir, len(existing))
	}

	now := opts.Now.UTC()
	from := now.Add(-opts.Span)
	clock := &seedClock{}
	clock.Set(segments.WindowStart(from, window))

	// The limits a server with this config would use, without the
	// host cap (#192).
	load, overrides, err := limits.FromConfig(cfg)
	if err != nil {
		return res, fmt.Errorf("deriving limits: %w", err)
	}
	segOpts := segments.Options{
		DataDir:   cfg.DataDir,
		Window:    window,
		SealGrace: grace,
		Catalog:   cat,
		Logger:    opts.Logger,
		Now:       clock.Now,
		Promoted:  promote.NewSet(cfg.Promoted()),
	}
	segOpts.ApplyLimits(limits.Derive(load, overrides, limits.GoMem{}, limits.Host{}, limits.PRD86))
	mgr, err := segments.New(segOpts)
	if err != nil {
		return res, fmt.Errorf("starting segment manager: %w", err)
	}
	defer func() { _ = mgr.Close() }()

	gen := NewGenerator(opts.Seed)
	// Put the incident a few hours back so it falls inside a sealed
	// segment and inside the UI's "Last 24 hours" preset.
	incident := now.Add(-opts.Span / 5)
	gen.SetIncident(incident, incident.Add(25*time.Minute))

	ex := ingest.NewExtractor(ingest.SourceFromConfig(src.Name, src.Extract))
	ex.Now = clock.Now

	for ws := segments.WindowStart(from, window); ws.Before(now); ws = ws.Add(window) {
		we := ws.Add(window)
		lo, hi := ws, we
		if lo.Before(from) {
			lo = from
		}
		if hi.After(now) {
			hi = now
		}

		// Pin the clock inside the window so Flush treats it as the
		// current segment rather than routing events to a later one as
		// late arrivals.
		clock.Set(lo)
		// Flush in batches, like the ingest flusher does, so the seed
		// holds one batch of events rather than the whole window.
		events := make([]ingest.Event, 0, seedBatch)
		windowEvents := 0
		flush := func() error {
			if err := mgr.Flush(ctx, events); err != nil {
				return fmt.Errorf("flushing window %s: %w", segments.SegmentID(ws, window), err)
			}
			windowEvents += len(events)
			events = events[:0]
			return nil
		}
		for _, ts := range gen.Timestamps(lo, hi, opts.PerMinute) {
			ev, err := ex.Extract(gen.Line(ts))
			if err != nil {
				return res, fmt.Errorf("extracting generated event: %w", err)
			}
			events = append(events, ev)
			if len(events) == seedBatch {
				if err := flush(); err != nil {
					return res, err
				}
			}
		}
		if err := flush(); err != nil {
			return res, err
		}
		res.Events += windowEvents

		if !we.After(now) {
			clock.Set(we.Add(grace))
			sealed, err := mgr.SealOnce(ctx)
			if err != nil {
				return res, fmt.Errorf("sealing window %s: %w", segments.SegmentID(ws, window), err)
			}
			res.Sealed = append(res.Sealed, sealed...)
		} else {
			res.Active = segments.SegmentID(ws, window)
		}
		opts.Logger.Info("seeded window", "segment", segments.SegmentID(ws, window), "events", windowEvents)
	}
	if opts.SealedAgo > 0 {
		// On the catalog already open: a second handle would queue
		// behind it. UTC, as every other write stores.
		if _, err := cat.DB().ExecContext(ctx, `UPDATE segments SET sealed_at = ? WHERE state = ?`,
			now.Add(-opts.SealedAgo).UTC(), catalog.StateSealed); err != nil {
			return res, fmt.Errorf("backdating sealed_at: %w", err)
		}
	}
	return res, nil
}

func findSource(cfg *config.Config, name string) (config.Source, error) {
	if len(cfg.Sources) == 0 {
		return config.Source{}, errors.New("config has no sources")
	}
	if name == "" {
		return cfg.Sources[0], nil
	}
	for _, s := range cfg.Sources {
		if s.Name == name {
			return s, nil
		}
	}
	return config.Source{}, fmt.Errorf("source %q not found in config", name)
}

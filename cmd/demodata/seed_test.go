package main

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func seedTestConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.SegmentWindow = "1h"
	cfg.SealingInterval = "60s"
	cfg.Sources = []config.Source{{
		Name: "default",
		Extract: map[string][]string{
			"timestamp": {"timestamp"},
			"level":     {"level"},
			"message":   {"message"},
			"service":   {"service"},
			"host":      {"host"},
		},
	}}
	return cfg
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestRunSeed_WritesSealedHistoryWithoutLateRows(t *testing.T) {
	ctx := context.Background()
	cfg := seedTestConfig(t)
	now := time.Date(2026, 5, 12, 14, 20, 0, 0, time.UTC)

	res, err := runSeed(ctx, seedOptions{
		Config:    cfg,
		Span:      3 * time.Hour,
		PerMinute: 10,
		Seed:      42,
		Now:       now,
		Logger:    quietLogger(),
	})
	if err != nil {
		t.Fatalf("runSeed: %v", err)
	}

	// 11:20 -> 14:20 touches the 11:00, 12:00 and 13:00 windows (sealed)
	// and the 14:00 window (active).
	wantSealed := []string{"202605121100", "202605121200", "202605121300"}
	if strings.Join(res.Sealed, ",") != strings.Join(wantSealed, ",") {
		t.Fatalf("sealed = %v, want %v", res.Sealed, wantSealed)
	}
	if res.Active != "202605121400" {
		t.Fatalf("active = %q, want 202605121400", res.Active)
	}
	if res.Events == 0 {
		t.Fatal("no events seeded")
	}

	cat, err := catalog.Open(ctx, filepath.Join(cfg.DataDir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	defer func() { _ = cat.Close() }()

	segs, err := cat.ListSegments(ctx)
	if err != nil {
		t.Fatalf("list segments: %v", err)
	}
	if len(segs) != 4 {
		t.Fatalf("catalog has %d segments, want 4", len(segs))
	}

	verify, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer func() { _ = verify.Close() }()

	var sealedRows int64
	for _, s := range segs {
		if s.ID == res.Active {
			if s.State != catalog.StateActive {
				t.Errorf("segment %s state = %q, want active", s.ID, s.State)
			}
			continue
		}
		if s.State != catalog.StateSealed {
			t.Fatalf("segment %s state = %q, want sealed", s.ID, s.State)
		}
		if !s.LocalPath.Valid {
			t.Fatalf("segment %s has no local path", s.ID)
		}
		var rows, late int64
		q := "SELECT count(*), count(*) FILTER (WHERE attributes::VARCHAR LIKE '%logpond_late%') FROM read_parquet('" + s.LocalPath.String + "')"
		if err := verify.Conn().QueryRowContext(ctx, q).Scan(&rows, &late); err != nil {
			t.Fatalf("read parquet %s: %v", s.LocalPath.String, err)
		}
		if rows != s.RowCount {
			t.Errorf("segment %s parquet rows = %d, catalog row_count = %d", s.ID, rows, s.RowCount)
		}
		if late != 0 {
			t.Errorf("segment %s has %d late rows, want 0", s.ID, late)
		}

		var minTS, maxTS time.Time
		if err := verify.Conn().QueryRowContext(ctx,
			"SELECT min(timestamp), max(timestamp) FROM read_parquet('"+s.LocalPath.String+"')").Scan(&minTS, &maxTS); err != nil {
			t.Fatalf("time range %s: %v", s.ID, err)
		}
		windowStart, err := segments.ParseSegmentID(s.ID)
		if err != nil {
			t.Fatalf("parse segment id %s: %v", s.ID, err)
		}
		windowEnd := windowStart.Add(time.Hour)
		if minTS.Before(windowStart) || !maxTS.Before(windowEnd) {
			t.Errorf("segment %s rows span %s..%s outside window %s..%s", s.ID, minTS, maxTS, windowStart, windowEnd)
		}
		sealedRows += rows
	}
	if sealedRows == 0 || sealedRows >= int64(res.Events) {
		t.Errorf("sealed rows = %d, total events = %d; want some rows left in the active segment", sealedRows, res.Events)
	}
}

// #158: -sealed-ago backdates sealed_at on the sealed rows only, so a
// test stack's segments are past retention's protected hour.
func TestRunSeed_SealedAgo(t *testing.T) {
	ctx := context.Background()
	cfg := seedTestConfig(t)
	now := time.Date(2026, 5, 12, 14, 20, 0, 0, time.UTC)
	res, err := runSeed(ctx, seedOptions{Config: cfg, Span: 3 * time.Hour, PerMinute: 10, Seed: 42, Now: now, Logger: quietLogger(), SealedAgo: 2 * time.Hour})
	if err != nil {
		t.Fatalf("runSeed: %v", err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(cfg.DataDir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	defer func() { _ = cat.Close() }()
	segs, err := cat.ListSegments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sealed := 0
	for _, s := range segs {
		if s.ID == res.Active {
			if s.SealedAt.Valid {
				t.Errorf("active segment %s has sealed_at %v", s.ID, s.SealedAt.Time)
			}
			continue
		}
		sealed++
		if !s.SealedAt.Valid || !s.SealedAt.Time.Equal(now.Add(-2*time.Hour)) {
			t.Errorf("segment %s sealed_at = %v, want %v", s.ID, s.SealedAt, now.Add(-2*time.Hour))
		}
	}
	if sealed != 3 {
		t.Errorf("sealed segments = %d, want 3", sealed)
	}

	cfg2 := seedTestConfig(t)
	if _, err := runSeed(ctx, seedOptions{Config: cfg2, Span: time.Hour, PerMinute: 10, Now: now, Logger: quietLogger(), SealedAgo: -time.Minute}); err == nil {
		t.Error("a negative sealed-ago was accepted")
	}
}

func TestRunSeed_RefusesNonEmptyDataDir(t *testing.T) {
	ctx := context.Background()
	cfg := seedTestConfig(t)
	opts := seedOptions{
		Config:    cfg,
		Span:      90 * time.Minute,
		PerMinute: 5,
		Seed:      1,
		Now:       time.Date(2026, 5, 12, 14, 20, 0, 0, time.UTC),
		Logger:    quietLogger(),
	}
	if _, err := runSeed(ctx, opts); err != nil {
		t.Fatalf("first seed: %v", err)
	}
	if _, err := runSeed(ctx, opts); err == nil || !strings.Contains(err.Error(), "already contains") {
		t.Fatalf("second seed err = %v, want refusal", err)
	}
}

func TestRunSeed_UnknownSource(t *testing.T) {
	cfg := seedTestConfig(t)
	_, err := runSeed(context.Background(), seedOptions{
		Config:    cfg,
		Source:    "missing",
		Span:      time.Hour,
		PerMinute: 5,
		Now:       time.Now(),
		Logger:    quietLogger(),
	})
	if err == nil || !strings.Contains(err.Error(), `source "missing"`) {
		t.Fatalf("err = %v, want unknown source error", err)
	}
}

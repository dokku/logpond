package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/retention"
	"github.com/dokku/logpond/internal/segments"
)

// #231: a catalog from before migration v9 holds a sealed window whose
// time_end is an event a year ahead. After the startup backfill,
// retention ages it by its window.
func TestBackfillWindows_RetentionAgesByWindow(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.db")
	var v8 []catalog.Migration
	for _, m := range catalog.CoreMigrations() {
		if m.Version < 9 {
			v8 = append(v8, m)
		}
	}
	old, err := catalog.Open(ctx, path, v8)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	start := now.Add(-72 * time.Hour).Truncate(time.Hour)
	id := segments.SegmentID(start, time.Hour)
	if _, err := old.DB().Exec(`INSERT INTO segments(id, state, time_start, time_end, row_count, size_bytes, local_path, created_at, sealed_at)
        VALUES(?, 'sealed', ?, ?, 1, 1, '/tmp/x.parquet', ?, ?)`,
		id, start, now.Add(365*24*time.Hour), start, start.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	_ = old.Close()

	cat, err := catalog.Open(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := backfillWindows(ctx, cat, time.Hour, logger); err != nil {
		t.Fatal(err)
	}
	e, err := retention.New(retention.Options{Catalog: cat, MaxAge: 24 * time.Hour, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	r, err := e.Plan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Actions) != 1 || r.Actions[0].SegmentID != id {
		t.Fatalf("actions %+v, want %s", r.Actions, id)
	}
}

// A stop during the backfill is reported as the context's error, which
// startup treats as a quiet stop.
func TestBackfillWindows_Cancelled(t *testing.T) {
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = backfillWindows(ctx, cat, time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want context.Canceled", err)
	}
}

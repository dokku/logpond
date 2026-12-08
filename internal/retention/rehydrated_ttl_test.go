package retention_test

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/retention"
	"github.com/dokku/logpond/internal/segments"
)

// A segment rehydrated from well past max_age survives retention while
// its TTL runs, then leaves through the TTL evictor once it expires.
func TestRehydrated_SurvivesMaxAgeUntilTTLExpires(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })

	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	rehydratedDir := filepath.Join(dir, "rehydrated")
	if err := os.MkdirAll(rehydratedDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	parquet := filepath.Join(rehydratedDir, segments.ParquetFilename("old"))
	if err := os.WriteFile(parquet, []byte("data"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	start := now.Add(-30 * 24 * time.Hour)
	evictAfter := now.Add(7 * 24 * time.Hour)
	if err := cat.InsertSegment(ctx, catalog.Segment{
		ID:         "old",
		State:      catalog.StateRehydrated,
		TimeStart:  start,
		TimeEnd:    start.Add(time.Hour),
		RowCount:   1,
		SizeBytes:  4,
		LocalPath:  sql.NullString{String: parquet, Valid: true},
		S3URL:      sql.NullString{String: "s3://bucket/old", Valid: true},
		EvictAfter: sql.NullTime{Time: evictAfter, Valid: true},
		CreatedAt:  start,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	clock := now
	nowFn := func() time.Time { return clock }
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eval, err := retention.New(retention.Options{
		Catalog: cat,
		MaxAge:  24 * time.Hour,
		Now:     nowFn,
		Logger:  logger,
	})
	if err != nil {
		t.Fatalf("retention.New: %v", err)
	}
	evictor := api.NewEvictor(api.EvictorOptions{Catalog: cat, Now: nowFn})

	// Before the TTL ends: neither retention nor the evictor touches it.
	r, err := eval.Run(ctx, false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 0 {
		t.Fatalf("retention selected a rehydrated segment by age: %+v", r.Actions)
	}
	if n, err := evictor.Sweep(ctx); err != nil || n != 0 {
		t.Fatalf("evictor before TTL: n=%d err=%v", n, err)
	}
	if _, err := os.Stat(parquet); err != nil {
		t.Fatalf("parquet should remain during TTL: %v", err)
	}

	// After the TTL ends: the evictor removes it and the segment returns
	// to archived.
	clock = evictAfter.Add(time.Minute)
	if n, err := evictor.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("evictor after TTL: n=%d err=%v", n, err)
	}
	if _, err := os.Stat(parquet); !os.IsNotExist(err) {
		t.Fatalf("parquet should be removed after TTL: %v", err)
	}
	seg, err := cat.GetSegment(ctx, "old")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if seg.State != catalog.StateArchived || seg.LocalPath.Valid {
		t.Fatalf("expected archived with no local file, got %+v", seg)
	}
}

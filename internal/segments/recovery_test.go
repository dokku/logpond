package segments_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func TestRecover_RegistersActiveOrphan(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)

	// Manually drop a DuckDB file in the active dir.
	id := "202605121300"
	path := filepath.Join(dir, "segments", "active", id+".duckdb")
	c, err := duckdb.Open(ctx, path, "")
	if err != nil {
		t.Fatalf("seed duckdb: %v", err)
	}
	_ = c.Close()

	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(rec.ActiveRegistered) != 1 || rec.ActiveRegistered[0] != id {
		t.Errorf("ActiveRegistered = %v, want [%s]", rec.ActiveRegistered, id)
	}
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if seg.State != catalog.StateActive {
		t.Errorf("state = %q, want active", seg.State)
	}
}

func TestRecover_ReopensRegisteredActiveSegments(t *testing.T) {
	for _, tc := range []struct {
		name     string
		elapsed  time.Duration
		sealable bool
	}{
		{name: "current window"},
		{name: "previous window", elapsed: time.Hour, sealable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clock := &fakeClock{}
			clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
			mgr, cat, dir := newTestManager(t, clock)
			id := mgr.CurrentSegmentID()
			if err := mgr.Flush(ctx, []ingest.Event{{
				Timestamp: clock.Now(), Source: "default", Level: "info", Rest: "{}",
			}}); err != nil {
				t.Fatalf("seed flush: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("close before restart: %v", err)
			}

			clock.Set(clock.Now().Add(tc.elapsed))
			restarted, err := segments.New(segments.Options{
				DataDir:     dir,
				Window:      time.Hour,
				SealGrace:   time.Second,
				MemoryLimit: "128MB",
				Catalog:     cat,
				Now:         clock.Now,
			})
			if err != nil {
				t.Fatalf("restart manager: %v", err)
			}
			t.Cleanup(func() { _ = restarted.Close() })
			rec, err := restarted.Recover(ctx)
			if err != nil {
				t.Fatalf("recover: %v", err)
			}
			if len(rec.ActiveRegistered) != 0 {
				t.Errorf("ActiveRegistered = %v, want none for existing catalog entry", rec.ActiveRegistered)
			}

			// Persisted events must be queryable before any new ingestion.
			rows, ok, err := restarted.QueryActive(ctx, id, "SELECT count(*) FROM events")
			if err != nil || !ok {
				t.Fatalf("query recovered active segment: ok=%v, err=%v", ok, err)
			}
			defer rows.Close()
			if !rows.Next() {
				t.Fatalf("missing count row: %v", rows.Err())
			}
			var count int64
			if err := rows.Scan(&count); err != nil {
				t.Fatalf("scan count: %v", err)
			}
			if count != 1 {
				t.Errorf("recovered row count = %d, want 1", count)
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("close query: %v", err)
			}

			sealed, err := restarted.SealOnce(ctx)
			if err != nil {
				t.Fatalf("seal recovered segment: %v", err)
			}
			if !tc.sealable {
				if len(sealed) != 0 {
					t.Errorf("sealed = %v, want none for current window", sealed)
				}
				return
			}
			if len(sealed) != 1 || sealed[0] != id {
				t.Fatalf("sealed = %v, want [%s]", sealed, id)
			}
			seg, err := cat.GetSegment(ctx, id)
			if err != nil {
				t.Fatalf("get sealed segment: %v", err)
			}
			if seg.State != catalog.StateSealed || seg.RowCount != 1 {
				t.Errorf("recovered segment state=%q, row_count=%d, want sealed with 1 row", seg.State, seg.RowCount)
			}
		})
	}
}

func TestRecover_RegistersSealedOrphan(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)

	// Build a sealed parquet file via a real DuckDB export.
	id := "202605121300"
	srcPath := filepath.Join(dir, "tmp.duckdb")
	c, err := duckdb.Open(ctx, srcPath, "")
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	if err := c.InsertBatch(ctx, []ingest.Event{{
		Timestamp: time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC),
		Source:    "default", Level: "info", Rest: "{}",
		Attributes: map[string]any{},
	}}); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	parquetPath := filepath.Join(dir, "segments", "sealed", "segment-"+id+".parquet")
	if err := c.ExportParquet(ctx, parquetPath); err != nil {
		t.Fatalf("seed export: %v", err)
	}
	_ = c.Close()
	_ = os.Remove(srcPath)

	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(rec.SealedRegistered) != 1 || rec.SealedRegistered[0] != id {
		t.Errorf("SealedRegistered = %v, want [%s]", rec.SealedRegistered, id)
	}
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if seg.State != catalog.StateSealed {
		t.Errorf("state = %q, want sealed", seg.State)
	}
	if seg.RowCount != 1 {
		t.Errorf("row_count = %d, want 1", seg.RowCount)
	}
}

// TestRecover_RegistersSealedOrphanEitherFormat registers one Parquet
// file with the types sealing writes since #86 (UTC-adjusted timestamp,
// JSON attributes) and one with the older types (plain TIMESTAMP,
// VARCHAR attributes). Both must record the same time range and sources.
func TestRecover_RegistersSealedOrphanEitherFormat(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)

	lo := time.Date(2026, 5, 12, 13, 10, 0, 1000, time.UTC)
	hi := time.Date(2026, 5, 12, 13, 50, 0, 2000, time.UTC)
	c, err := duckdb.Open(ctx, filepath.Join(dir, "tmp.duckdb"), "")
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	if err := c.InsertBatch(ctx, []ingest.Event{
		{Timestamp: hi, Source: "nginx", Rest: "{}", Attributes: map[string]any{"a": 1}},
		{Timestamp: lo, Source: "default", Rest: "{}", Attributes: map[string]any{}},
	}); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	sealedDir := filepath.Join(dir, "segments", "sealed")
	newPath := filepath.Join(sealedDir, "segment-202605121300.parquet")
	if err := c.ExportParquet(ctx, newPath); err != nil {
		t.Fatalf("seed export: %v", err)
	}
	oldPath := filepath.Join(sealedDir, "segment-202605121200.parquet")
	legacy := `COPY (SELECT CAST("timestamp" AS TIMESTAMP) AS "timestamp", service, level, message, host, source, CAST(attributes AS VARCHAR) AS attributes, rest AS raw FROM read_parquet('` +
		newPath + `')) TO '` + oldPath + `' (FORMAT PARQUET)`
	if _, err := c.Conn().ExecContext(ctx, legacy); err != nil {
		t.Fatalf("seed legacy export: %v", err)
	}
	_ = c.Close()
	_ = os.Remove(filepath.Join(dir, "tmp.duckdb"))

	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(rec.SealedRegistered) != 2 {
		t.Fatalf("SealedRegistered = %v, want 2 segments", rec.SealedRegistered)
	}
	for _, id := range []string{"202605121200", "202605121300"} {
		seg, err := cat.GetSegment(ctx, id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if seg.RowCount != 2 || !seg.TimeStart.Equal(lo) || !seg.TimeEnd.Equal(hi) {
			t.Errorf("%s: rows %d, range %s..%s, want 2 rows, %s..%s", id, seg.RowCount, seg.TimeStart, seg.TimeEnd, lo, hi)
		}
		if seg.SourceNames.String != `["default","nginx"]` {
			t.Errorf("%s: source_names = %s", id, seg.SourceNames.String)
		}
	}
}

func TestRecover_OrphansDuckDBWhenSealedPresent(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, dir := newTestManager(t, clock)

	id := "202605121300"
	activePath := filepath.Join(dir, "segments", "active", id+".duckdb")
	c, err := duckdb.Open(ctx, activePath, "")
	if err != nil {
		t.Fatalf("seed active: %v", err)
	}
	_ = c.Close()

	// Seed a sealed parquet for the same id.
	srcPath := filepath.Join(dir, "tmp.duckdb")
	src, err := duckdb.Open(ctx, srcPath, "")
	if err != nil {
		t.Fatalf("seed src: %v", err)
	}
	if err := src.InsertBatch(ctx, []ingest.Event{{
		Timestamp: time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC),
		Source:    "default", Level: "info", Rest: "{}",
		Attributes: map[string]any{},
	}}); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	parquetPath := filepath.Join(dir, "segments", "sealed", "segment-"+id+".parquet")
	if err := src.ExportParquet(ctx, parquetPath); err != nil {
		t.Fatalf("seed export: %v", err)
	}
	_ = src.Close()
	_ = os.Remove(srcPath)

	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(rec.OrphansMoved) != 1 || rec.OrphansMoved[0] != id {
		t.Errorf("OrphansMoved = %v, want [%s]", rec.OrphansMoved, id)
	}
	if _, err := os.Stat(activePath); !os.IsNotExist(err) {
		t.Errorf("active duckdb should be moved, stat=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "orphans", id+".duckdb")); err != nil {
		t.Errorf("orphan duckdb missing: %v", err)
	}
}

func TestRecover_MarksMissingAsLost(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, cat, _ := newTestManager(t, clock)

	// Pre-insert a catalog row with no backing file.
	id := "202605121300"
	if err := cat.InsertSegment(ctx, catalog.Segment{
		ID:        id,
		State:     catalog.StateSealed,
		TimeStart: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC),
		TimeEnd:   time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		RowCount:  1,
		SizeBytes: 1,
		LocalPath: sql.NullString{String: "/does-not-exist", Valid: true},
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(rec.LostMarked) != 1 || rec.LostMarked[0] != id {
		t.Errorf("LostMarked = %v, want [%s]", rec.LostMarked, id)
	}
	seg, _ := cat.GetSegment(ctx, id)
	if seg.State != catalog.StateLost {
		t.Errorf("state = %q, want lost", seg.State)
	}
}

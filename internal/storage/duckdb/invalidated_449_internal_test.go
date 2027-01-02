package duckdb

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// #449: DuckDB 1.5 invalidates only the attached database whose
// checkpoint failed, and later statements get a text of their own. When
// that is the first Logpond sees of it, the database is still reopened.
func TestIsInvalidated_LaterStatement(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	files443(t, path, 8000, 1600, 20)
	c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: "16MB", CheckpointBytes: 1 << 40, RaiseReplay: grant443(128e6, false)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	// Not through Logpond, so nothing notes the failure.
	if _, err := c.Conn().ExecContext(ctx, "CHECKPOINT a"); !IsInvalidated(err) {
		t.Fatalf("checkpoint under 16MB = %v; the fixture no longer runs out of memory", err)
	}
	var n int64
	if err := c.Conn().QueryRowContext(ctx, "SELECT count(*) FROM a.main.events").Scan(&n); !IsInvalidated(err) {
		t.Fatalf("the statement after it: %v; not seen as invalidated", err)
	}
	ev := []ingest.Event{{Timestamp: time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC), Source: "s", Rest: "{}"}}
	if err := c.InsertBatch(ctx, ev); err != nil {
		if !IsInvalidated(err) {
			t.Fatalf("first batch: %v", err)
		}
		if err := c.InsertBatch(ctx, ev); err != nil {
			t.Fatalf("second batch: %v", err)
		}
	}
	if n, err := c.RowCount(ctx); err != nil || n != 1621 {
		t.Errorf("%d rows, %v; want 1621", n, err)
	}
}

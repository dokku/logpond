package segments

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func TestSealMemoryLimit(t *testing.T) {
	cases := map[string]string{
		"":      duckdb.SealMemoryLimit,
		"128MB": duckdb.SealMemoryLimit,
		"1GB":   duckdb.SealMemoryLimit,
		"64MB":  "64MB",
		"48MiB": "48MiB",
		"lots":  "",
	}
	for configured, want := range cases {
		if got := sealMemoryLimit(configured); got != want {
			t.Errorf("sealMemoryLimit(%q) = %q, want %q", configured, got, want)
		}
	}
}

// TestHoldCheckpoints checks that open segments stop checkpointing
// while a seal runs and go back to the default threshold after it.
func TestHoldCheckpoints(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	m, err := New(Options{DataDir: dir, Window: time.Hour, MemoryLimit: "128MB", Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ev := ingest.Event{Timestamp: now, Source: "default", Attributes: map[string]any{}, Raw: `{}`}
	if err := m.Flush(ctx, []ingest.Event{ev}); err != nil {
		t.Fatalf("flush: %v", err)
	}
	m.mu.Lock()
	seg := m.active["202605121400"]
	m.mu.Unlock()
	if got := seg.conn.CheckpointThreshold(); got != duckdb.DefaultCheckpointBytes {
		t.Errorf("checkpoint threshold = %d, want the default %d", got, duckdb.DefaultCheckpointBytes)
	}
	resume := m.holdCheckpoints(ctx)
	if got := seg.conn.CheckpointThreshold(); got != 256<<20 {
		t.Errorf("checkpoint threshold during a seal = %d, want %s", got, sealCheckpointThreshold)
	}
	resume()
	if got := seg.conn.CheckpointThreshold(); got != duckdb.DefaultCheckpointBytes {
		t.Errorf("checkpoint threshold after a seal = %d, want the default %d", got, duckdb.DefaultCheckpointBytes)
	}
}

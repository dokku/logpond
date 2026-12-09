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

// TestHoldCheckpoints checks that open segments stop checkpointing on
// their own while a seal runs and go back to DuckDB's default after it.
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
	threshold := func() string {
		t.Helper()
		rows, ok, err := m.QueryActive(ctx, "202605121400", "SELECT current_setting('checkpoint_threshold')")
		if err != nil || !ok {
			t.Fatalf("query: ok=%v err=%v", ok, err)
		}
		defer rows.Close()
		var v string
		if !rows.Next() || rows.Scan(&v) != nil {
			t.Fatal("no checkpoint_threshold")
		}
		return v
	}
	def := threshold()
	resume := m.holdCheckpoints(ctx)
	if got := threshold(); got != "244.1 MiB" {
		t.Errorf("checkpoint_threshold during a seal = %q, want %s (244.1 MiB)", got, sealCheckpointThreshold)
	}
	resume()
	if got := threshold(); got != def {
		t.Errorf("checkpoint_threshold after a seal = %q, want the default %q", got, def)
	}
}

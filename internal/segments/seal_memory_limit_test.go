package segments

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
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

// holdTestManager returns a manager with one open segment, for the
// checkpoint hold tests, and a pointer to the time its clock reads.
func holdTestManager(t *testing.T) (*Manager, *activeSegment, *time.Time) {
	t.Helper()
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
	holdTestFlush(t, m, now)
	m.mu.Lock()
	seg := m.active["202605121400"]
	m.mu.Unlock()
	if got := seg.conn.CheckpointThreshold(); got != duckdb.DefaultCheckpointBytes {
		t.Errorf("checkpoint threshold = %d, want the default %d", got, duckdb.DefaultCheckpointBytes)
	}
	if got := seg.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("memory limit = %q, want 128MB", got)
	}
	return m, seg, &now
}

func holdTestFlush(t *testing.T, m *Manager, ts time.Time) {
	t.Helper()
	ev := ingest.Event{Timestamp: ts, Source: "default", Attributes: map[string]any{}, Rest: `{}`}
	if err := m.Flush(context.Background(), []ingest.Event{ev}); err != nil {
		t.Fatalf("flush: %v", err)
	}
	// shrinkClosed runs in the background since #204.
	m.shrinkWG.Wait()
}

// TestHoldCheckpoints checks that while a seal runs the open segments
// checkpoint at sealCheckpointThreshold, not #116's 256MB, and run under
// the seal memory limit (#161), and that both go back afterwards.
func TestHoldCheckpoints(t *testing.T) {
	m, seg, _ := holdTestManager(t)
	want, err := config.ParseSize(sealCheckpointThreshold)
	if err != nil {
		t.Fatalf("parsing %q: %v", sealCheckpointThreshold, err)
	}
	if want != 32<<20 {
		t.Errorf("sealCheckpointThreshold = %s, want 32MB", sealCheckpointThreshold)
	}
	resume := m.holdCheckpoints(context.Background())
	if got := seg.conn.CheckpointThreshold(); got != want {
		t.Errorf("checkpoint threshold during a seal = %d, want %s", got, sealCheckpointThreshold)
	}
	if got := seg.conn.MemoryLimit(); got != duckdb.SealMemoryLimit {
		t.Errorf("memory limit during a seal = %q, want %s", got, duckdb.SealMemoryLimit)
	}
	// Writes and their checkpoints still work under the lower limit.
	holdTestFlush(t, m, time.Date(2026, 5, 12, 14, 31, 0, 0, time.UTC))
	resume()
	if got := seg.conn.CheckpointThreshold(); got != duckdb.DefaultCheckpointBytes {
		t.Errorf("checkpoint threshold after a seal = %d, want the default %d", got, duckdb.DefaultCheckpointBytes)
	}
	if got := seg.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("memory limit after a seal = %q, want 128MB", got)
	}
	var n int
	if err := seg.conn.DB().QueryRow("SELECT count(*) FROM events").Scan(&n); err != nil || n != 2 {
		t.Errorf("rows = %d (%v), want 2", n, err)
	}
}

// TestHoldCheckpointsKeepsClosedSegmentLimit checks that a segment whose
// window closes during a seal keeps the seal limit shrinkClosed gave it,
// rather than getting the configured limit back when the seal ends.
func TestHoldCheckpointsKeepsClosedSegmentLimit(t *testing.T) {
	m, seg, now := holdTestManager(t)
	resume := m.holdCheckpoints(context.Background())
	*now = time.Date(2026, 5, 12, 15, 0, 30, 0, time.UTC)
	holdTestFlush(t, m, *now)
	if !m.isShrunk(seg) {
		t.Fatal("the closed segment was not shrunk")
	}
	resume()
	if got := seg.conn.MemoryLimit(); got != duckdb.SealMemoryLimit {
		t.Errorf("closed segment's memory limit after a seal = %q, want %s", got, duckdb.SealMemoryLimit)
	}
	m.mu.Lock()
	next := m.active["202605121500"]
	m.mu.Unlock()
	if got := next.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("segment opened during the seal has memory limit %q, want 128MB", got)
	}
}

// TestHoldCheckpointsMemoryOff checks the soak override that leaves the
// open segments' memory limit alone.
func TestHoldCheckpointsMemoryOff(t *testing.T) {
	m, seg, _ := holdTestManager(t)
	m.holdMemory = "off"
	resume := m.holdCheckpoints(context.Background())
	if got := seg.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("memory limit during a seal = %q, want 128MB", got)
	}
	resume()
	if got := seg.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("memory limit after a seal = %q, want 128MB", got)
	}
}

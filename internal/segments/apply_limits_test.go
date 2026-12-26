package segments

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// limitsTestManager returns a manager built from derived limits, with
// one open segment.
func limitsTestManager(t *testing.T, r limits.Result) (*Manager, *activeSegment) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	opts := Options{DataDir: dir, Window: time.Hour, Catalog: cat, Now: func() time.Time { return now }}
	opts.ApplyLimits(r)
	m, err := New(opts)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	holdTestFlush(t, m, now)
	m.mu.Lock()
	seg := m.active["202605121400"]
	m.mu.Unlock()
	return m, seg
}

// TestApplyLimitsDefaults: the default expected load gives the same
// manager as before #192, except the checkpoint threshold, which #193
// raised to 64MB.
func TestApplyLimitsDefaults(t *testing.T) {
	r := limits.Derive(limits.Load{EventSize: 1024, Rate: 1000}, limits.Overrides{}, limits.GoMem{}, limits.Host{}, limits.PRD86)
	m, seg := limitsTestManager(t, r)
	if m.memoryLimit != "128MB" || m.sealLimitFor() != duckdb.SealMemoryLimit || m.capLimit() != duckdb.SealMemoryLimit {
		t.Errorf("limits = %q, seal %q, cap %q", m.memoryLimit, m.sealLimitFor(), m.capLimit())
	}
	if m.rowGroupSize != duckdb.ActiveRowGroupSize {
		t.Errorf("row group = %d", m.rowGroupSize)
	}
	if m.eventSize != 1024 || m.maxThreads != limits.MaxThreads(0) {
		t.Errorf("event size %d, max threads %d", m.eventSize, m.maxThreads)
	}
	if m.sealedReadLimit != r.SealedReads.Bytes || m.sealedReadLimit != limits.DeriveSealedReads(1024) {
		t.Errorf("sealed read limit = %d, want L_read %d (#255)", m.sealedReadLimit, r.SealedReads.Bytes)
	}
	if got := seg.conn.CheckpointThreshold(); got != limits.CheckpointFloorBytes {
		t.Errorf("checkpoint = %d, want %d", got, limits.CheckpointFloorBytes)
	}
	resume := m.holdCheckpoints(context.Background())
	if got := seg.conn.CheckpointThreshold(); got != 32<<20 {
		t.Errorf("hold threshold = %d, want 32MiB", got)
	}
	if got := seg.conn.MemoryLimit(); got != duckdb.SealMemoryLimit {
		t.Errorf("hold limit = %q", got)
	}
	resume()
	if got := seg.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("limit after = %q", got)
	}
	if !m.retryAtOpenLimit(m.sealLimitFor()) {
		t.Error("a 64MB seal that runs out of memory is not retried at 128MB")
	}
}

// TestApplyLimits4KB: at 4KB and 1,000/s the seal limit is above the
// open limit, so the open segments keep their own limit during a seal
// and a seal that runs out of memory is not retried lower.
func TestApplyLimits4KB(t *testing.T) {
	r := limits.Derive(limits.Load{EventSize: 4096, Rate: 1000}, limits.Overrides{}, limits.GoMem{}, limits.Host{}, limits.PRD86)
	m, seg := limitsTestManager(t, r)
	if m.memoryLimit != "128MB" || m.sealLimitFor() != "134218KB" || m.capLimit() != "128MB" {
		t.Errorf("limits = %q, seal %q, cap %q", m.memoryLimit, m.sealLimitFor(), m.capLimit())
	}
	if m.retryAtOpenLimit(m.sealLimitFor()) {
		t.Error("retries a seal at the lower open limit")
	}
	if m.rowGroupSize != 4096 {
		t.Errorf("row group = %d, want 4,096", m.rowGroupSize)
	}
	if got := seg.conn.CheckpointThreshold(); got != 64_000_000 {
		t.Errorf("checkpoint = %d, want 64,000,000", got)
	}
	resume := m.holdCheckpoints(context.Background())
	if got := seg.conn.CheckpointThreshold(); got != 64_000_000 {
		t.Errorf("hold threshold = %d, want 64,000,000", got)
	}
	if got := seg.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("hold limit = %q, want 128MB", got)
	}
	resume()
	if got := seg.conn.CheckpointThreshold(); got != 64_000_000 {
		t.Errorf("checkpoint after = %d, want 64,000,000", got)
	}
	if got := seg.conn.MemoryLimit(); got != "128MB" {
		t.Errorf("limit after = %q", got)
	}

	// The file is written in 4,096-row groups.
	ctx := context.Background()
	start := time.Date(2026, 5, 12, 14, 31, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		batch := make([]ingestEvent, 0, 4096)
		for j := 0; j < 4096; j++ {
			batch = append(batch, testEvent(start.Add(time.Duration(i*4096+j)*time.Millisecond)))
		}
		if err := m.Flush(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := seg.conn.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	var largest int64
	err := seg.conn.DB().QueryRowContext(ctx, `SELECT max(c) FROM (
		SELECT row_group_id, max(start + count) - min(start) AS c
		FROM pragma_storage_info('a.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id
		UNION ALL
		SELECT row_group_id, max(start + count) - min(start) AS c
		FROM pragma_storage_info('b.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id)`).Scan(&largest)
	if err != nil {
		t.Fatal(err)
	}
	if largest != 4096 {
		t.Errorf("largest row group %d, want 4,096", largest)
	}
}

// TestApplyLimitsSmallExplicitOpen: an explicit open limit under the
// seal limit is the cap during a seal.
func TestApplyLimitsSmallExplicitOpen(t *testing.T) {
	r := limits.Derive(limits.Load{EventSize: 1024, Rate: 1000}, limits.Overrides{OpenLimit: "48MB", SealLimit: "64MB"}, limits.GoMem{}, limits.Host{}, limits.PRD86)
	m, _ := limitsTestManager(t, r)
	if m.capLimit() != "48MB" || m.sealLimitFor() != "64MB" || m.retryAtOpenLimit("64MB") {
		t.Errorf("cap %q seal %q", m.capLimit(), m.sealLimitFor())
	}
}

type ingestEvent = ingest.Event

func testEvent(ts time.Time) ingest.Event {
	return ingest.Event{Timestamp: ts, Source: "default", Attributes: map[string]any{}, Message: "m", Rest: `{}`}
}

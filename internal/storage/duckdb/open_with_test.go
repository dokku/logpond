package duckdb

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// #192: the row group size and checkpoint threshold come from OpenWith,
// and survive a reopen.

func insertRows(t *testing.T, c *Connection, from, n int) {
	t.Helper()
	ctx := context.Background()
	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	batch := make([]ingest.Event, 0, 1000)
	for i := from; i < from+n; i++ {
		batch = append(batch, ingest.Event{Timestamp: start.Add(time.Duration(i) * time.Millisecond), Source: "default", Message: "m", Rest: "{}"})
		if len(batch) == cap(batch) || i == from+n-1 {
			if err := c.InsertBatch(ctx, batch); err != nil {
				t.Fatalf("insert: %v", err)
			}
			batch = batch[:0]
		}
	}
}

// rowGroups checkpoints and returns the number of row groups and the
// largest one's rows.
func rowGroups(t *testing.T, c *Connection) (groups, largest, total int64) {
	t.Helper()
	ctx := context.Background()
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	err := c.DB().QueryRowContext(ctx, `SELECT count(*), max(c), sum(c) FROM (
		SELECT row_group_id, max(start + count) - min(start) AS c
		FROM pragma_storage_info('a.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id
		UNION ALL
		SELECT row_group_id, max(start + count) - min(start) AS c
		FROM pragma_storage_info('b.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id)`).Scan(&groups, &largest, &total)
	if err != nil {
		t.Fatalf("storage info: %v", err)
	}
	return groups, largest, total
}

func TestOpenWith_RowGroupSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: "128MB", RowGroupSize: 4096, CheckpointBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	insertRows(t, c, 0, 3*4096+100)
	if groups, largest, _ := rowGroups(t, c); groups < 4 || largest > 4096 {
		t.Fatalf("%d row groups, largest %d; want at least 4 of at most 4,096", groups, largest)
	}

	// A reopen, as after a failed checkpoint, keeps the row group size.
	if err := ReopenForTest(ctx, c); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	insertRows(t, c, 3*4096+100, 3*4096)
	groups, largest, total := rowGroups(t, c)
	if largest > 4096 || groups < 7 {
		t.Errorf("after a reopen: %d row groups, largest %d; want at least 7 of at most 4,096", groups, largest)
	}
	if total != 6*4096+100 {
		t.Errorf("%d rows, want %d", total, 6*4096+100)
	}
	if c.MemoryLimit() != "128MB" || c.CheckpointThreshold() != 1<<20 {
		t.Errorf("after a reopen: memory limit %q, checkpoint %d", c.MemoryLimit(), c.CheckpointThreshold())
	}
}

// TestOpenWith_ReopenAtAnotherSize: a restart with another expected
// size reattaches the current hour's file at the new row group size.
func TestOpenWith_ReopenAtAnotherSize(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: "128MB"})
	if err != nil {
		t.Fatal(err)
	}
	insertRows(t, c, 0, 20000)
	if _, largest, _ := rowGroups(t, c); largest != ActiveRowGroupSize {
		t.Errorf("largest row group %d, want %d", largest, ActiveRowGroupSize)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = OpenWith(ctx, path, OpenOptions{MemoryLimit: "128MB", RowGroupSize: 4096})
	if err != nil {
		t.Fatalf("reopen at 4,096: %v", err)
	}
	defer c.Close()
	insertRows(t, c, 20000, 10000)
	if _, _, total := rowGroups(t, c); total != 30000 {
		t.Errorf("%d rows, want 30,000", total)
	}
	n, err := c.RowCount(ctx)
	if err != nil || n != 30000 {
		t.Errorf("RowCount = %d, %v", n, err)
	}
}

func TestOpenWith_CheckpointThresholdRestores(t *testing.T) {
	ctx := context.Background()
	c, err := OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), OpenOptions{CheckpointBytes: 64_000_000})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := c.CheckpointThreshold(); got != 64_000_000 {
		t.Errorf("threshold = %d", got)
	}
	if err := c.SetCheckpointThreshold(ctx, "128MB"); err != nil {
		t.Fatal(err)
	}
	if err := c.SetCheckpointThreshold(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if got := c.CheckpointThreshold(); got != 64_000_000 {
		t.Errorf("restored threshold = %d, want the opened 64,000,000", got)
	}
}

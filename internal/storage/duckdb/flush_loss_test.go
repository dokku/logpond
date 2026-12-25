package duckdb_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// largeBatch returns n events whose message and raw line are each about
// size bytes, numbered from first.
func largeBatch(start time.Time, first, n, size int) []ingest.Event {
	filler := strings.Repeat("abcdefghij", size/10)
	out := make([]ingest.Event, n)
	for i := range out {
		s := fmt.Sprintf("%08d ", first+i) + filler
		out[i] = ingest.Event{
			Timestamp: start.Add(time.Duration(first+i) * time.Millisecond),
			Source:    "default",
			Message:   s,
			Rest:      s,
		}
	}
	return out
}

// countRows counts the rows once no background checkpoint or reopen is
// in progress. A checkpoint that invalidates the database fails reads
// until the checkpointer has reopened it, so an invalidated read is
// tried again.
func countRows(t *testing.T, c *duckdb.Connection) int64 {
	t.Helper()
	var err error
	for i := 0; i < 100; i++ {
		duckdb.WaitIdle(c, 30*time.Second)
		var n int64
		if n, err = c.RowCount(context.Background()); err == nil {
			return n
		}
		if !duckdb.IsInvalidated(err) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("counting rows: %v", err)
	return 0
}

// failureCounter is a CheckpointObserver that counts failed checkpoints.
type failureCounter struct {
	mu          sync.Mutex
	failed, all int
	invalidated int
}

func (f *failureCounter) ObserveCheckpoint(_ string, _ int64, _ time.Duration, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.all++
	if err != nil {
		f.failed++
		if duckdb.IsInvalidated(err) {
			f.invalidated++
		}
	}
}
func (f *failureCounter) ObserveCheckpointWait(time.Duration)           {}
func (f *failureCounter) ObserveOverCap(string, int64, bool, error)     {}
func (f *failureCounter) ObserveHeldReads(int, []string, time.Duration) {}
func (f *failureCounter) counts() (failed, all, invalidated int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failed, f.all, f.invalidated
}

// TestOpen_DisablesAutomaticCheckpoints guards #165: DuckDB must never
// checkpoint inside a commit, where a failed checkpoint drops the table.
func TestOpen_DisablesAutomaticCheckpoints(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()
	var got string
	if err := c.DB().QueryRowContext(ctx, "SELECT current_setting('checkpoint_threshold')").Scan(&got); err != nil {
		t.Fatalf("reading checkpoint_threshold: %v", err)
	}
	// DuckDB prints 1TB as "931.3 GiB".
	if !strings.HasSuffix(got, "GiB") && !strings.HasSuffix(got, "TiB") {
		t.Errorf("checkpoint_threshold = %q, want about 1TB", got)
	}
}

// TestInsertBatch_FailedCheckpointsLoseNothing reproduces #165: 128KB
// events under a small memory limit, where DuckDB's checkpoints run out
// of memory. Before the fix, a checkpoint that failed inside a commit
// dropped every row stored so far while later flushes reported success.
// Now every batch InsertBatch accepts is in the table, a batch it
// refuses leaves no row behind, and the rows survive a reopen. Since
// #204 the checkpoints run in the background, so the failures are
// counted through the observer.
func TestInsertBatch_FailedCheckpointsLoseNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 200MB")
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	obs := &failureCounter{}
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "64MB", Observer: obs})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = c.Close() }()
	if err := c.SetCheckpointThreshold(ctx, "1MB"); err != nil {
		t.Fatalf("setting checkpoint threshold: %v", err)
	}

	// A reader keeps querying through the reopens, as the soak sampler
	// and searches do; DB must never hand it a nil handle.
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			db := c.DB()
			if db == nil {
				t.Error("DB returned nil")
				return
			}
			var n int64
			_ = db.QueryRowContext(ctx, "SELECT count(*) FROM duckdb_memory()").Scan(&n)
			time.Sleep(time.Millisecond)
		}
	}()
	stopReader := sync.OnceFunc(func() { close(stop); <-readerDone })
	defer stopReader()

	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	const perBatch, size = 20, 128 << 10
	var stored int64
	var insertFailures int
	// 40 batches rather than 20: each of the segment's two files holds
	// about half the rows (#204), so it takes twice as many to reach the
	// row-group sizes where checkpoints fail.
	for b := 0; b < 40; b++ {
		before := countRows(t, c)
		err := c.InsertBatch(ctx, largeBatch(start, b*perBatch, perBatch, size))
		after := countRows(t, c)
		if err != nil {
			insertFailures++
			if after != before {
				t.Fatalf("batch %d failed but the table went from %d to %d rows", b, before, after)
			}
		} else {
			stored += perBatch
		}
		if after != stored {
			t.Fatalf("batch %d: table holds %d rows, %d were stored", b, after, stored)
		}
		if _, err := c.CheckpointIfDue(ctx); err != nil && !duckdb.IsInvalidated(err) {
			t.Logf("batch %d: checkpoint failed without invalidating: %v", b, err)
		}
		if n := countRows(t, c); n != stored {
			t.Fatalf("batch %d: after checkpoint the table holds %d rows, %d were stored", b, n, stored)
		}
	}
	checkpointFailures, checkpoints, invalidated := obs.counts()
	t.Logf("%d of %d checkpoints failed, %d invalidating the database", checkpointFailures, checkpoints, invalidated)
	if checkpointFailures == 0 {
		t.Fatalf("no checkpoint failed; the test no longer reproduces #165")
	}
	t.Logf("stored %d rows; %d checkpoints and %d inserts failed", stored, checkpointFailures, insertFailures)

	stopReader()
	if err := c.Close(); err != nil {
		t.Logf("close: %v", err)
	}
	c2, err := duckdb.Open(ctx, path, "64MB")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer c2.Close()
	if n := countRows(t, c2); n != stored {
		t.Fatalf("after reopen the table holds %d rows, %d were stored", n, stored)
	}
}

// TestInsertBatch_AttributesThatDoNotEncode stores the event with the
// encoding error in place of its attributes rather than failing the
// batch.
func TestInsertBatch_AttributesThatDoNotEncode(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()
	ev := ingest.Event{
		Timestamp:  time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		Source:     "default",
		Rest:       "level=info took=NaN",
		Attributes: map[string]any{"took": func() {}},
	}
	if err := c.InsertBatch(ctx, []ingest.Event{ev}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var attrs, raw string
	if err := c.DB().QueryRowContext(ctx, "SELECT attributes, rest FROM events").Scan(&attrs, &raw); err != nil {
		t.Fatalf("select: %v", err)
	}
	if !strings.Contains(attrs, "logpond_attributes_error") || raw != ev.RawLine() {
		t.Errorf("attributes = %s, raw = %q", attrs, raw)
	}
}

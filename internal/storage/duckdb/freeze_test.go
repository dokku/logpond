package duckdb_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func freezeEvents(prefix string, n int) []ingest.Event {
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{
			Timestamp:  time.Date(2026, 5, 12, 14, 0, 0, i*1000, time.UTC),
			Source:     "default",
			Attributes: map[string]any{},
			Rest:       fmt.Sprintf("%s-%d", prefix, i),
		}
	}
	return evs
}

func openFreezeConn(t *testing.T) (*duckdb.Connection, string) {
	t.Helper()
	dir := t.TempDir()
	c, err := duckdb.Open(context.Background(), filepath.Join(dir, "seg.duckdb"), "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, dir
}

func rowCount(t *testing.T, c *duckdb.Connection) int64 {
	t.Helper()
	n, err := c.RowCount(context.Background())
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

// Freeze waits for the insert in progress, whose rows are then in the
// table, and refuses every later insert (#208).
func TestConnection_FreezeWaitsForInsert(t *testing.T) {
	ctx := context.Background()
	c, _ := openFreezeConn(t)

	inTx, release := make(chan struct{}), make(chan struct{})
	duckdb.SetInTxHook(c, func() {
		close(inTx)
		<-release
	})
	inserted := make(chan error, 1)
	go func() { inserted <- c.InsertBatch(ctx, freezeEvents("a", 3)) }()
	<-inTx

	frozen := make(chan error, 1)
	go func() { frozen <- c.Freeze(ctx) }()
	select {
	case err := <-frozen:
		t.Fatalf("Freeze returned %v while an insert was in its transaction", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-inserted; err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := <-frozen; err != nil {
		t.Fatalf("freeze: %v", err)
	}
	duckdb.SetInTxHook(c, nil)

	if n := rowCount(t, c); n != 3 {
		t.Fatalf("rows = %d after the freeze, want 3", n)
	}
	if err := c.InsertBatch(ctx, freezeEvents("b", 2)); !errors.Is(err, duckdb.ErrFrozen) {
		t.Fatalf("insert after freeze = %v, want ErrFrozen", err)
	}
	if n := rowCount(t, c); n != 3 {
		t.Fatalf("rows = %d after a refused insert, want 3", n)
	}
}

// A frozen connection doesn't checkpoint or release memory, still takes
// a memory limit and exports, and stays frozen through a reopen.
func TestConnection_FrozenGuards(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	c, err := duckdb.OpenWith(ctx, filepath.Join(dir, "seg.duckdb"), duckdb.OpenOptions{
		MemoryLimit: "128MB", RowGroupSize: 4096, CheckpointBytes: 4 << 20,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.InsertBatch(ctx, freezeEvents("a", 5)); err != nil {
		t.Fatal(err)
	}
	if err := c.SetCheckpointThreshold(ctx, "1B"); err != nil {
		t.Fatal(err)
	}
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Freeze(ctx); err != nil {
		t.Fatalf("second freeze: %v", err)
	}
	if ran, err := c.CheckpointIfDue(ctx); ran || err != nil {
		t.Errorf("CheckpointIfDue on a frozen connection = %v, %v; want false, nil", ran, err)
	}
	if err := c.ReleaseMemory(ctx, "64MB"); !errors.Is(err, duckdb.ErrFrozen) {
		t.Errorf("ReleaseMemory on a frozen connection = %v, want ErrFrozen", err)
	}
	if err := c.SetMemoryLimit(ctx, "64MB"); err != nil {
		t.Errorf("SetMemoryLimit on a frozen connection: %v", err)
	}

	if err := duckdb.ReopenForTest(ctx, c); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if !c.Frozen() {
		t.Error("the reopen thawed the connection")
	}
	// The reopen also keeps the options it was opened with (#192).
	if err := c.SetCheckpointThreshold(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if got := c.CheckpointThreshold(); got != 4<<20 {
		t.Errorf("checkpoint threshold after the reopen = %d, want the opened %d", got, 4<<20)
	}
	if err := c.InsertBatch(ctx, freezeEvents("b", 1)); !errors.Is(err, duckdb.ErrFrozen) {
		t.Errorf("insert after the reopen = %v, want ErrFrozen", err)
	}

	out := filepath.Join(dir, "out.parquet")
	if err := c.ExportParquet(ctx, out); err != nil {
		t.Fatalf("export: %v", err)
	}
	var n int
	if err := c.DB().QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", out).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Errorf("Parquet holds %d rows, want 5", n)
	}
}

// Inserts race an export, which freezes the connection first: every
// insert that succeeded is in the Parquet, and every refused one is not.
func TestConnection_InsertsRaceExport(t *testing.T) {
	ctx := context.Background()
	for iter := 0; iter < 10; iter++ {
		t.Run(fmt.Sprintf("iter-%d", iter), func(t *testing.T) {
			c, dir := openFreezeConn(t)
			if err := c.InsertBatch(ctx, freezeEvents("seed", 10)); err != nil {
				t.Fatal(err)
			}
			type result struct {
				prefix string
				err    error
			}
			// The loop is capped, so a regression that stops ExportParquet
			// freezing fails below instead of hanging until go test's
			// timeout.
			const maxBatches = 2000
			results := make(chan result, maxBatches)
			started := make(chan struct{})
			go func() {
				defer close(results)
				for b := 0; b < maxBatches; b++ {
					if b == iter {
						close(started)
					}
					prefix := fmt.Sprintf("b%d", b)
					err := c.InsertBatch(ctx, freezeEvents(prefix, 4))
					results <- result{prefix, err}
					if err != nil {
						return
					}
				}
			}()
			<-started
			out := filepath.Join(dir, "out.parquet")
			if err := c.ExportParquet(ctx, out); err != nil {
				t.Fatalf("export: %v", err)
			}
			want := map[string]int{"seed": 10}
			frozen := false
			for r := range results {
				switch {
				case r.err == nil:
					want[r.prefix] = 4
				case errors.Is(r.err, duckdb.ErrFrozen):
					want[r.prefix] = 0
					frozen = true
				default:
					t.Fatalf("insert %s: %v", r.prefix, r.err)
				}
			}
			if !frozen {
				t.Fatalf("no insert returned ErrFrozen in %d batches after the export", maxBatches)
			}
			rows, err := c.DB().QueryContext(ctx, "SELECT split_part(rest, '-', 1), count(*) FROM read_parquet(?) GROUP BY 1", out)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			got := map[string]int{}
			for rows.Next() {
				var p string
				var n int
				if err := rows.Scan(&p, &n); err != nil {
					t.Fatal(err)
				}
				got[p] = n
			}
			for p, n := range want {
				if got[p] != n {
					t.Errorf("batch %s: %d rows in the Parquet, want %d", p, got[p], n)
				}
			}
			for p, n := range got {
				if _, ok := want[p]; !ok {
					t.Errorf("batch %s: %d unexpected rows", p, n)
				}
			}
		})
	}
}

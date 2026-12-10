package duckdb_test

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A read that runs during a background checkpoint which fails fatally
// can come back from DuckDB short, without an error: the rows of the
// file being checkpointed are missing. The files keep every row, and
// the reopen brings them back (#204, CI run 48529429696). Query never
// returns such a result. 128KB events under a 48MB limit make
// checkpoints fail the way #165 found; a run where none fails proves
// nothing and is skipped.
func TestQuery_NoShortReadAcrossFatalCheckpoint(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 80MB")
	}
	ctx := context.Background()
	fatal := &ckptRecorder{}
	c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), duckdb.OpenOptions{MemoryLimit: "48MB", Observer: fatal})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var stored, short, reads atomic.Int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			before := stored.Load()
			rows, err := c.Query(ctx, "SELECT count(*) FROM events")
			if err != nil {
				continue
			}
			var n int64
			if rows.Next() && rows.Scan(&n) == nil {
				reads.Add(1)
				if n < before {
					short.Add(1)
					t.Logf("read %d rows, %d were stored before it started", n, before)
				}
			}
			_ = rows.Close()
		}
	}()
	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	for b := 0; b < 20; b++ {
		if err := c.InsertBatch(ctx, largeBatch(start, b*20, 20, 128<<10)); err == nil {
			stored.Add(20)
		}
	}
	close(stop)
	<-done
	if s := fatal.snapshot(); s.failed == 0 {
		t.Skip("no checkpoint failed on this host; nothing to check")
	}
	if short.Load() > 0 {
		t.Fatalf("%d of %d reads came back short without an error", short.Load(), reads.Load())
	}
}

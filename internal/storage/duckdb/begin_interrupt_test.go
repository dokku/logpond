package duckdb_test

import (
	"context"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #381: a store cancelled while its BEGIN runs gets DuckDB's interrupt,
// which can leave the transaction open and aborted. The next store on
// the connection must still succeed, not fail with "Current transaction
// is aborted". The cancel races the BEGIN, so this tries until one
// lands in it; not every interrupted BEGIN leaves the transaction open,
// so it wants 300 (a few hundred milliseconds).
func TestInsertBatch_StoreAfterInterruptedBegin(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), duckdb.OpenOptions{CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	seq := 0
	event := func() []ingest.Event {
		seq++
		return []ingest.Event{{
			Timestamp: time.Date(2026, 12, 23, 10, 0, 0, seq*1000, time.UTC),
			Source:    "s", Message: "m", Rest: `{"message":"m"}`,
		}}
	}
	if err := c.InsertBatch(ctx, event()); err != nil {
		t.Fatal(err)
	}
	hits := 0
	deadline := time.Now().Add(20 * time.Second)
	for i := 0; hits < 300 && time.Now().Before(deadline); i++ {
		cctx, cancel := context.WithCancel(ctx)
		started := make(chan struct{})
		go func() {
			close(started)
			for range i % 64 {
				runtime.Gosched() // so the cancel lands at varying points
			}
			cancel()
		}()
		<-started
		err := c.InsertBatch(cctx, event())
		cancel()
		if err == nil || !strings.Contains(err.Error(), "beginning transaction") || !strings.Contains(err.Error(), "Interrupt") {
			continue
		}
		hits++
		if err := c.InsertBatch(ctx, event()); err != nil {
			t.Fatalf("store after an interrupted BEGIN: %v", err)
		}
	}
	if hits == 0 {
		t.Skip("no cancel landed inside a BEGIN")
	}
}

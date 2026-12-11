package duckdb_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// TestInsertBatch_CommitNotCancelled guards #166: once a batch is in its
// transaction, cancelling the caller's context does not stop the
// commit, so a store's outcome is always known. The ingest journal
// relies on it: a store reported failed must have stored nothing.
func TestInsertBatch_CommitNotCancelled(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seg.duckdb")
	c, err := duckdb.Open(context.Background(), path, "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	duckdb.SetInTxHook(c, cancel)
	if err := c.InsertBatch(ctx, freezeEvents("c", 4)); err != nil {
		t.Fatalf("insert with the context cancelled before its commit: %v", err)
	}
	duckdb.SetInTxHook(c, nil)
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	c, err = duckdb.Open(context.Background(), path, "128MB")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if n := rowCount(t, c); n != 4 {
		t.Fatalf("rows after reopen = %d, want 4", n)
	}
}

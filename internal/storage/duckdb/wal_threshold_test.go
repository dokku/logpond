package duckdb_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #381: DuckDB 1.4.1 logs a commit to the WAL only while it holds at
// most the file's ROW_GROUP_SIZE rows (and the table is not empty); a
// larger one is written straight into the file. The flusher's batch cap
// keeps a backlog's writes over the row group, so they skip the WAL;
// this pins the threshold: a DuckDB upgrade that moves it fails here.
func TestInsertBatch_WALThresholdIsRowGroup(t *testing.T) {
	const rows = 2048
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	open := func(rowGroup int) *duckdb.Connection {
		c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{RowGroupSize: rowGroup, CheckpointBytes: 1 << 40})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	wal := func() int64 {
		var n int64
		for _, p := range duckdb.FilePaths(path) {
			if strings.HasSuffix(p, ".wal") {
				if st, err := os.Stat(p); err == nil {
					n += st.Size()
				}
			}
		}
		return n
	}
	filler := strings.Repeat("abcdefghij", 50)
	seq := 0
	batch := func(n int) ([]ingest.Event, int64) {
		out := make([]ingest.Event, n)
		var bytes int64
		for i := range out {
			seq++
			msg := fmt.Sprintf("m%d %s", seq, filler)
			out[i] = ingest.Event{
				Timestamp: time.Date(2026, 12, 23, 10, 0, 0, seq*1000, time.UTC),
				Source:    "s", Message: msg, Rest: `{"message":"` + msg + `"}`,
			}
			bytes += int64(len(msg) + len(out[i].RawLine()))
		}
		return out, bytes
	}
	grows := func(c *duckdb.Connection, n int) (grew, written int64) {
		evs, b := batch(n)
		before := wal()
		if err := c.InsertBatch(ctx, evs); err != nil {
			t.Fatal(err)
		}
		return wal() - before, b
	}

	c := open(rows)
	// The first commit into a file always skips the WAL; write it to
	// both files so the next commits are measured on non-empty tables.
	grows(c, 10)
	grows(c, 10)
	for _, n := range []int{rows - 1, rows} {
		if grew, written := grows(c, n); grew < written/2 {
			t.Errorf("a commit of %d rows (ROW_GROUP_SIZE %d) grew the WAL by %d bytes for %d written; want it logged", n, rows, grew, written)
		}
	}
	for _, n := range []int{rows + 1, 2 * rows} {
		if grew, written := grows(c, n); grew > written/100 {
			t.Errorf("a commit of %d rows (ROW_GROUP_SIZE %d) grew the WAL by %d bytes for %d written; want it written past the WAL", n, rows, grew, written)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// Reattached with a larger ROW_GROUP_SIZE, the threshold follows the
	// new ATTACH, not the one the file was created with.
	c = open(2 * rows)
	defer c.Close()
	if grew, written := grows(c, 3*rows/2); grew < written/2 {
		t.Errorf("after a reattach at %d rows, a commit of %d rows grew the WAL by %d bytes for %d written; want it logged", 2*rows, 3*rows/2, grew, written)
	}
}

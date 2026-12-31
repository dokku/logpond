package duckdb_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #394: a seal sizes a split row by its whole line, as before the
// split, so its slices and row groups hold as many rows as the same
// events stored whole.
func TestSeal394_SplitRowsSizedByTheLine(t *testing.T) {
	ctx := context.Background()
	const head = `{"service":"api","msg":`
	sized := func(split bool) duckdb.SealStats {
		c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "s.duckdb"), duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		evs := make([]ingest.Event, 600)
		for i := range evs {
			ev := ingest.Event{Timestamp: time.Date(2026, 5, 12, 11, 0, i, 0, time.UTC), Source: "s", Message: strings.Repeat("m", 2000),
				Rest: head + `,"n":1}`, MessageAt: int32(len(head))}
			if !split {
				ev.Rest, ev.MessageAt = ev.RawLine(), 0
			}
			evs[i] = ev
		}
		if err := c.InsertBatch(ctx, evs); err != nil {
			t.Fatal(err)
		}
		return exportOrdered(t, c)
	}
	whole, split := sized(false), sized(true)
	if whole.RowBytes < 4000 || split.RowBytes != whole.RowBytes {
		t.Errorf("a split row is sized at %d bytes and the same event whole at %d, want the same", split.RowBytes, whole.RowBytes)
	}
}

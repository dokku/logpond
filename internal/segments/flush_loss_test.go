package segments_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// TestManager_FlushLosesNoStoredEvent reproduces #165 through the
// manager: 128KB events under a 64MB DuckDB limit, where checkpoints run
// out of memory. Every event of every Flush that succeeds must be in the
// segment, and a Flush that fails must name every event as unstored.
func TestManager_FlushLosesNoStoredEvent(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 150MB")
	}
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "64MB",
		Catalog:     cat,
		Now:         clock.Now,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	filler := strings.Repeat("abcdefghij", 128<<10/10)
	const perBatch = 20
	var stored, refused int
	for b := 0; b < 30; b++ {
		batch := make([]ingest.Event, perBatch)
		for i := range batch {
			s := fmt.Sprintf("%08d ", b*perBatch+i) + filler
			batch[i] = ingest.Event{Timestamp: clock.Now(), Source: "default", Message: s, Raw: s}
		}
		err := mgr.Flush(ctx, batch)
		if err == nil {
			stored += perBatch
			continue
		}
		var fe *segments.FlushError
		if !errors.As(err, &fe) {
			t.Fatalf("batch %d: error is not a FlushError: %v", b, err)
		}
		if len(fe.Stored) != 0 || len(fe.Unstored) != perBatch {
			t.Fatalf("batch %d: %d stored and %d unstored, want 0 and %d", b, len(fe.Stored), len(fe.Unstored), perBatch)
		}
		refused += perBatch
	}

	rows, ok, err := mgr.QueryActive(ctx, mgr.CurrentSegmentID(), "SELECT count(*) FROM events")
	if err != nil || !ok {
		t.Fatalf("query: ok=%v err=%v", ok, err)
	}
	defer rows.Close()
	var n int
	if !rows.Next() || rows.Scan(&n) != nil {
		t.Fatalf("scanning count: %v", rows.Err())
	}
	t.Logf("stored %d, refused %d", stored, refused)
	if n != stored {
		t.Fatalf("segment holds %d events, %d were reported stored", n, stored)
	}
}

// TestManager_FlushErrorNamesUnstoredEvents checks that a Flush that
// cannot write returns every event as unstored.
func TestManager_FlushErrorNamesUnstoredEvents(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, _ := newTestManager(t, clock)
	if err := mgr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	events := []ingest.Event{
		{Timestamp: clock.Now(), Source: "default", Raw: "a"},
		{Timestamp: clock.Now().Add(-2 * time.Hour), Source: "default", Raw: "b"},
	}
	err := mgr.Flush(context.Background(), events)
	var fe *segments.FlushError
	if !errors.As(err, &fe) {
		t.Fatalf("Flush = %v, want a FlushError", err)
	}
	if len(fe.Unstored) != 2 || len(fe.Stored) != 0 {
		t.Errorf("%d stored and %d unstored, want 0 and 2", len(fe.Stored), len(fe.Unstored))
	}
	if _, late := fe.Unstored[1].Attributes["logpond_late"]; late {
		t.Errorf("unstored events must be returned as passed in, not annotated")
	}
}

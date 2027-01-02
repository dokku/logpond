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
// manager: 128KB events, and checkpoints that run out of memory under less
// than the writes have. Every event of every Flush that succeeds must be in the
// segment, and a Flush that fails must name every event as unstored.
//
// Checkpoints run in the background since #204, so a count right after
// a Flush can run beside one that fails fatally; it must still see every
// stored event (CI run 48529429696 read 180 of 440). Counting after
// every Flush, beside those checkpoints, catches that.
func TestManager_FlushLosesNoStoredEvent(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 150MB")
	}
	for _, limit := range []string{"64MB", "48MB"} {
		t.Run(limit, func(t *testing.T) { flushLosesNoStoredEvent(t, limit) })
	}
}

func flushLosesNoStoredEvent(t *testing.T, limit string) {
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
		MemoryLimit: limit,
		Catalog:     cat,
		Now:         clock.Now,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	count := func() int {
		t.Helper()
		rows, ok, err := mgr.QueryActive(ctx, mgr.CurrentSegmentID(), "SELECT count(*) FROM events")
		if err != nil || !ok {
			t.Fatalf("query: ok=%v err=%v", ok, err)
		}
		defer rows.Close()
		var n int
		if !rows.Next() || rows.Scan(&n) != nil {
			t.Fatalf("scanning count: %v", rows.Err())
		}
		return n
	}

	filler := strings.Repeat("abcdefghij", 128<<10/10)
	const perBatch = 20
	var stored, refused, failed int
	for b := 0; b < 30; b++ {
		batch := make([]ingest.Event, perBatch)
		for i := range batch {
			s := fmt.Sprintf("%08d ", b*perBatch+i) + filler
			batch[i] = ingest.Event{Timestamp: clock.Now(), Source: "default", Message: s, Rest: s}
		}
		err := mgr.Flush(ctx, batch)
		if err == nil {
			stored += perBatch
		} else {
			var fe *segments.FlushError
			if !errors.As(err, &fe) {
				t.Fatalf("batch %d: error is not a FlushError: %v", b, err)
			}
			if len(fe.Stored) != 0 || len(fe.Unstored) != perBatch {
				t.Fatalf("batch %d: %d stored and %d unstored, want 0 and %d", b, len(fe.Stored), len(fe.Unstored), perBatch)
			}
			refused += perBatch
		}
		conn, checkpoint := segments.Conn(mgr, mgr.CurrentSegmentID()), make(chan error, 1)
		if b == 0 {
			// Only the checkpoints below run.
			if err := conn.SetCheckpointThreshold(ctx, "1GB"); err != nil {
				t.Fatal(err)
			}
		}
		if b%5 == 4 {
			if err := conn.SetMemoryLimit(ctx, "12MB"); err != nil {
				t.Fatal(err)
			}
			go func() { checkpoint <- conn.CheckpointAll(ctx) }()
		}
		if n := count(); n < stored {
			t.Fatalf("after batch %d the segment reads %d events, %d were reported stored", b, n, stored)
		}
		if b%5 == 4 {
			if <-checkpoint != nil {
				failed++
			}
			if err := conn.SetMemoryLimit(ctx, limit); err != nil {
				t.Fatal(err)
			}
		}
	}
	if failed == 0 {
		t.Error("no checkpoint failed; nothing to check")
	}

	t.Logf("stored %d, refused %d, %d checkpoints failed", stored, refused, failed)
	if n := count(); n != stored {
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
		{Timestamp: clock.Now(), Source: "default", Rest: "a"},
		{Timestamp: clock.Now().Add(-2 * time.Hour), Source: "default", Rest: "b"},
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

package segments_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// newCheckpointManager is newTestManager with a 1MB checkpoint
// threshold, so a couple of megabytes of events make a checkpoint due.
func newCheckpointManager(t *testing.T, clock *fakeClock) (*segments.Manager, *catalog.Catalog, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{
		DataDir:         dir,
		Window:          time.Hour,
		SealGrace:       time.Second,
		MemoryLimit:     "128MB",
		CheckpointBytes: 1 << 20,
		Catalog:         cat,
		Now:             clock.Now,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr, cat, dir
}

// wideEvents returns n events of about 2KB each, named prefix-i.
func wideEvents(start time.Time, prefix string, n int) []ingest.Event {
	filler := strings.Repeat("abcdefghij", 200)
	out := make([]ingest.Event, n)
	for i := range out {
		out[i] = ingest.Event{
			Timestamp:  start.Add(time.Duration(i) * time.Millisecond),
			Source:     "default",
			Level:      "info",
			Attributes: map[string]any{},
			Raw:        fmt.Sprintf("%s-%d %s", prefix, i, filler),
		}
	}
	return out
}

// TestFlushDoesNotWaitForCheckpoint guards #204: a checkpoint of the
// open segment runs off the flush path, so a flush returns while one is
// still running. Before #204 the flush that made the WAL due ran the
// checkpoint itself, and the next flush waited for it.
func TestFlushDoesNotWaitForCheckpoint(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, _ := newCheckpointManager(t, clock)

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	segments.SetTestHooks(mgr, segments.TestHooks{
		BeforeCheckpoint: func(string) {
			closeOnce(&enterOnce, entered)
			<-release
		},
	})
	// Registered after the manager's cleanup, so it runs first: a
	// failure never leaves the checkpoint, and Close, blocked.
	t.Cleanup(func() { closeOnce(&releaseOnce, release) })

	start := clock.Now()
	first := wideEvents(start, "first", 1000)
	firstDone := make(chan error, 1)
	go func() { firstDone <- mgr.Flush(ctx, first) }()
	waitFor(t, entered, "a checkpoint to start")

	second := wideEvents(start.Add(time.Second), "second", 10)
	secondDone := make(chan error, 1)
	go func() { secondDone <- mgr.Flush(ctx, second) }()
	secondReturned := false
	select {
	case err := <-secondDone:
		secondReturned = true
		if err != nil {
			t.Errorf("second flush: %v", err)
		}
	case <-time.After(time.Second):
		t.Error("the second flush waited for the checkpoint")
	}

	closeOnce(&releaseOnce, release)
	pending := []chan error{firstDone}
	if !secondReturned {
		pending = append(pending, secondDone)
	}
	for _, ch := range pending {
		select {
		case err := <-ch:
			if err != nil {
				t.Errorf("flush: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("a flush did not return after the checkpoint was released")
		}
	}
	rows, ok, err := mgr.QueryActive(ctx, "202605121400", "SELECT count(*) FROM events")
	if err != nil || !ok {
		t.Fatalf("query active: ok=%v err=%v", ok, err)
	}
	defer rows.Close()
	var n int64
	if rows.Next() {
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("scan: %v", err)
		}
	}
	if n != 1010 {
		t.Errorf("segment holds %d rows, want 1010", n)
	}
}

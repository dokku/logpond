package segments_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// TestManager_ShrinksClosedSegment checks that once a window has closed,
// the next flush caps that segment's memory at the seal limit while it
// waits to seal, and leaves the current segment alone (#116).
func TestManager_ShrinksClosedSegment(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, _, _ := newTestManager(t, clock)
	flush := func() {
		t.Helper()
		ev := ingest.Event{Timestamp: clock.Now(), Source: "default", Attributes: map[string]any{}, Rest: `{}`}
		if err := mgr.Flush(ctx, []ingest.Event{ev}); err != nil {
			t.Fatalf("flush: %v", err)
		}
		// shrinkClosed runs in the background since #204.
		segments.WaitForShrink(mgr)
	}
	limit := func(id string) string {
		t.Helper()
		rows, ok, err := mgr.QueryActive(ctx, id, "SELECT current_setting('memory_limit')")
		if err != nil || !ok {
			t.Fatalf("query %s: ok=%v err=%v", id, ok, err)
		}
		defer rows.Close()
		var v string
		if !rows.Next() || rows.Scan(&v) != nil {
			t.Fatalf("no memory_limit for %s", id)
		}
		return v
	}
	flush()
	if got := limit("202605121300"); got != "122.0 MiB" {
		t.Fatalf("open segment memory_limit = %q, want the configured 128MB", got)
	}
	clock.Set(time.Date(2026, 5, 12, 14, 0, 30, 0, time.UTC))
	flush()
	if got := limit("202605121300"); got != "61.0 MiB" {
		t.Errorf("closed segment memory_limit = %q, want %s (61.0 MiB)", got, duckdb.SealMemoryLimit)
	}
	if got := limit("202605121400"); got != "122.0 MiB" {
		t.Errorf("current segment memory_limit = %q, want the configured 128MB", got)
	}
}

// TestManager_SealWideEventsFallsBack seals a segment of 8KB events,
// which runs out of memory under duckdb.SealMemoryLimit, and checks that
// the seal retries under the configured limit and succeeds (#116).
func TestManager_SealWideEventsFallsBack(t *testing.T) {
	if testing.Short() {
		t.Skip("writes ~300MB of events")
	}
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC))
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	var logs bytes.Buffer
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Logger:      slog.New(slog.NewTextHandler(&logs, nil)),
		Now:         clock.Now,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	const n = 37_500
	pad := strings.Repeat("x", 8000)
	batch := make([]ingest.Event, 0, 2500)
	for i := 0; i < n; i++ {
		batch = append(batch, ingest.Event{
			Timestamp:  clock.Now().Add(time.Duration(n-i) * 50 * time.Millisecond),
			Source:     "default",
			Message:    fmt.Sprintf("event %d", i),
			Attributes: map[string]any{"i": i},
			Rest:       fmt.Sprintf(`{"i":%d,"pad":%q}`, i, pad),
		})
		if len(batch) == cap(batch) {
			if err := mgr.Flush(ctx, batch); err != nil {
				t.Fatalf("flush: %v", err)
			}
			batch = batch[:0]
		}
	}

	clock.Set(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	sealed, err := mgr.SealOnce(ctx)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if len(sealed) != 1 {
		t.Fatalf("sealed = %v, want one segment", sealed)
	}
	seg, err := cat.GetSegment(ctx, sealed[0])
	if err != nil {
		t.Fatalf("get segment: %v", err)
	}
	if seg.State != catalog.StateSealed || seg.RowCount != n {
		t.Errorf("state %q, %d rows; want sealed, %d", seg.State, seg.RowCount, n)
	}
	if !strings.Contains(logs.String(), "retrying at the configured limit") {
		t.Errorf("the seal did not fall back to the configured limit; log:\n%s", logs.String())
	}
}

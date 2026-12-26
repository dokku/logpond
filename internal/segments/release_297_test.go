package segments_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #297: a release whose eviction was skipped, because reads kept
// running, still capped the segment's limit. When that release raced
// the clock reaching an ahead segment's window, shrinkClosed puts the
// full limit back, as it does after a release that evicted.
func TestRelease_SkippedEvictionRestoresAhead(t *testing.T) {
	e, buf := jumpBack(t)
	w14 := windowID(14)
	var flushErr error
	segments.SetReleaseHook(e.mgr, func(id string, rel func() error) error {
		if id != w14 {
			return rel()
		}
		// The clock reaches 14:00 while the release runs: the flush puts
		// the full limit back, then the release applies its cap.
		e.clock.Set(at(14, 5, 0))
		flushErr = e.mgr.Flush(context.Background(), []ingest.Event{{Timestamp: at(14, 5, 0), Source: "default", Attributes: map[string]any{}, Rest: "d-0"}})
		if err := rel(); err != nil {
			return err
		}
		return fmt.Errorf("releasing: %w", duckdb.ErrEvictionSkipped)
	})
	if err := e.tryFlush("c-0"); err != nil {
		t.Fatal(err)
	}
	segments.WaitForShrink(e.mgr)
	if flushErr != nil {
		t.Fatalf("flush at 14:05: %v", flushErr)
	}
	if got := segments.Conn(e.mgr, w14).MemoryLimit(); got != "128MB" {
		t.Errorf("14:00 limit %s after a skipped eviction raced the clock, want 128MB", got)
	}
	if n := len(buf.lines("without emptying its cache")); n != 1 {
		t.Errorf("%d warnings for the skipped eviction, want 1", n)
	}
}

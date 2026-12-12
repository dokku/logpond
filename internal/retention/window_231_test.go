package retention

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// TestEvaluator_MaxAge_FarFutureEventDoesNotKeepSegment (#231): a
// segment ages out under max_age by its window, so one event dated far
// ahead of the clock does not keep a window from three days ago on disk.
// The rows are written the way the segment manager writes them: an
// active row covering the window, then the seal's event bounds.
func TestEvaluator_MaxAge_FarFutureEventDoesNotKeepSegment(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)

	// MarkSegmentSealed stamps sealed_at with the wall clock, so the
	// evaluator runs two hours later to be past the protected window.
	now := time.Now().UTC().Add(2 * time.Hour)
	start := now.Add(-72 * time.Hour).Truncate(time.Hour)
	id := segments.SegmentID(start, time.Hour)
	if err := c.InsertSegment(ctx, catalog.Segment{
		ID:        id,
		State:     catalog.StateActive,
		TimeStart: start,
		TimeEnd:   start.Add(time.Hour),
		LocalPath: sql.NullString{String: "/tmp/" + id + ".duckdb", Valid: true},
		CreatedAt: start,
	}); err != nil {
		t.Fatalf("insert active: %v", err)
	}
	if err := c.MarkSegmentSealed(ctx, id, catalog.SealedSegmentUpdate{
		RowCount:  2,
		SizeBytes: 1024,
		LocalPath: "/tmp/segment-" + id + ".parquet",
		TimeStart: start.Add(time.Minute),
		TimeEnd:   now.Add(365 * 24 * time.Hour), // one event a year ahead
	}); err != nil {
		t.Fatalf("seal: %v", err)
	}

	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, Now: fixedNow(now), Logger: silentLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r, err := e.Plan(ctx)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	for _, a := range r.Actions {
		if a.SegmentID == id {
			return
		}
	}
	t.Fatalf("window %s ended %s, past max_age 24h, but was not selected (actions %+v)", id, start.Add(time.Hour), r.Actions)
}

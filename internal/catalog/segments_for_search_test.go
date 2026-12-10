package catalog

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"
)

// SegmentsForSearch returns the rows in range plus every active row,
// each once, newest window first (#210).
func TestSegmentsForSearch(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	at := func(h int) time.Time { return time.Date(2026, 5, 12, h, 0, 0, 0, time.UTC) }
	path := sql.NullString{String: "x", Valid: true}
	for _, s := range []Segment{
		{ID: "s10", State: StateSealed, TimeStart: at(10), TimeEnd: at(11), LocalPath: path},
		{ID: "s12", State: StateSealed, TimeStart: at(12), TimeEnd: at(13), LocalPath: path},
		{ID: "l12", State: StateLost, TimeStart: at(12), TimeEnd: at(13)},
		{ID: "a14", State: StateActive, TimeStart: at(14), TimeEnd: at(15), LocalPath: path},
		{ID: "a15", State: StateActive, TimeStart: at(15), TimeEnd: at(16), LocalPath: path},
	} {
		if err := c.InsertSegment(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	ids := func(from, to time.Time) string {
		t.Helper()
		segs, err := c.SegmentsForSearch(ctx, from, to)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, s := range segs {
			out = append(out, s.ID)
		}
		return fmt.Sprint(out)
	}
	// Active rows come back whatever the range; lost ones never.
	if got := ids(at(12).Add(time.Minute), at(12).Add(2*time.Minute)); got != "[a15 a14 s12]" {
		t.Fatalf("12:01-12:02: %s", got)
	}
	// An active row that also overlaps the range comes back once.
	if got := ids(at(14).Add(time.Minute), at(14).Add(2*time.Minute)); got != "[a15 a14]" {
		t.Fatalf("14:01-14:02: %s", got)
	}
}

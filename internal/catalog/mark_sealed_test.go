package catalog

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

// #144: MarkSegmentSealed updates only an active row.
func TestMarkSegmentSealed_OnlyActive(t *testing.T) {
	ctx := context.Background()
	c := openTestCatalog(t)
	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	u := SealedSegmentUpdate{RowCount: 3, SizeBytes: 10, LocalPath: "/x.parquet", ParquetSHA256: "abc", TimeStart: start, TimeEnd: start.Add(time.Hour)}
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); !errors.Is(err, ErrNotActive) {
		t.Fatalf("missing row: %v, want ErrNotActive", err)
	}
	for _, state := range []string{StateLost, StateArchived, StateRehydrated, StateSealed} {
		id := "2026051214" + map[string]string{StateLost: "01", StateArchived: "02", StateRehydrated: "03", StateSealed: "04"}[state]
		if err := c.InsertSegment(ctx, Segment{ID: id, State: state, TimeStart: start, TimeEnd: start.Add(time.Hour), LocalPath: sql.NullString{String: "/keep", Valid: true}, CreatedAt: start}); err != nil {
			t.Fatal(err)
		}
		if err := c.MarkSegmentSealed(ctx, id, u); !errors.Is(err, ErrNotActive) {
			t.Fatalf("%s row: %v, want ErrNotActive", state, err)
		}
		got, err := c.GetSegment(ctx, id)
		if err != nil || got.State != state || got.LocalPath.String != "/keep" {
			t.Fatalf("%s row changed: %+v %v", state, got, err)
		}
	}
	if err := c.InsertSegment(ctx, Segment{ID: "202605121405", State: StateActive, TimeStart: start, TimeEnd: start.Add(time.Hour), CreatedAt: start}); err != nil {
		t.Fatal(err)
	}
	if err := c.MarkSegmentSealed(ctx, "202605121405", u); err != nil {
		t.Fatalf("active row: %v", err)
	}
}

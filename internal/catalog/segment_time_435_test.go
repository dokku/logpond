package catalog

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// #435: every way a segment's times get into the catalog keeps them where
// they can be read and compared, and a start repairs the rows from before.
func TestSegmentTimes435(t *testing.T) {
	ctx := context.Background()
	near := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	early, late := time.Date(-5000, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(12000, 1, 1, 0, 0, 0, 0, time.UTC)
	c, err := Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	check := func(when string) {
		t.Helper()
		for name, list := range map[string]func() ([]Segment, error){
			"SegmentsInRange":   func() ([]Segment, error) { return c.SegmentsInRange(ctx, near, near.Add(time.Hour)) },
			"SegmentsForSearch": func() ([]Segment, error) { return c.SegmentsForSearch(ctx, near, near.Add(time.Hour)) },
			"ends after 9999":   func() ([]Segment, error) { return c.SegmentsForSearch(ctx, near, late) },
			"starts before 0":   func() ([]Segment, error) { return c.SegmentsInRange(ctx, early, near.Add(time.Hour)) },
		} {
			segs, err := list()
			if err != nil || len(segs) != 3 {
				t.Errorf("%s: %s: %d segments, %v", when, name, len(segs), err)
			}
			for _, s := range segs {
				if !s.TimeStart.Equal(MinSegmentTime) || !s.TimeEnd.Equal(MaxSegmentTime) {
					t.Errorf("%s: %s: %s to %s", when, s.ID, s.TimeStart, s.TimeEnd)
				}
			}
		}
	}

	if err := c.InsertSegment(ctx, Segment{ID: "sealed", State: StateActive, TimeStart: near, TimeEnd: near.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := c.MarkSegmentSealed(ctx, "sealed", SealedSegmentUpdate{LocalPath: "/a", TimeStart: early, TimeEnd: late}); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertSegment(ctx, Segment{ID: "registered", State: StateSealed, TimeStart: early, TimeEnd: late}); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertImportedSegment(ctx, ImportedSegment{ID: "imported", TimeStart: early, TimeEnd: late, LocalPath: "/b"}); err != nil {
		t.Fatal(err)
	}
	check("written")
	if n, err := c.RepairSegmentTimes(ctx); err != nil || n != 0 {
		t.Fatalf("a repair of good rows: %d %v", n, err)
	}

	if _, err := c.DB().Exec(`INSERT INTO segments(id, state, time_start, time_end, row_count, size_bytes, created_at)
        VALUES('plain', 'sealed', ?, ?, 1, 1, ?)`, near.AddDate(0, 0, -2), near.AddDate(0, 0, -1), near); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB().Exec(`UPDATE segments SET time_start = ?, time_end = ?, window_start = ?, window_end = ? WHERE id != 'plain'`, early, late, early, late); err != nil {
		t.Fatal(err)
	}
	if n, err := c.RepairSegmentTimes(ctx); err != nil || n != 3 {
		t.Fatalf("repaired %d, %v, want 3", n, err)
	}
	if s, err := c.GetSegment(ctx, "plain"); err != nil || !s.TimeStart.Equal(near.AddDate(0, 0, -2)) || !s.TimeEnd.Equal(near.AddDate(0, 0, -1)) || s.WindowStored() {
		t.Errorf("the repair changed another row: %+v %v", s, err)
	}
	if _, err := c.DB().Exec(`DELETE FROM segments WHERE id = 'plain'`); err != nil {
		t.Fatal(err)
	}
	check("repaired")
}

// #435: a row that starts after it ends, and not at its window, has the
// two swapped.
func TestRepairSegmentTimes435_Swaps(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	w := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	if err := c.InsertImportedSegment(ctx, ImportedSegment{ID: "a", LocalPath: "/a", TimeStart: w.Add(30 * time.Minute), TimeEnd: w.Add(5 * time.Minute),
		WindowStart: w, WindowEnd: w.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if n, err := c.RepairSegmentTimes(ctx); err != nil || n != 1 {
		t.Fatalf("repaired %d, %v", n, err)
	}
	if s, err := c.GetSegment(ctx, "a"); err != nil || !s.TimeStart.Equal(w.Add(5*time.Minute)) || !s.TimeEnd.Equal(w.Add(30*time.Minute)) {
		t.Errorf("%+v %v", s, err)
	}
}

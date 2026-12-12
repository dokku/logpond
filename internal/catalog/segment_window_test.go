package catalog

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testDerive mirrors segments.WindowBounds for an hour-wide window:
// a window id or a late id (<window>-late-<n>) names its window.
func testDerive(id string) (time.Time, time.Time, bool) {
	if i := strings.Index(id, "-late-"); i >= 0 {
		id = id[:i]
	}
	t, err := time.ParseInLocation("200601021504", id, time.UTC)
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	return t, t.Add(time.Hour), true
}

// v8Migrations is the migration set before #231.
func v8Migrations() []Migration {
	var out []Migration
	for _, m := range CoreMigrations() {
		if m.Version < 9 {
			out = append(out, m)
		}
	}
	return out
}

// insertV8 writes a row with the column list a Logpond before #231
// uses, so its window is NULL.
func insertV8(t *testing.T, c *Catalog, id, state string, start, end time.Time) {
	t.Helper()
	if _, err := c.DB().Exec(`INSERT INTO segments(id, state, time_start, time_end, row_count, size_bytes, created_at)
        VALUES(?, ?, ?, ?, 1, 1, ?)`, id, state, start.UTC(), end.UTC(), start.UTC()); err != nil {
		t.Fatalf("insert %s: %v", id, err)
	}
}

func TestBackfillSegmentWindows(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.db")
	old, err := Open(ctx, path, v8Migrations())
	if err != nil {
		t.Fatalf("open v8: %v", err)
	}
	w := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	early := w.Add(-72 * time.Hour) // an old late event
	ahead := w.Add(365 * 24 * time.Hour)
	insertV8(t, old, "202605121400", StateSealed, early, ahead)
	insertV8(t, old, "202605121400-late-2", StateSealed, w.Add(-time.Hour), w.Add(-30*time.Minute))
	insertV8(t, old, "202605121300", StateArchived, w.Add(-time.Hour), w.Add(-time.Minute))
	insertV8(t, old, "imported-foreign", StateRehydrated, early, early.Add(time.Hour))
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	c, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("open v9: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	// Before the backfill a row reads its time bounds as its window.
	s, err := c.GetSegment(ctx, "202605121400")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !s.WindowStart.Equal(early) || !s.WindowEnd.Equal(ahead) {
		t.Fatalf("unfilled window = %s..%s, want the time bounds", s.WindowStart, s.WindowEnd)
	}

	n, err := c.BackfillSegmentWindows(ctx, testDerive)
	if err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if n != 4 {
		t.Fatalf("filled %d rows, want 4", n)
	}
	want := map[string][2]time.Time{
		"202605121400":        {w, w.Add(time.Hour)},
		"202605121400-late-2": {w, w.Add(time.Hour)},
		"202605121300":        {w.Add(-time.Hour), w},
		"imported-foreign":    {early, early.Add(time.Hour)},
	}
	check := func() {
		t.Helper()
		for id, win := range want {
			s, err := c.GetSegment(ctx, id)
			if err != nil {
				t.Fatalf("get %s: %v", id, err)
			}
			if !s.WindowStart.Equal(win[0]) || !s.WindowEnd.Equal(win[1]) {
				t.Errorf("%s window = %s..%s, want %s..%s", id, s.WindowStart, s.WindowEnd, win[0], win[1])
			}
		}
	}
	check()
	s, _ = c.GetSegment(ctx, "202605121400")
	if !s.TimeStart.Equal(early) || !s.TimeEnd.Equal(ahead) {
		t.Errorf("time bounds changed: %s..%s", s.TimeStart, s.TimeEnd)
	}

	// A second run fills nothing.
	if n, err := c.BackfillSegmentWindows(ctx, testDerive); err != nil || n != 0 {
		t.Fatalf("second backfill = %d, %v; want 0, nil", n, err)
	}

	// An older Logpond run after a downgrade inserts without the window
	// columns; the next start fills the row.
	insertV8(t, c, "202605121500", StateSealed, w.Add(time.Hour+time.Minute), w.Add(2*time.Hour-time.Minute))
	if n, err := c.BackfillSegmentWindows(ctx, testDerive); err != nil || n != 1 {
		t.Fatalf("backfill after downgrade = %d, %v; want 1, nil", n, err)
	}
	want["202605121500"] = [2]time.Time{w.Add(time.Hour), w.Add(2 * time.Hour)}
	check()
}

// TestSegmentReaders_NullWindow (#231): every reader of segmentColumns
// scans a row with no window, taking its time bounds as the window.
func TestSegmentReaders_NullWindow(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	w := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	insertV8(t, c, "a-sealed", StateSealed, w, w.Add(time.Hour))
	insertV8(t, c, "b-active", StateActive, w, w.Add(time.Hour))
	insertV8(t, c, "c-archived", StateArchived, w, w.Add(time.Hour))
	insertV8(t, c, "d-rehydrated", StateRehydrated, w, w.Add(time.Hour))
	if _, err := c.DB().Exec(`UPDATE segments SET local_path = '/x' WHERE id IN ('a-sealed', 'd-rehydrated')`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB().Exec(`UPDATE segments SET s3_url = 's3://b/k' WHERE id = 'c-archived'`); err != nil {
		t.Fatal(err)
	}
	from, to := w.Add(-time.Hour), w.Add(2*time.Hour)
	readers := map[string]func() ([]Segment, error){
		"ListSegments":           func() ([]Segment, error) { return c.ListSegments(ctx) },
		"SegmentsInRange":        func() ([]Segment, error) { return c.SegmentsInRange(ctx, from, to) },
		"SegmentsForSearch":      func() ([]Segment, error) { return c.SegmentsForSearch(ctx, from, to) },
		"SegmentsOverlapping":    func() ([]Segment, error) { return c.SegmentsOverlapping(ctx, from, to) },
		"ListSegmentsByState":    func() ([]Segment, error) { return c.ListSegmentsByState(ctx, StateSealed) },
		"ListLocalSegments":      func() ([]Segment, error) { return c.ListLocalSegments(ctx) },
		"ListRehydratedSegments": func() ([]Segment, error) { return c.ListRehydratedSegments(ctx) },
		"ArchivedOnlyInRange":    func() ([]Segment, error) { return c.ArchivedOnlyInRange(ctx, from, to) },
		"ListArchivedSegments":   func() ([]Segment, error) { return c.ListArchivedSegments(ctx) },
		"GetSegment": func() ([]Segment, error) {
			s, err := c.GetSegment(ctx, "a-sealed")
			return []Segment{s}, err
		},
	}
	for name, read := range readers {
		segs, err := read()
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if len(segs) == 0 {
			t.Errorf("%s: no rows", name)
		}
		for _, s := range segs {
			if !s.WindowStart.Equal(w) || !s.WindowEnd.Equal(w.Add(time.Hour)) {
				t.Errorf("%s: %s window = %s..%s", name, s.ID, s.WindowStart, s.WindowEnd)
			}
		}
	}
}

// TestInsertSegment_KeepsWindowThroughSeal (#231): the seal writes the
// events' bounds and leaves the window the active row was created with.
func TestInsertSegment_KeepsWindowThroughSeal(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	w := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	if err := c.InsertSegment(ctx, Segment{ID: "202605121400", TimeStart: w, TimeEnd: w.Add(time.Hour),
		WindowStart: w, WindowEnd: w.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	lo, hi := w.Add(-72*time.Hour), w.Add(365*24*time.Hour)
	if err := c.MarkSegmentSealed(ctx, "202605121400", SealedSegmentUpdate{RowCount: 2, SizeBytes: 1, TimeStart: lo, TimeEnd: hi}); err != nil {
		t.Fatal(err)
	}
	s, err := c.GetSegment(ctx, "202605121400")
	if err != nil {
		t.Fatal(err)
	}
	if !s.WindowStart.Equal(w) || !s.WindowEnd.Equal(w.Add(time.Hour)) || !s.TimeStart.Equal(lo) || !s.TimeEnd.Equal(hi) {
		t.Fatalf("window %s..%s time %s..%s", s.WindowStart, s.WindowEnd, s.TimeStart, s.TimeEnd)
	}
}

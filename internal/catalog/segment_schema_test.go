package catalog

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

// #143: the schema version and the bodies file's columns are stored on
// the segment row; a row without them is a version 1 segment.
func TestSegmentSchemaColumns(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	w := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)

	insertV8(t, c, "old", StateSealed, w, w.Add(time.Hour))
	if err := c.InsertSegment(ctx, Segment{ID: "plain", TimeStart: w, TimeEnd: w.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertSegment(ctx, Segment{ID: "two", TimeStart: w, TimeEnd: w.Add(time.Hour),
		SchemaVersion: sql.NullInt64{Int64: 2, Valid: true}, BodiesSize: sql.NullInt64{Int64: 99, Valid: true},
		BodiesSHA256: sql.NullString{String: "abc", Valid: true}, BodiesWindowBytes: sql.NullInt64{Int64: 7, Valid: true}}); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertImportedSegment(ctx, ImportedSegment{ID: "imported-1", TimeStart: w, TimeEnd: w.Add(time.Hour), LocalPath: "/x", SchemaVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertImportedSegment(ctx, ImportedSegment{ID: "imported-2", TimeStart: w, TimeEnd: w.Add(time.Hour), LocalPath: "/y", SchemaVersion: 2}); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]int{"old": 1, "plain": 1, "two": 2, "imported-1": 1, "imported-2": 2} {
		s, err := c.GetSegment(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if s.Schema() != want || s.SchemaVersion.Valid != (want == 2) {
			t.Errorf("%s: schema %d (%+v), want %d", id, s.Schema(), s.SchemaVersion, want)
		}
		if id == "two" && (s.BodiesSize.Int64 != 99 || s.BodiesSHA256.String != "abc" || s.BodiesWindowBytes.Int64 != 7) {
			t.Errorf("two: bodies columns %+v %+v %+v", s.BodiesSize, s.BodiesSHA256, s.BodiesWindowBytes)
		}
		if id != "two" && (s.BodiesSize.Valid || s.BodiesSHA256.Valid || s.BodiesWindowBytes.Valid) {
			t.Errorf("%s: bodies columns set", id)
		}
	}
	// A rehydrate records the retrieved manifest's version.
	if _, err := c.DB().Exec(`UPDATE segments SET state = ? WHERE id = 'old'`, StateArchived); err != nil {
		t.Fatal(err)
	}
	if err := c.MarkSegmentRehydrated(ctx, "old", RehydrateUpdate{LocalPath: "/z", SchemaVersion: 2}); err != nil {
		t.Fatal(err)
	}
	if s, _ := c.GetSegment(ctx, "old"); s.Schema() != 2 {
		t.Errorf("rehydrated: schema %d, want 2", s.Schema())
	}
	list, err := c.ListSegments(ctx)
	if err != nil || len(list) != 5 {
		t.Fatalf("ListSegments: %d, %v", len(list), err)
	}
}

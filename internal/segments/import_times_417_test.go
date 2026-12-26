package segments_test

import (
	"context"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// #417: a segment row whose times the catalog could not read back, from
// an import an older version took or from an event dated past year 9999,
// does not fail the list of segments or the start.
func TestUnreadableTimes417_StartAndLists(t *testing.T) {
	early, late := time.Date(-1, 12, 31, 0, 1, 0, 0, time.UTC), time.Date(10000, 1, 1, 23, 58, 59, 0, time.UTC)
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flush13(t, "a", 2)
	if err := e.mgr.Flush(ctx, []ingest.Event{lateEvent(early, "early"), lateEvent(late, "late")}); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if sealed, err := e.mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
	if err := e.cat.InsertImportedSegment(ctx, catalog.ImportedSegment{
		ID: "import", TimeStart: early, TimeEnd: late, WindowStart: early, WindowEnd: late, RowCount: 1, LocalPath: "/none",
	}); err != nil {
		t.Fatal(err)
	}

	if segs, err := e.cat.ListSegments(ctx); err != nil || len(segs) != 2 {
		t.Errorf("list: %d, %v", len(segs), err)
	}
	if _, err := e.newManager(t).Recover(ctx); err != nil {
		t.Errorf("recover: %v", err)
	}
	for _, id := range []string{w13, "import"} {
		seg, err := e.cat.GetSegment(ctx, id)
		if err != nil || !seg.TimeStart.Equal(catalog.MinSegmentTime) || !seg.TimeEnd.Equal(catalog.MaxSegmentTime) {
			t.Errorf("%s: %s to %s, %v", id, seg.TimeStart, seg.TimeEnd, err)
			continue
		}
		// The manifest an archive writes must hold them.
		m, err := segments.BuildManifest(id, seg.TimeStart, seg.TimeEnd, 1, 1, 1, nil, "x.parquet", "sha", false, 1)
		if err == nil {
			_, err = m.Encode()
		}
		if err != nil {
			t.Errorf("%s: manifest: %v", id, err)
		}
	}
}

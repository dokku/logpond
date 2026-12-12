package retention

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// sealWithEvents inserts the active row of the window starting at start
// and seals it with the given event bounds, as the segment manager does.
func sealWithEvents(t *testing.T, c *catalog.Catalog, start, lo, hi time.Time, path string, size int64) string {
	t.Helper()
	ctx := context.Background()
	id := segments.SegmentID(start, time.Hour)
	if err := c.InsertSegment(ctx, catalog.Segment{
		ID: id, State: catalog.StateActive, TimeStart: start, TimeEnd: start.Add(time.Hour),
		WindowStart: start, WindowEnd: start.Add(time.Hour),
		LocalPath: sql.NullString{String: path, Valid: true}, CreatedAt: start,
	}); err != nil {
		t.Fatalf("insert %s: %v", id, err)
	}
	if err := c.MarkSegmentSealed(ctx, id, catalog.SealedSegmentUpdate{
		RowCount: 1, SizeBytes: size, LocalPath: path, TimeStart: lo, TimeEnd: hi,
	}); err != nil {
		t.Fatalf("seal %s: %v", id, err)
	}
	return id
}

// Under max_size the oldest window goes first (#231), even when it
// holds an event dated a year ahead.
func TestEvaluator_MaxSize_OldestWindowFirst(t *testing.T) {
	now := time.Now().UTC().Add(2 * time.Hour)
	c := openCatalog(t)
	gb := int64(1 << 30)
	w1 := now.Add(-10 * time.Hour).Truncate(time.Hour)
	w2 := w1.Add(time.Hour)
	old := sealWithEvents(t, c, w1, w1, now.Add(365*24*time.Hour), "/tmp/w1", 5*gb)
	sealWithEvents(t, c, w2, w2, w2.Add(time.Minute), "/tmp/w2", 5*gb)
	e, err := New(Options{Catalog: c, MaxSize: 5 * gb, Now: fixedNow(now), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	r, err := e.Plan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Actions) != 1 || r.Actions[0].SegmentID != old {
		t.Fatalf("actions %+v, want only %s", r.Actions, old)
	}
	if !r.Actions[0].WindowEnd.Equal(w1.Add(time.Hour)) {
		t.Fatalf("window_end %s, want %s", r.Actions[0].WindowEnd, w1.Add(time.Hour))
	}
}

// recordingBackend keeps the refs it is asked to archive.
type recordingBackend struct {
	fakeBackend
	refs []archive.SegmentRef
}

func (r *recordingBackend) Archive(ctx context.Context, ref archive.SegmentRef) (archive.ArchiveResult, error) {
	r.refs = append(r.refs, ref)
	return r.fakeBackend.Archive(ctx, ref)
}

// Retention hands the backend the segment's window, which places it in
// the archive, and its events' bounds for the manifest (#231).
func TestEvaluator_ArchiveRefCarriesWindow(t *testing.T) {
	now := time.Now().UTC().Add(2 * time.Hour)
	c := openCatalog(t)
	file := filepath.Join(t.TempDir(), "segment.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	w := now.Add(-72 * time.Hour).Truncate(time.Hour)
	lo := w.Add(-72 * time.Hour) // an old late event
	sealWithEvents(t, c, w, lo, w.Add(time.Minute), file, 1)
	backend := &recordingBackend{}
	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, ArchiveBeforeDelete: true, BackendActive: true,
		Backend: backend, Now: fixedNow(now), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if len(backend.refs) != 1 {
		t.Fatalf("refs %+v", backend.refs)
	}
	ref := backend.refs[0]
	if !ref.WindowStart.Equal(w) || !ref.WindowEnd.Equal(w.Add(time.Hour)) || !ref.TimeStart.Equal(lo) {
		t.Fatalf("ref window %s..%s time start %s", ref.WindowStart, ref.WindowEnd, ref.TimeStart)
	}
}

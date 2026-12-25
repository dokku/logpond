package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// #231: lifecycle decisions use a segment's window, not its events'
// times.

// insertWindowSegment writes a sealed row for window start with the
// given event bounds.
func insertWindowSegment(t *testing.T, c *catalog.Catalog, start, lo, hi time.Time, dir string) string {
	t.Helper()
	id := segments.SegmentID(start, time.Hour)
	parquet := filepath.Join(dir, "segment-"+id+".parquet")
	if err := os.WriteFile(parquet, []byte("payload-"+id), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertSegment(context.Background(), catalog.Segment{
		ID: id, State: catalog.StateSealed, TimeStart: lo, TimeEnd: hi,
		WindowStart: start, WindowEnd: start.Add(time.Hour),
		RowCount: 1, SizeBytes: 1, LocalPath: sql.NullString{String: parquet, Valid: true},
		CreatedAt: start, SealedAt: sql.NullTime{Time: start.Add(time.Hour), Valid: true},
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestArchive_OlderThan_ByWindow(t *testing.T) {
	srv, cat, _ := newArchiveServer(t)
	dir := t.TempDir()
	now := time.Now().UTC()
	w1 := now.Add(-50 * time.Hour).Truncate(time.Hour)
	w2 := w1.Add(time.Hour)
	// w1 holds an event a year ahead; w2 holds only old ones. Both
	// windows are past 24h: both are archived, oldest window first.
	old := insertWindowSegment(t, cat, w1, w1, now.Add(365*24*time.Hour), dir)
	next := insertWindowSegment(t, cat, w2, w2.Add(-72*time.Hour), w2.Add(time.Minute), dir)
	insertWindowSegment(t, cat, now.Add(-2*time.Hour).Truncate(time.Hour), now.Add(-90*24*time.Hour), now, dir)

	rr := postJSON(t, srv, "/api/archive", `{"older_than":"24h"}`)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status %d %s", rr.Code, rr.Body.String())
	}
	var resp archiveResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if len(resp.Segments) != 2 || resp.Segments[0] != old || resp.Segments[1] != next {
		t.Fatalf("selected %v, want [%s %s]", resp.Segments, old, next)
	}
}

func TestListSegments_WindowFieldsAndOrder(t *testing.T) {
	srv, cat, _ := newArchiveServer(t)
	dir := t.TempDir()
	w := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	// The 13:00 window holds a late event from three days before; the
	// 12:00 window one a day ahead. The list is by window, newest first.
	insertWindowSegment(t, cat, w, w.Add(-72*time.Hour), w.Add(time.Minute), dir)
	insertWindowSegment(t, cat, w.Add(-time.Hour), w.Add(-time.Hour), w.Add(24*time.Hour), dir)
	rr := getJSON(t, srv, "/api/segments")
	var resp segmentsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil || len(resp.Segments) != 2 {
		t.Fatalf("%v %s", err, rr.Body.String())
	}
	first := resp.Segments[0]
	if first.ID != "202605121300" || first.WindowStart != "2026-05-12T13:00:00Z" || first.WindowEnd != "2026-05-12T14:00:00Z" || first.TimeStart != "2026-05-09T13:00:00Z" {
		t.Fatalf("first %+v", first)
	}
	if resp.Segments[1].ID != "202605121200" {
		t.Fatalf("second %+v", resp.Segments[1])
	}
}

// refRecorder records the refs Retrieve is called with.
type refRecorder struct {
	*retrieveBackend
	mu   sync.Mutex
	refs []archive.SegmentRef
}

func (r *refRecorder) Retrieve(ctx context.Context, ref archive.SegmentRef, outDir string) (archive.RetrieveResult, error) {
	r.mu.Lock()
	r.refs = append(r.refs, ref)
	r.mu.Unlock()
	return r.retrieveBackend.Retrieve(ctx, ref, outDir)
}

// The rehydrate handler passes the stored s3_url and the window, so the
// backend finds an object archived before #231.
func TestRehydrate_PassesStoredURLAndWindow(t *testing.T) {
	be := &refRecorder{retrieveBackend: newRetrieveBackend()}
	srv, cat, _ := newRehydrateServer(t, be)
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	registerArchivedSegment(t, cat, be.retrieveBackend, "202604120000", start, start.Add(time.Hour), []byte("p"))
	rr := postJSON(t, srv, "/api/rehydrate", `{"segment_id":"202604120000"}`)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status %d %s", rr.Code, rr.Body.String())
	}
	waitForState(t, cat, "202604120000", catalog.StateRehydrated)
	be.mu.Lock()
	defer be.mu.Unlock()
	if len(be.refs) != 1 || be.refs[0].S3URL != "s3://bkt/202604120000" || !be.refs[0].WindowStart.Equal(start) {
		t.Fatalf("refs %+v", be.refs)
	}
}

func newWindowImportServer(t *testing.T, window time.Duration) (*Server, *catalog.Catalog, string) {
	t.Helper()
	srv, cat, dir := newImportServer(t)
	srv.segmentWindow = window
	return srv, cat, dir
}

// importCases are manifests with a window, without one (the window
// comes from the id at the configured width), and with an id that
// names no window (the events' bounds).
func importCases() []struct {
	name       string
	id         string
	window     bool
	start, end time.Time
} {
	w := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	return []struct {
		name       string
		id         string
		window     bool
		start, end time.Time
	}{
		{"manifest window", "202604120100", true, w, w.Add(10 * time.Minute)},
		{"window from id", "202604120100", false, w, w.Add(30 * time.Minute)},
		{"foreign id", "from-elsewhere", false, w.Add(-time.Hour), w.Add(-time.Hour).Add(time.Hour)},
	}
}

func importManifest(id string, parquet []byte, window bool) segments.Manifest {
	w := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	m := sampleManifest(id, parquet, w.Add(-time.Hour)) // events from 00:00 to 01:00
	if window {
		m.WindowStart, m.WindowEnd = w, w.Add(10*time.Minute)
	}
	return m
}

func TestImport_Window(t *testing.T) {
	for _, tc := range importCases() {
		t.Run(tc.name, func(t *testing.T) {
			srv, cat, _ := newWindowImportServer(t, 30*time.Minute)
			parquet := parquetBytes("p")
			buf, _ := importManifest(tc.id, parquet, tc.window).Encode()
			body, ct := buildMultipartBody(t, parquet, buf)
			req := httptest.NewRequest(http.MethodPost, "/api/import", body)
			req.Header.Set("Content-Type", ct)
			rr := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rr, req)
			if rr.Code != http.StatusCreated {
				t.Fatalf("status %d %s", rr.Code, rr.Body.String())
			}
			seg, err := cat.GetSegment(context.Background(), tc.id)
			if err != nil || !seg.WindowStart.Equal(tc.start) || !seg.WindowEnd.Equal(tc.end) {
				t.Fatalf("window %s..%s %v, want %s..%s", seg.WindowStart, seg.WindowEnd, err, tc.start, tc.end)
			}
		})
	}
}

func TestImportWatcher_Window(t *testing.T) {
	for _, tc := range importCases() {
		t.Run(tc.name, func(t *testing.T) {
			_, cat, dataDir := newImportServer(t)
			importDir := filepath.Join(dataDir, "import")
			if err := os.MkdirAll(importDir, 0o755); err != nil {
				t.Fatal(err)
			}
			parquet := parquetBytes("payload-watch")
			stem := "segment-" + tc.id
			buf, _ := importManifest(tc.id, parquet, tc.window).Encode()
			for name, data := range map[string][]byte{stem + ".parquet": parquet, stem + ".manifest.json": buf, stem + ".ready": []byte("go")} {
				if err := os.WriteFile(filepath.Join(importDir, name), data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			w := NewImportWatcher(ImportWatcherOptions{DataDir: dataDir, Catalog: cat, TTL: time.Hour, SegmentWindow: 30 * time.Minute})
			if err := w.Sweep(context.Background()); err != nil {
				t.Fatal(err)
			}
			seg, err := cat.GetSegment(context.Background(), tc.id)
			if err != nil || !seg.WindowStart.Equal(tc.start) || !seg.WindowEnd.Equal(tc.end) {
				t.Fatalf("window %s..%s %v, want %s..%s", seg.WindowStart, seg.WindowEnd, err, tc.start, tc.end)
			}
		})
	}
}

package ui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// #231: the Admin view's Segments list, import and rehydrate use a
// segment's window.

func TestSegmentRow_ShowsWindow(t *testing.T) {
	w := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	row := toSegmentRowAt(catalog.Segment{
		ID: "202605121300", State: catalog.StateSealed,
		TimeStart: w.Add(-3*time.Hour - 48*time.Minute), TimeEnd: w.Add(59 * time.Minute),
		WindowStart: w, WindowEnd: w.Add(time.Hour),
	}, w.Add(2*time.Hour))
	if row.TimeRange != "13:00–14:00" {
		t.Fatalf("time range %q, want the window", row.TimeRange)
	}
}

func TestSortSegmentsByTimeDesc_ByWindow(t *testing.T) {
	w := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	segs := []catalog.Segment{
		{ID: "202605121200", TimeStart: w.Add(-time.Hour), WindowStart: w.Add(-time.Hour)},
		{ID: "202605121300", TimeStart: w.Add(-72 * time.Hour), WindowStart: w},
		{ID: "202605121300-late-1", TimeStart: w.Add(-96 * time.Hour), WindowStart: w},
	}
	SortSegmentsByTimeDesc(segs)
	if segs[0].ID != "202605121300-late-1" || segs[1].ID != "202605121300" || segs[2].ID != "202605121200" {
		t.Fatalf("order %s %s %s", segs[0].ID, segs[1].ID, segs[2].ID)
	}
}

// The Admin import takes the window its id names at segment_window when
// the manifest has none.
func TestAdminImport_Window(t *testing.T) {
	e := newRH156(t, 0)
	e.srv.segmentWindow = 30 * time.Minute
	parquet := parquettest.Bytes("payload")
	sum := sha256.Sum256(parquet)
	w := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	m := segments.Manifest{
		ManifestVersion: segments.ManifestVersion, SchemaVersion: 1, SegmentID: "202604120100",
		TimeStart: w.Add(-time.Hour), TimeEnd: w, RowCount: 1, SizeBytes: int64(len(parquet)),
		ParquetFilename: segments.ParquetFilename("202604120100"), ParquetSHA256: hex.EncodeToString(sum[:]),
	}
	mbuf, _ := m.Encode()
	body := &bytes.Buffer{}
	mw := multipart.NewWriter(body)
	pw, _ := mw.CreateFormFile("parquet", "segment.parquet")
	_, _ = pw.Write(parquet)
	mf, _ := mw.CreateFormFile("manifest", "manifest.json")
	_, _ = mf.Write(mbuf)
	_ = mw.Close()
	req := httptest.NewRequest(http.MethodPost, "/ui/admin/import", body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("HX-Request", "true")
	rr := httptest.NewRecorder()
	e.h.ServeHTTP(rr, req)
	seg, err := e.cat.GetSegment(context.Background(), "202604120100")
	if err != nil {
		t.Fatalf("import: %v (%d %s)", err, rr.Code, rr.Body)
	}
	if !seg.WindowStart.Equal(w) || !seg.WindowEnd.Equal(w.Add(30*time.Minute)) {
		t.Fatalf("window %s..%s", seg.WindowStart, seg.WindowEnd)
	}
}

// refsBackend records the refs Retrieve is called with.
type refsBackend struct {
	rh156Backend
	mu   *sync.Mutex
	refs *[]archive.SegmentRef
}

func (b refsBackend) Retrieve(ctx context.Context, ref archive.SegmentRef, outDir string) (archive.RetrieveResult, error) {
	b.mu.Lock()
	*b.refs = append(*b.refs, ref)
	b.mu.Unlock()
	return b.rh156Backend.Retrieve(ctx, ref, outDir)
}

// The Admin rehydrate passes the stored s3_url and the window, so the
// backend finds an object archived before #231.
func TestAdminRehydrate_PassesStoredURLAndWindow(t *testing.T) {
	e := newRH156(t, 7*24*time.Hour)
	var mu sync.Mutex
	var refs []archive.SegmentRef
	e.srv.archiveBackend = refsBackend{mu: &mu, refs: &refs}
	w := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	if err := e.cat.InsertSegment(context.Background(), catalog.Segment{
		ID: "202604120000", State: catalog.StateArchived, TimeStart: w.Add(-72 * time.Hour), TimeEnd: w.Add(time.Minute),
		WindowStart: w, WindowEnd: w.Add(time.Hour), RowCount: 1, SizeBytes: 7, CreatedAt: w,
		S3URL: sql.NullString{String: "s3://logs/segments/2026/04/09/00/segment-202604120000.parquet", Valid: true},
	}); err != nil {
		t.Fatal(err)
	}
	if rr := e.do(http.MethodPost, "/ui/admin/segments/202604120000/rehydrate", url.Values{"keep": {"1"}}); rr.Code != http.StatusOK {
		t.Fatalf("rehydrate %d %s", rr.Code, rr.Body)
	}
	waitUIJob(t, e, "202604120000")
	mu.Lock()
	defer mu.Unlock()
	if len(refs) != 1 || refs[0].S3URL != "s3://logs/segments/2026/04/09/00/segment-202604120000.parquet" || !refs[0].WindowStart.Equal(w) {
		t.Fatalf("refs %+v", refs)
	}
}

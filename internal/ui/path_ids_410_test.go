package ui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"html"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// plantedIDs410 are ids an older version may have imported. Unescaped in
// a URL, several of them name another route.
var plantedIDs410 = []string{
	"x/../../outside", "../facets/status", "../../users/1", "a/b", "a?x=1", "a#b", "50%", "a%2Fb", `a" hx-get="/x`, "a b", `a\b`, "é", "ok-1",
}

func attr410(t *testing.T, body, name string) string {
	t.Helper()
	m := regexp.MustCompile(`\s` + name + `="([^"]*)"`).FindStringSubmatch(body)
	if m == nil {
		return ""
	}
	return html.UnescapeString(m[1])
}

// #410: whatever a segment's id, its buttons call their own route with
// that id, and the row can be evicted.
func TestAdminSegments410_ButtonsStayOnTheirRoute(t *testing.T) {
	e := newRH156(t, 0)
	routes := e.h.(chi.Router)
	route := func(method, u string) string {
		p, err := url.Parse(u)
		if err != nil {
			t.Fatal(err)
		}
		// As a browser resolves it: the escaped path's dot segments go.
		p = (&url.URL{Scheme: "http", Host: "h", Path: "/admin/segments"}).ResolveReference(p)
		return routes.Find(chi.NewRouteContext(), method, p.EscapedPath())
	}
	at := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	victim := filepath.Join(e.dir, "outside.parquet")
	if err := os.WriteFile(victim, []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, id := range plantedIDs410 {
		seg := catalog.Segment{ID: id, State: catalog.StateSealed, TimeStart: at, TimeEnd: at.Add(time.Hour), RowCount: 1, SizeBytes: 4,
			LocalPath: sql.NullString{String: victim, Valid: true}, CreatedAt: at}
		row := func() string {
			rr := httptest.NewRecorder()
			e.srv.renderHTML(rr, "fragments/admin_segment_row.html", toSegmentRow(seg), http.StatusOK)
			return rr.Body.String()
		}
		if u := attr410(t, row(), "hx-post"); route(http.MethodPost, u) != "/ui/admin/segments/{id}/archive" {
			t.Errorf("%q: Archive goes to %s", id, u)
		}
		seg.State = catalog.StateRehydrated
		body := row()
		u := attr410(t, body, "hx-delete")
		if route(http.MethodDelete, u) != "/ui/admin/rehydrated/{id}" || attr410(t, body, "hx-target") != "closest tr" {
			t.Errorf("%q: Evict goes to %s: %s", id, u, body)
			continue
		}
		if err := e.cat.InsertSegment(context.Background(), seg); err != nil {
			t.Fatal(err)
		}
		if rr := e.do(http.MethodPatch, u, url.Values{"keep": {"persistent"}}); rr.Code != http.StatusOK && rr.Code != http.StatusConflict {
			t.Errorf("%q: extend %d %s", id, rr.Code, rr.Body)
		}
		if rr := e.do(http.MethodDelete, u, nil); rr.Code != http.StatusOK {
			t.Errorf("%q: evict %d %s", id, rr.Code, rr.Body)
		}
		if got, err := e.cat.GetSegment(context.Background(), id); err != nil || got.State != catalog.StateLost {
			t.Errorf("%q: %+v, %v", id, got, err)
		}
		if strings.Contains(id, "/") {
			if _, err := os.Stat(victim); err != nil {
				t.Fatalf("%q: deleted the file outside the folders: %v", id, err)
			}
		} else if err := os.WriteFile(victim, []byte("mine"), 0o600); err != nil {
			t.Fatal(err)
		}

		rr := httptest.NewRecorder()
		e.srv.renderHTML(rr, "fragments/admin_job_row.html", jobRowView{SegmentID: id, JobID: "arc-1", State: "running"}, http.StatusOK)
		p, err := url.Parse(attr410(t, rr.Body.String(), "hx-get"))
		if err != nil || p.Path != "/ui/admin/jobs/arc-1" || p.Query().Get("segment_id") != id || len(p.Query()) != 1 {
			t.Errorf("%q: the job polls %v, %v", id, p, err)
		}
	}
	// A browser resolves these however they are escaped: no button.
	for _, id := range []string{".", ".."} {
		for _, state := range []string{catalog.StateSealed, catalog.StateRehydrated} {
			if a := toSegmentRow(catalog.Segment{ID: id, State: state, LocalPath: sql.NullString{String: "x", Valid: true}}).Action; a.Kind != "none" {
				t.Errorf("%q %s: %+v", id, state, a)
			}
		}
	}
}

// #410: the Admin form records the size of the file it received, and
// refuses negative counts and an oversized manifest.
func TestAdminImport410_Sizes(t *testing.T) {
	e := newRH156(t, 0)
	parquet := parquettest.Bytes("payload")
	sum := sha256.Sum256(parquet)
	at := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	post := func(ctx context.Context, m segments.Manifest) string {
		buf, _ := m.Encode()
		body := &bytes.Buffer{}
		mw := multipart.NewWriter(body)
		pw, _ := mw.CreateFormFile("parquet", "p")
		_, _ = pw.Write(parquet)
		mf, _ := mw.CreateFormFile("manifest", "m")
		_, _ = mf.Write(buf)
		_ = mw.Close()
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/ui/admin/import", body)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		rr := httptest.NewRecorder()
		e.h.ServeHTTP(rr, req)
		return rr.Body.String()
	}
	manifest := func(id string) segments.Manifest {
		return segments.Manifest{ManifestVersion: 1, SchemaVersion: 1, SegmentID: id, TimeStart: at, TimeEnd: at.Add(time.Hour), RowCount: 1,
			SizeBytes: 1 << 50, ParquetFilename: "p", ParquetSHA256: hex.EncodeToString(sum[:])}
	}
	good, zeros := parquet, make([]byte, 64)
	zsum := sha256.Sum256(zeros)
	parquet = zeros
	z := manifest("zeros")
	z.ParquetSHA256 = hex.EncodeToString(zsum[:])
	if s := post(context.Background(), z); !strings.Contains(s, "not a Parquet") {
		t.Errorf("zeros: %s", s)
	}
	parquet = good
	post(context.Background(), manifest("one"))
	if seg, err := e.cat.GetSegment(context.Background(), "one"); err != nil || seg.SizeBytes != int64(len(parquet)) {
		t.Errorf("%+v, %v", seg, err)
	}
	negative, huge := manifest("two"), manifest("three")
	negative.RowCount = -1
	huge.SourceNames = []string{strings.Repeat("a", segments.MaxManifestBytes)}
	if s := post(context.Background(), negative); !strings.Contains(s, "negative") {
		t.Errorf("%s", s)
	}
	if s := post(context.Background(), huge); !strings.Contains(s, "larger than") {
		t.Errorf("%.500s", s)
	}

	// A cancel during the insert leaves a row with its files, or neither.
	for i := range 80 {
		id := "c" + time.Duration(i).String()
		ctx, cancel := context.WithCancel(context.Background())
		final := filepath.Join(e.dir, "rehydrated", segments.ManifestFilename(id))
		go func() {
			defer cancel()
			for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
				if _, err := os.Stat(final); err == nil {
					time.Sleep(time.Duration(i%40) * 25 * time.Microsecond)
					return
				}
			}
		}()
		post(ctx, manifest(id))
		cancel()
		_, err := e.cat.GetSegment(context.Background(), id)
		_, ferr := os.Stat(filepath.Join(e.dir, "rehydrated", segments.ParquetFilename(id)))
		if (err == nil) != (ferr == nil) {
			t.Errorf("%s: row %v, file %v", id, err, ferr)
		}
	}
}

// falseSize410 retrieves a segment whose manifest gives a false size.
type falseSize410 struct{ rh156Backend }

func (b falseSize410) Retrieve(ctx context.Context, ref archive.SegmentRef, dir string) (archive.RetrieveResult, error) {
	res, err := b.rh156Backend.Retrieve(ctx, ref, dir)
	res.Manifest.SizeBytes = 1 << 50
	return res, err
}

// #410: a rehydrate from the Segments tab records the downloaded file's
// size.
func TestAdminRehydrate410_RealSize(t *testing.T) {
	e := newRH156(t, 0)
	e.srv.archiveBackend = falseSize410{}
	rh156Insert(t, e.cat, e.dir, "a1", catalog.StateArchived, nil)
	if rr := e.do(http.MethodPost, "/ui/admin/segments/a1/rehydrate", url.Values{"keep": {"1"}}); rr.Code != http.StatusOK {
		t.Fatalf("%d %s", rr.Code, rr.Body)
	}
	waitUIJob(t, e, "a1")
	if seg, err := e.cat.GetSegment(context.Background(), "a1"); err != nil || seg.SizeBytes != 7 {
		t.Fatalf("%+v, %v", seg, err)
	}
}

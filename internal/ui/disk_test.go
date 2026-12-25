package ui

import (
	"bytes"
	"context"
	"fmt"
	"io"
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

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace/disktest"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// #144: the Admin view's rehydrate is refused at flood and past the
// threshold with 429 and the refusal text; no job is created.
func TestAdminRehydrate_DiskFullRefused(t *testing.T) {
	e := newRH156(t, 0)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	e.srv.disk = mon
	rh156Insert(t, e.cat, e.dir, "a1", catalog.StateArchived, nil)

	fs.Flood()
	rr := e.do(http.MethodPost, "/ui/admin/segments/a1/rehydrate", url.Values{"keep": {"1"}})
	if rr.Code != http.StatusTooManyRequests || !strings.Contains(rr.Body.String(), "disk is nearly full") {
		t.Fatalf("at flood: %d %s", rr.Code, rr.Body)
	}
	fs.SetFree(disktest.GiB + 3)
	rr = e.do(http.MethodPost, "/ui/admin/segments/a1/rehydrate", url.Values{"keep": {"1"}})
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("past the threshold: %d %s", rr.Code, rr.Body)
	}
	var n int
	if err := e.cat.DB().QueryRow("SELECT count(*) FROM jobs").Scan(&n); err != nil || n != 0 {
		t.Fatalf("refused rehydrates created %d jobs (%v)", n, err)
	}
}

// blockingRetrieve starts a download and waits for its context.
type blockingRetrieve struct {
	rh156Backend
	started chan struct{}
}

func (b blockingRetrieve) Retrieve(ctx context.Context, ref archive.SegmentRef, outDir string) (archive.RetrieveResult, error) {
	if err := os.WriteFile(filepath.Join(outDir, segments.ParquetFilename(ref.ID)+".tmp"), []byte("PAR1"), 0o644); err != nil {
		return archive.RetrieveResult{}, err
	}
	close(b.started)
	<-ctx.Done()
	return archive.RetrieveResult{}, ctx.Err()
}

// A running UI rehydrate cancelled at flood records disk_full and
// leaves nothing in rehydrated/.
func TestAdminRehydrate_RunningJobStoppedAtFlood(t *testing.T) {
	e := newRH156(t, 0)
	be := blockingRetrieve{started: make(chan struct{})}
	e.srv.archiveBackend = archive.NewLive(be)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	e.srv.disk = mon
	rh156Insert(t, e.cat, e.dir, "a1", catalog.StateArchived, nil)
	rr := e.do(http.MethodPost, "/ui/admin/segments/a1/rehydrate", url.Values{"keep": {"1"}})
	m := regexp.MustCompile(`/ui/admin/jobs/([^?"]+)\?`).FindStringSubmatch(rr.Body.String())
	if rr.Code != http.StatusOK || m == nil {
		t.Fatalf("rehydrate: %d %s", rr.Code, rr.Body)
	}
	<-be.started
	fs.Flood()
	deadline := time.Now().Add(5 * time.Second)
	for {
		job, err := e.srv.jobs.Get(context.Background(), m[1])
		if err == nil && job.State == "failed" {
			if fmt.Sprint(job.Error) != "map[message:disk_full]" {
				t.Fatalf("job error %v", job.Error)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job never failed: %+v %v", job, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	entries, _ := os.ReadDir(filepath.Join(e.dir, "rehydrated"))
	if len(entries) != 0 {
		t.Fatalf("rehydrated/ holds %d entries", len(entries))
	}
}

func adminImportBody(t *testing.T, size int) ([]byte, string) {
	t.Helper()
	body := &bytes.Buffer{}
	mw := multipart.NewWriter(body)
	pw, _ := mw.CreateFormFile("parquet", "segment.parquet")
	_, _ = pw.Write(parquettest.Bytes(strings.Repeat("p", size)))
	mf, _ := mw.CreateFormFile("manifest", "manifest.json")
	_, _ = mf.Write([]byte("{}"))
	_ = mw.Close()
	return body.Bytes(), mw.FormDataContentType()
}

type floodAfter struct {
	r    io.Reader
	n    int
	half int
	fs   *disktest.FS
}

func (f *floodAfter) Read(p []byte) (int, error) {
	if f.n >= f.half && f.fs != nil {
		f.fs.Flood()
		f.fs = nil
	}
	if len(p) > 4096 {
		p = p[:4096]
	}
	n, err := f.r.Read(p)
	f.n += n
	return n, err
}

// The Admin import shows the refusal as its error, at flood and when
// the reader stops mid-body, and leaves no stage directory.
func TestAdminImport_DiskFull(t *testing.T) {
	e := newRH156(t, 0)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	e.srv.disk = mon
	body, ct := adminImportBody(t, 64<<10)
	post := func(r io.Reader) string {
		req := httptest.NewRequest(http.MethodPost, "/ui/admin/import", r)
		req.Header.Set("Content-Type", ct)
		req.Header.Set("HX-Request", "true")
		req.ContentLength = int64(len(body))
		rr := httptest.NewRecorder()
		e.h.ServeHTTP(rr, req)
		return rr.Body.String()
	}
	fs.Flood()
	if out := post(bytes.NewReader(body)); !strings.Contains(out, "disk is nearly full") || !strings.Contains(out, "import refused") {
		t.Fatalf("at flood: %s", out)
	}
	fs.SetFree(50 * disktest.GiB)
	if out := post(&floodAfter{r: bytes.NewReader(body), half: len(body) / 2, fs: fs}); !strings.Contains(out, "disk is nearly full") {
		t.Fatalf("stopped mid-body: %s", out)
	}
	entries, _ := os.ReadDir(filepath.Join(e.dir, "rehydrated"))
	if len(entries) != 0 {
		t.Fatalf("rehydrated/ holds %d entries", len(entries))
	}
	if mon.Reserved() != 0 {
		t.Fatalf("%d bytes still reserved", mon.Reserved())
	}
}

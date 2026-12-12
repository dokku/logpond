package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/diskspace/disktest"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/segments"
)

// #144: at the reserve ingest answers 429 disk_full with Retry-After 30
// and leaves the buffer alone; an unauthenticated caller gets 401
// first; ingest accepts again once space is back. Each refusal reason
// is counted under its own label.
func TestIngest_DiskFull(t *testing.T) {
	srv, buf, m := newTestServerWithTokens(t, 1<<20, map[string][]string{"default": {"tok"}})
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	fs.Flood()

	if rr := authedPost(srv, "default", ""); rr.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated at flood: %d, want 401", rr.Code)
	}
	rr := authedPost(srv, "default", "Bearer tok")
	if rr.Code != http.StatusTooManyRequests || rr.Header().Get("Retry-After") != "30" {
		t.Fatalf("at flood: %d Retry-After %q", rr.Code, rr.Header().Get("Retry-After"))
	}
	mustErrorCode(t, rr, "disk_full")
	if buf.Len() != 0 {
		t.Fatalf("buffer holds %d events after a disk_full refusal", buf.Len())
	}
	if n := counterValue(t, m.IngestRefusedTotal.WithLabelValues(metrics.RefusedDiskFull)); n != 1 {
		t.Fatalf("disk_full refusals counted %v", n)
	}

	fs.SetFree(50 * disktest.GiB)
	if rr := authedPost(srv, "default", "Bearer tok"); rr.Code != http.StatusAccepted {
		t.Fatalf("after release: %d %s", rr.Code, rr.Body)
	}
}

func TestIngest_RefusalsCountedByReason(t *testing.T) {
	srv, buf, m := newTestServerWithTokens(t, 1, nil)
	if err := buf.Append([]ingest.Event{{Message: "filled"}}); err != nil {
		t.Fatal(err)
	}
	rr := authedPost(srv, "default", "")
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want buffer_full", rr.Code)
	}
	mustErrorCode(t, rr, "buffer_full")
	if n := counterValue(t, m.IngestRefusedTotal.WithLabelValues(metrics.RefusedBufferFull)); n != 1 {
		t.Fatalf("buffer_full refusals counted %v", n)
	}
	if n := counterValue(t, m.IngestRefusedTotal.WithLabelValues(metrics.RefusedDiskFull)); n != 0 {
		t.Fatalf("disk_full counted %v for a buffer_full refusal", n)
	}
}

// Rehydrate is refused at flood and when its bytes would take free
// space below the reserve; a refused job is never created.
func TestRehydrate_DiskFullRefused(t *testing.T) {
	be := newRetrieveBackend()
	srv, cat, _ := newRehydrateServer(t, be)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	registerArchivedSegment(t, cat, be, "202604120000", start, start.Add(time.Hour), bytes.Repeat([]byte("x"), 200))
	body := `{"segment_id":"202604120000"}`

	fs.Flood()
	rr := postJSON(t, srv, "/api/rehydrate", body)
	if rr.Code != http.StatusTooManyRequests || rr.Header().Get("Retry-After") == "" {
		t.Fatalf("at flood: %d %s", rr.Code, rr.Body)
	}
	mustErrorCode(t, rr, "disk_full")

	fs.SetFree(disktest.GiB + 100)
	rr = postJSON(t, srv, "/api/rehydrate", body)
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("past the threshold: %d %s", rr.Code, rr.Body)
	}
	mustErrorCode(t, rr, "disk_full")
	var n int
	if err := cat.DB().QueryRow("SELECT count(*) FROM jobs").Scan(&n); err != nil || n != 0 {
		t.Fatalf("refused rehydrates created %d jobs (%v)", n, err)
	}
	if mon.Reserved() != 0 {
		t.Fatalf("refusals left %d bytes reserved", mon.Reserved())
	}
}

// #284: an idle instance at the default expected load with modest free
// space admits a rehydrate; it is not projected an hour of expected
// load. A rehydrate that does not fit beside the reserve is refused
// with the reserve and the shortfall in the message.
func TestRehydrate_IdleInstanceAdmitted(t *testing.T) {
	be := newRetrieveBackend()
	srv, cat, _ := newRehydrateServer(t, be)
	terms := diskspace.Terms{ExpectedGrowth: 1.6e6, SealSeconds: 252, QuerySpill: diskspace.QuerySpillBytes, Window: time.Hour}
	mon, fs := disktest.NewWith(t, 3*disktest.GiB, terms, time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC))
	srv.disk = mon
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	registerArchivedSegment(t, cat, be, "202604120000", start, start.Add(time.Hour), bytes.Repeat([]byte("x"), 200))
	body := `{"segment_id":"202604120000"}`

	// Just started at :00, the hour is projected at the expected load.
	rr := postJSON(t, srv, "/api/rehydrate", body)
	mustErrorCode(t, rr, "disk_full")
	if !strings.Contains(rr.Body.String(), "projected from expected_load for the 60 minutes left") {
		t.Fatalf("just started: %s", rr.Body)
	}
	// Ten idle minutes later the observed rate, 0, projects the rest.
	fs.Idle(10 * time.Minute)
	fs.SetFree(2*disktest.GiB + 100)
	rr = postJSON(t, srv, "/api/rehydrate", body)
	mustErrorCode(t, rr, "disk_full")
	if msg := rr.Body.String(); !strings.Contains(msg, "2GiB must stay free for the reserve, but") || !strings.Contains(msg, "short by") {
		t.Fatalf("past the reserve: %s", msg)
	}
	fs.SetFree(3 * disktest.GiB)
	if rr := postJSON(t, srv, "/api/rehydrate", body); rr.Code != http.StatusAccepted {
		t.Fatalf("idle with 3GiB free: %d %s", rr.Code, rr.Body)
	}
}

// blockingBackend writes the manifest, starts the Parquet's .tmp and
// waits for its context, like an S3 download cancelled midway.
type blockingBackend struct {
	*retrieveBackend
	started chan struct{}
}

func (b *blockingBackend) Retrieve(ctx context.Context, ref archive.SegmentRef, outDir string) (archive.RetrieveResult, error) {
	if err := segments.WriteManifestFile(b.manifests[ref.ID], filepath.Join(outDir, segments.ManifestFilename(ref.ID))); err != nil {
		return archive.RetrieveResult{}, err
	}
	if err := os.WriteFile(filepath.Join(outDir, segments.ParquetFilename(ref.ID)+".tmp"), []byte("PAR1"), 0o644); err != nil {
		return archive.RetrieveResult{}, err
	}
	close(b.started)
	<-ctx.Done()
	return archive.RetrieveResult{}, ctx.Err()
}

// A running rehydrate is cancelled when the level reaches flood: the job
// records disk_full, rehydrated/ holds nothing of it and its
// reservation is released.
func TestRehydrate_RunningJobStoppedAtFlood(t *testing.T) {
	be := &blockingBackend{retrieveBackend: newRetrieveBackend(), started: make(chan struct{})}
	srv, cat, dataDir := newRehydrateServer(t, be)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	registerArchivedSegment(t, cat, be.retrieveBackend, "202604120000", start, start.Add(time.Hour), []byte("parquet"))
	rr := postJSON(t, srv, "/api/rehydrate", `{"segment_id":"202604120000"}`)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status %d %s", rr.Code, rr.Body)
	}
	var resp rehydrateResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	<-be.started
	fs.Flood()
	deadline := time.Now().Add(5 * time.Second)
	for {
		job, err := srv.jobs.Get(context.Background(), resp.JobID)
		if err == nil && job.State == "failed" {
			if fmt.Sprint(job.Error) != "map[message:disk_full]" {
				t.Fatalf("job error %v, want disk_full", job.Error)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job never failed: %+v %v", job, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	entries, _ := os.ReadDir(filepath.Join(dataDir, "rehydrated"))
	if len(entries) != 0 {
		t.Fatalf("rehydrated/ holds %d entries after the cancelled job", len(entries))
	}
	if mon.Reserved() != 0 {
		t.Fatalf("%d bytes still reserved", mon.Reserved())
	}
}

func importRequest(t *testing.T, id string, body io.Reader, ct string, length int64) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/import", body)
	req.Header.Set("Content-Type", ct)
	req.ContentLength = length
	return req
}

func importBody(t *testing.T, id string, size int) ([]byte, string) {
	t.Helper()
	parquet := parquetBytes(strings.Repeat("p", size))
	m := sampleManifest(id, parquet, time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC))
	manifest, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	body, ct := buildMultipartBody(t, parquet, manifest)
	return body.Bytes(), ct
}

// Import is refused at flood and from its Content-Length before the body
// is read.
func TestImport_DiskFullRefused(t *testing.T) {
	srv, _, dataDir := newImportServer(t)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	body, ct := importBody(t, "202604120100", 1000)

	fs.Flood()
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, importRequest(t, "202604120100", bytes.NewReader(body), ct, int64(len(body))))
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("at flood: %d %s", rr.Code, rr.Body)
	}
	mustErrorCode(t, rr, "disk_full")

	fs.SetFree(disktest.GiB + 100)
	rr = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, importRequest(t, "202604120100", bytes.NewReader(body), ct, int64(len(body))))
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("past the threshold: %d %s", rr.Code, rr.Body)
	}
	mustErrorCode(t, rr, "disk_full")
	if _, err := os.Stat(filepath.Join(dataDir, "rehydrated")); err == nil {
		entries, _ := os.ReadDir(filepath.Join(dataDir, "rehydrated"))
		if len(entries) != 0 {
			t.Fatalf("rehydrated/ holds %d entries", len(entries))
		}
	}
}

// floodingReader floods the disk once half its bytes are read.
type floodingReader struct {
	r    io.Reader
	n    int
	half int
	fs   *disktest.FS
}

func (f *floodingReader) Read(p []byte) (int, error) {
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

// A running import stopped by the level-checking reader answers 429
// disk_full, not 413, and leaves no stage directory.
func TestImport_StoppedAtFlood(t *testing.T) {
	srv, cat, dataDir := newImportServer(t)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	body, ct := importBody(t, "202604120100", 64<<10)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, importRequest(t, "202604120100", &floodingReader{r: bytes.NewReader(body), half: len(body) / 2, fs: fs}, ct, int64(len(body))))
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("stopped import: %d %s", rr.Code, rr.Body)
	}
	mustErrorCode(t, rr, "disk_full")
	entries, _ := os.ReadDir(filepath.Join(dataDir, "rehydrated"))
	if len(entries) != 0 {
		t.Fatalf("rehydrated/ holds %d entries", len(entries))
	}
	if _, err := cat.GetSegment(context.Background(), "202604120100"); err == nil {
		t.Fatal("stopped import registered the segment")
	}
	if mon.Reserved() != 0 {
		t.Fatalf("%d bytes still reserved", mon.Reserved())
	}
}

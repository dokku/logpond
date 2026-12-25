package ui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

func hash411(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// upload411 posts an import of parquet as segment id to h and returns
// the answer.
func upload411(h http.Handler, path string, parquet, manifest []byte) *httptest.ResponseRecorder {
	body := &bytes.Buffer{}
	mw := multipart.NewWriter(body)
	pw, _ := mw.CreateFormFile("parquet", "segment.parquet")
	_, _ = pw.Write(parquet)
	mf, _ := mw.CreateFormFile("manifest", "manifest.json")
	_, _ = mf.Write(manifest)
	_ = mw.Close()
	req := httptest.NewRequest(http.MethodPost, path, body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("HX-Request", "true")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

// #411: one new id imported at once by the HTTP route, the watched
// folder and the Admin form, each with other content. Exactly one is
// stored, whole, and the others are told that it exists.
func TestImport411_ParallelRoutes(t *testing.T) {
	ctx := context.Background()
	e := newRH156(t, time.Hour)
	buf := ingest.NewBuffer(1 << 20)
	srv := api.New(api.Options{
		Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{}, Catalog: e.cat, DataDir: e.dir, RehydrationTTL: time.Hour,
	})
	at := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	importDir := filepath.Join(e.dir, "import")
	if err := os.MkdirAll(importDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for round := range 25 {
		id := fmt.Sprintf("race-%d", round)
		make1 := func(who string) (parquet, manifest []byte) {
			parquet = parquettest.Bytes(strings.Repeat(who, 200))
			m := segments.Manifest{
				ManifestVersion: 1, SchemaVersion: 1, SegmentID: id, TimeStart: at, TimeEnd: at.Add(time.Hour), RowCount: 1,
				SizeBytes: int64(len(parquet)), ParquetFilename: segments.ParquetFilename(id), ParquetSHA256: hash411(parquet),
			}
			manifest, _ = m.Encode()
			return parquet, manifest
		}
		var mu sync.Mutex
		var won, lost []string
		done := func(who string, ok bool, said string) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case ok:
				won = append(won, who)
			case strings.Contains(said, "already exists"):
				lost = append(lost, who)
			default:
				t.Errorf("%s: %s: %s", id, who, said)
			}
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		run := func(fn func()) {
			wg.Add(1)
			go func() { defer wg.Done(); <-start; fn() }()
		}
		for i := range 3 {
			p, m := make1(fmt.Sprintf("http%d", i))
			run(func() {
				rr := upload411(srv.Handler(), "/api/import", p, m)
				done(fmt.Sprintf("http%d", i), rr.Code == http.StatusCreated, rr.Body.String())
			})
			p2, m2 := make1(fmt.Sprintf("form%d", i))
			run(func() {
				rr := upload411(e.h, "/ui/admin/import", p2, m2)
				_, err := os.Stat(filepath.Join(e.dir, "rehydrated"))
				done(fmt.Sprintf("form%d", i), err == nil && !strings.Contains(rr.Body.String(), "already exists") && strings.Contains(rr.Body.String(), "Imported"), rr.Body.String())
			})
		}
		p, m := make1("watch")
		for name, data := range map[string][]byte{".parquet": p, ".manifest.json": m, ".ready": nil} {
			if err := os.WriteFile(filepath.Join(importDir, id+name), data, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		watcher := api.NewImportWatcher(api.ImportWatcherOptions{DataDir: e.dir, Catalog: e.cat, TTL: time.Hour})
		run(func() {
			var said string
			// A busy id is left for the next sweep.
			for range 200 {
				if err := watcher.Sweep(ctx); err != nil {
					said = err.Error()
					break
				}
				if _, err := os.Stat(filepath.Join(importDir, "imported", id)); err == nil {
					done("watch", true, "")
					return
				}
				if b, err := os.ReadFile(filepath.Join(importDir, "failed", id, "error.txt")); err == nil {
					said = string(b)
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			done("watch", false, said)
		})
		close(start)
		wg.Wait()

		if len(won) != 1 || len(lost) != 6 {
			t.Errorf("%s: won %v, lost %v", id, won, lost)
		}
		seg, err := e.cat.GetSegment(ctx, id)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		stored, err := os.ReadFile(seg.LocalPath.String)
		if err != nil || hash411(stored) != seg.ParquetSHA256.String {
			t.Errorf("%s: the stored file is not the one the row names: %v", id, err)
		}
		if len(won) == 1 && !strings.Contains(string(stored), won[0]) {
			t.Errorf("%s: %s won, and the file is another's", id, won[0])
		}
		sm, err := segments.ReadManifestFile(segments.LocalFilesOf(seg).Manifest)
		if err != nil || sm.ParquetSHA256 != seg.ParquetSHA256.String {
			t.Errorf("%s: the stored manifest is not the winner's: %v", id, err)
		}
	}
	left, _ := filepath.Glob(filepath.Join(e.dir, "rehydrated", ".*"))
	if len(left) != 0 {
		t.Errorf("left in rehydrated/: %v", left)
	}
}

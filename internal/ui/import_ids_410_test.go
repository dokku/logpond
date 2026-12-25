package ui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// #410: the Admin import form refuses a segment id that is not a plain
// file name before it writes anything, and takes the ids Logpond writes.
func TestAdminImport410_SegmentIDs(t *testing.T) {
	parquet := parquettest.Bytes("payload")
	sum := sha256.Sum256(parquet)
	w := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	for id, ok := range map[string]bool{
		"202604120100":                true,
		"202604120115-late-2":         true,
		"imported_1.b":                true,
		"x/../../outside":             false,
		"../x":                        false,
		"..":                          false,
		"<b>a</b>":                    false,
		"a\x1b[2Jb":                   false,
		"a\nb":                        false,
		strings.Repeat("a", 5000):     false,
		"x/../../segments/sealed/new": false,
	} {
		e := newRH156(t, 0)
		if err := os.MkdirAll(filepath.Join(e.dir, "segments", "sealed"), 0o755); err != nil {
			t.Fatal(err)
		}
		m := segments.Manifest{
			ManifestVersion: segments.ManifestVersion, SchemaVersion: 1, SegmentID: id,
			TimeStart: w, TimeEnd: w.Add(time.Hour), RowCount: 1, SizeBytes: int64(len(parquet)),
			ParquetFilename: "segment.parquet", ParquetSHA256: hex.EncodeToString(sum[:]),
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
		html := rr.Body.String()

		_, err := e.cat.GetSegment(context.Background(), id)
		if (err == nil) != ok {
			t.Errorf("%.40q: registered %v, want %v: %s", id, err == nil, ok, html)
		}
		var files int
		_ = filepath.WalkDir(e.dir, func(p string, d os.DirEntry, _ error) error {
			if !d.IsDir() && !strings.HasPrefix(d.Name(), "catalog.db") {
				files++
			}
			return nil
		})
		if ok {
			if files != 2 {
				t.Errorf("%q: %d files", id, files)
			}
			continue
		}
		if files != 0 {
			t.Errorf("%.40q: %d files written", id, files)
		}
		if !strings.Contains(html, "segment_id") || strings.Contains(html, "\x1b") || strings.Contains(html, "<b>") || len(html) > 1500 {
			t.Errorf("%.40q: %s", id, html)
		}
	}
}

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

	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
)

// #143: the Admin import form refuses a manifest whose schema_version
// is not the one the Parquet's columns tell, and imports one that
// matches.
func TestAdminImport_SchemaMatchesParquet(t *testing.T) {
	ctx := context.Background()
	fixture, _, err := schema2test.MainFixture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := segments.LocalFilesIn(filepath.Join(fixture, "segments", "sealed"), "202605121100").Parquet
	if _, err := schema2test.Rewrite(ctx, path, schema2test.Split); err != nil {
		t.Fatal(err)
	}
	parquet, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(parquet)
	e := newRH156(t, 0)
	w := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	post := func(id string, schema int) string {
		m := segments.Manifest{
			ManifestVersion: segments.ManifestVersionFor(schema), SchemaVersion: schema, SegmentID: id,
			TimeStart: w, TimeEnd: w.Add(time.Hour), RowCount: 1, SizeBytes: int64(len(parquet)),
			ParquetFilename: segments.ParquetFilename(id), ParquetSHA256: hex.EncodeToString(sum[:]),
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
		return rr.Body.String()
	}
	if html := post("202604120100", 1); !strings.Contains(html, "does not match the Parquet") {
		t.Errorf("version 1 manifest on a version 2 Parquet: %s", html)
	}
	if _, err := e.cat.GetSegment(ctx, "202604120100"); err == nil {
		t.Error("the mismatched import was recorded")
	}
	html := post("202604120200", 2)
	if seg, err := e.cat.GetSegment(ctx, "202604120200"); err != nil || seg.Schema() != 2 {
		t.Errorf("matching import: schema %d, %v (%s)", seg.Schema(), err, html)
	}
}

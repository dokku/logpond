package api

import (
	"context"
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

// #143: an import's manifest must name the schema version its
// Parquet's columns tell, by the HTTP route and the watched directory.
func TestImport_SchemaMatchesParquet(t *testing.T) {
	ctx := context.Background()
	fixture, _, err := schema2test.MainFixture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := segments.LocalFilesIn(filepath.Join(fixture, "segments", "sealed"), "202605121100").Parquet
	v1, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := schema2test.Rewrite(ctx, path, schema2test.Split); err != nil {
		t.Fatal(err)
	}
	v2, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	srv, cat, dataDir := newImportServer(t)
	manifest := func(id string, parquet []byte, schema int, hour int) segments.Manifest {
		m := sampleManifest(id, parquet, start.Add(time.Duration(hour)*time.Hour))
		m.SchemaVersion, m.ManifestVersion = schema, segments.ManifestVersionFor(schema)
		return m
	}
	for i, c := range []struct {
		id      string
		parquet []byte
		schema  int
		ok      bool
	}{
		{"202604120100", v1, 1, true},
		{"202604120200", v2, 2, true},
		{"202604120300", v1, 2, false},
		{"202604120400", v2, 1, false},
	} {
		buf, err := manifest(c.id, c.parquet, c.schema, i).Encode()
		if err != nil {
			t.Fatal(err)
		}
		body, ct := buildMultipartBody(t, c.parquet, buf)
		req := httptest.NewRequest(http.MethodPost, "/api/import", body)
		req.Header.Set("Content-Type", ct)
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, req)
		seg, err := cat.GetSegment(ctx, c.id)
		switch {
		case c.ok && (rr.Code != http.StatusCreated || err != nil || seg.Schema() != c.schema):
			t.Errorf("%s: %d %s; row schema %d, %v", c.id, rr.Code, rr.Body.String(), seg.Schema(), err)
		case !c.ok && (rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "does not match the Parquet") || err == nil):
			t.Errorf("%s: %d %s; row %v", c.id, rr.Code, rr.Body.String(), err)
		}
	}

	importDir := filepath.Join(dataDir, "import")
	if err := os.MkdirAll(importDir, 0o755); err != nil {
		t.Fatal(err)
	}
	buf, _ := manifest("watch-mismatch", v2, 1, 9).Encode()
	for name, data := range map[string][]byte{".parquet": v2, ".manifest.json": buf, ".ready": []byte("go")} {
		if err := os.WriteFile(filepath.Join(importDir, "segment-watch-mismatch"+name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	w := NewImportWatcher(ImportWatcherOptions{DataDir: dataDir, Catalog: cat, TTL: time.Hour})
	if err := w.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.GetSegment(ctx, "watch-mismatch"); err == nil {
		t.Error("the watched directory imported a version 2 Parquet under a version 1 manifest")
	}
}

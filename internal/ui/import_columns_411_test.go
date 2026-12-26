package ui

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #411: each route refuses a file with a required column that is missing
// or has the wrong type, naming it, and imports the same file with the
// right types.
func TestImport411_ColumnTypes(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	at := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	const good = "SELECT TIMESTAMPTZ '2026-04-12 01:10:00Z' AS timestamp, 'api' AS service, 'info' AS level, 'm' AS message, 'h' AS host, 'default' AS source, '{}' AS attributes, 'm' AS raw"
	for name, c := range map[string]struct{ sel, says string }{
		"good":         {"*", ""},
		"wrong type":   {"* REPLACE (1.5::DOUBLE AS host)", `column "host" is DOUBLE and must be a string`},
		"wrong time":   {"* REPLACE (1 AS timestamp)", `column "timestamp" is INTEGER and must be a timestamp`},
		"no such name": {"* EXCLUDE (level)", `column "level" is missing`},
		"our own name": {"*, 1 AS FILE_ROW_NUMBER", `column "file_row_number" has a name that Logpond uses itself`},
		"no footer":    {"", "its footer is damaged"},
	} {
		path := filepath.Join(t.TempDir(), "one.parquet")
		if _, err := db.DB().ExecContext(ctx, fmt.Sprintf("COPY (SELECT %s FROM (%s)) TO '%s' (FORMAT parquet)", cmp.Or(c.sel, "*"), good, path)); err != nil {
			t.Fatal(err)
		}
		parquet, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if c.sel == "" {
			parquet = []byte("PAR1 this is no footer!!PAR1")
		}
		m := segments.Manifest{ManifestVersion: 1, SchemaVersion: 1, SegmentID: "one", TimeStart: at, TimeEnd: at.Add(time.Hour), RowCount: 1,
			SizeBytes: int64(len(parquet)), ParquetFilename: segments.ParquetFilename("one"), ParquetSHA256: hash411(parquet)}
		manifest, _ := m.Encode()
		for _, route := range []string{"http", "form", "watch"} {
			t.Run(name+" "+route, func(t *testing.T) {
				e := newRH156(t, time.Hour)
				said := ""
				switch route {
				case "http":
					buf := ingest.NewBuffer(1 << 20)
					srv := api.New(api.Options{Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
						Extractors: map[string]*ingest.Extractor{}, Catalog: e.cat, DataDir: e.dir, RehydrationTTL: time.Hour})
					rr := upload411(srv.Handler(), "/api/import", parquet, manifest)
					said = strings.ReplaceAll(rr.Body.String(), `\"`, `"`)
					if c.says != "" && rr.Code != http.StatusBadRequest {
						t.Errorf("status %d", rr.Code)
					}
				case "form":
					said = strings.ReplaceAll(upload411(e.h, "/ui/admin/import", parquet, manifest).Body.String(), "&#34;", `"`)
				case "watch":
					dir := filepath.Join(e.dir, "import")
					if err := os.MkdirAll(dir, 0o755); err != nil {
						t.Fatal(err)
					}
					for ext, data := range map[string][]byte{".parquet": parquet, ".manifest.json": manifest, ".ready": nil} {
						if err := os.WriteFile(filepath.Join(dir, "one"+ext), data, 0o644); err != nil {
							t.Fatal(err)
						}
					}
					if err := api.NewImportWatcher(api.ImportWatcherOptions{DataDir: e.dir, Catalog: e.cat, TTL: time.Hour}).Sweep(ctx); err != nil {
						t.Fatal(err)
					}
					b, _ := os.ReadFile(filepath.Join(dir, "failed", "one", "error.txt"))
					said = string(b)
				}
				_, err := e.cat.GetSegment(ctx, "one")
				if (err == nil) != (c.says == "") || !strings.Contains(said, c.says) {
					t.Errorf("said %q, the row: %v", said, err)
				}
			})
		}
	}
}

// #411: the Search results name a segment they skipped for its columns.
func TestResultList_RendersWrongColumns(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.render("fragments/result_list.html", resultsView{Wrong: `segment one cannot be searched: column "host" is missing. The events are missing from these results: import it again`})
	if err != nil {
		t.Fatal(err)
	}
	html := string(out)
	if !strings.Contains(html, "segment one cannot be searched: column &#34;host&#34; is missing. The events are missing from these results: import it again.") || strings.Contains(html, "disk is full") {
		t.Error(html)
	}
}

package segments_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/segments"
)

// readersFixtureEnv names the directory TestParquetReadersFixture writes
// its sealed segment into. scripts/check-parquet-readers.sh sets it and
// then opens the result with the duckdb CLI and pyarrow (PRD §19 #5).
const readersFixtureEnv = "LOGPOND_PARQUET_FIXTURE_DIR"

// TestParquetReadersFixture seals one real segment through the segment
// manager and writes its manifest next to the Parquet file, the same way
// the archive backends build one from the catalog row. It only runs when
// LOGPOND_PARQUET_FIXTURE_DIR is set; plain `go test ./...` skips it.
func TestParquetReadersFixture(t *testing.T) {
	out := os.Getenv(readersFixtureEnv)
	if out == "" {
		t.Skipf("%s not set; run scripts/check-parquet-readers.sh", readersFixtureEnv)
	}
	ctx := context.Background()
	dataDir, err := filepath.Abs(filepath.Join(out, "data"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dataDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}

	cat, err := catalog.Open(ctx, filepath.Join(dataDir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	defer func() { _ = cat.Close() }()

	clock := &fakeClock{}
	windowStart := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	clock.Set(windowStart.Add(5 * time.Minute))
	mgr, err := segments.New(segments.Options{
		DataDir:     dataDir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Now:         clock.Now,
		// One promoted field of each type, so the readers also see the
		// trailing promoted columns (PRD §7.2).
		Promoted: promote.NewSet([]promote.Field{
			{Name: "attributes.status", Type: promote.TypeNumber},
			{Name: "attributes.http.method", Type: promote.TypeString},
			{Name: "attributes.ok", Type: promote.TypeBool},
		}),
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	// Every core column is set on most rows; every nullable one is empty
	// (stored as NULL) on at least one row, and attributes carry nested
	// objects, arrays, numbers and booleans.
	levels := []string{"debug", "info", "warn", "error"}
	splitter := ingest.NewExtractor(ingest.SourceSpec{Name: "default", Extract: map[string][]string{"message": {"msg"}}})
	var events []ingest.Event
	for i := 0; i < 250; i++ {
		ts := windowStart.Add(time.Duration(i)*7*time.Second + time.Duration(i)*time.Microsecond)
		ev := ingest.Event{
			Timestamp: ts,
			Service:   "api",
			Level:     levels[i%len(levels)],
			Message:   "request handled",
			Host:      "web-1",
			Source:    "default",
			Attributes: map[string]any{
				"status":      200 + i%5,
				"duration_ms": float64(i) * 1.5,
				"ok":          i%7 != 0,
				"http":        map[string]any{"method": "GET", "path": "/items"},
				"tags":        []any{"a", "b"},
			},
		}
		if i%10 == 0 {
			ev.Service, ev.Message, ev.Host = "", "", ""
			ev.Source = "nginx"
		}
		if i%3 == 1 {
			ev.Message = "request \"handled\"\n\tin caf\u00e9"
		}
		// The line as ingest stores it (#143): the message once, apart
		// from the rest of the line, when the line has one.
		line := `{"ts":"` + ts.Format(time.RFC3339Nano) + `","msg":` + string(ingest.AppendCanonicalString(nil, ev.Message)) + `,"n":` + strconv.Itoa(i) + `}`
		split, err := splitter.Extract([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		if split.IsSplit() != (ev.Message != "") || split.RawLine() != line {
			t.Fatalf("row %d: split %v, line %q", i, split.IsSplit(), split.RawLine())
		}
		ev.Rest, ev.MessageAt = split.Rest, split.MessageAt
		events = append(events, ev)
	}
	if err := mgr.Flush(ctx, events); err != nil {
		t.Fatalf("flush: %v", err)
	}

	id := segments.SegmentID(windowStart, time.Hour)
	clock.Set(windowStart.Add(time.Hour + time.Minute))
	sealed, err := mgr.SealOnce(ctx)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if len(sealed) != 1 || sealed[0] != id {
		t.Fatalf("sealed = %v, want [%s]", sealed, id)
	}

	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatalf("get segment: %v", err)
	}
	if seg.RowCount != int64(len(events)) {
		t.Fatalf("catalog row_count = %d, want %d", seg.RowCount, len(events))
	}
	var sources []string
	if err := json.Unmarshal([]byte(seg.SourceNames.String), &sources); err != nil {
		t.Fatalf("decode source_names: %v", err)
	}
	m, err := segments.BuildManifest(id, seg.TimeStart, seg.TimeEnd, seg.RowCount, seg.SizeBytes,
		seg.SizeCompressed.Int64, sources, seg.LocalPath.String, seg.ParquetSHA256.String, false, 3)
	if err != nil {
		t.Fatalf("build manifest: %v", err)
	}
	// As an archive writes it: the versions follow the file's columns.
	m.SchemaVersion, m.ManifestVersion = seg.Schema(), segments.ManifestVersionFor(seg.Schema())
	if m.SchemaVersion != segments.SchemaVersion2 {
		t.Fatalf("sealed schema version %d, want 2", m.SchemaVersion)
	}
	manifestPath := filepath.Join(filepath.Dir(seg.LocalPath.String), segments.ManifestFilename(id))
	if err := segments.WriteManifestFile(m, manifestPath); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	t.Logf("sealed %s (%d rows): %s", id, seg.RowCount, manifestPath)
}

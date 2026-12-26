package archive

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Most of this package's fixtures are a few bytes standing in for a
// Parquet, which has no footer to read a level from, so the tests read
// level 3 for every file; TestManifestFor_ZstdLevel uses the real reader.
// zstdLevelOf is an unsynchronized package variable, so no test in this
// package may run in parallel while one swaps it.
func init() {
	zstdLevelOf = func(context.Context, string) (int, error) { return 3, nil }
}

// The manifest carries the level read from the file (#162), and a file
// whose footer cannot be read fails the archive.
func TestManifestFor_ZstdLevel(t *testing.T) {
	zstdLevelOf = segments.ParquetZstdLevel
	t.Cleanup(func() { zstdLevelOf = func(context.Context, string) (int, error) { return 3, nil } })
	ctx := context.Background()
	dir := t.TempDir()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ts := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	if err := c.InsertBatch(ctx, []ingest.Event{{Timestamp: ts, Source: "default", Rest: "{}"}}); err != nil {
		t.Fatal(err)
	}
	sealed := filepath.Join(dir, "segment-202605121400.parquet")
	if err := c.ExportParquet(ctx, sealed); err != nil {
		t.Fatal(err)
	}
	r := SegmentRef{ID: "202605121400", TimeStart: ts, TimeEnd: ts, RowCount: 1, ParquetPath: sealed, SourceNames: []string{"default"}}
	m, err := manifestFor(ctx, r, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	if m.CompressionLevel != duckdb.SealZstdLevel {
		t.Errorf("manifest level %d, want %d", m.CompressionLevel, duckdb.SealZstdLevel)
	}
	bad := filepath.Join(dir, "segment-202605121500.parquet")
	if err := os.WriteFile(bad, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	r.ParquetPath = bad
	if _, err := manifestFor(ctx, r, 1, ""); err == nil {
		t.Error("manifest built for a file that is not Parquet")
	}
}

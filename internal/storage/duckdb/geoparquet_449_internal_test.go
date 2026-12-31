package duckdb

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// #449: no instance parses the GeoParquet metadata of a footer, which
// DuckDB 1.5 does by default and outside memory_limit.
func TestGeoParquetIsOff(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mem, err := Open(ctx, "", "64MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mem.Close() }()
	file, err := Open(ctx, filepath.Join(dir, "s.duckdb"), "64MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	if err := file.InsertBatch(ctx, []ingest.Event{{Timestamp: time.Now().UTC(), Source: "x", Message: "m", Rest: "m"}}); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenReader(ctx, file.Path(), ReaderOptions{TempDir: filepath.Join(dir, "t"), MemoryLimit: 64 << 20, Threads: 1, MaxTempBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	for name, db := range map[string]*sql.DB{"in memory": mem.DB(), "a segment's": file.DB(), "a reader": reader.db} {
		var on bool
		if err := db.QueryRow("SELECT current_setting('enable_geoparquet_conversion')").Scan(&on); err != nil || on {
			t.Errorf("%s: on %v, %v", name, on, err)
		}
	}
}

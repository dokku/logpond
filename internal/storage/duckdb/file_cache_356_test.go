package duckdb_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #356: with DuckDB's external file cache on, an instance without
// parquet_metadata_cache that groups parquet_metadata of a file older
// than about 10 seconds, as the footer reader does, keeps its footer
// pinned, so a second read of the file needs more: 24MB for a footer of
// 20MB, and 21MB with the cache off. Every instance opens with the cache
// off; a reopen goes through the same openDB. (This read
// parquet_kv_metadata until DuckDB 1.5, which copies a value there into a
// buffer of the next power of two, #449.)
func TestOpen_ExternalFileCacheOff(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "padded.parquet")
	w, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	q := fmt.Sprintf("COPY (SELECT range AS a, 'x' || range AS raw FROM range(100)) TO '%s' (FORMAT parquet, KV_METADATA {pad356: '%s'})", path, strings.Repeat("x", 20_000_000))
	_, err = w.DB().ExecContext(ctx, q)
	_ = w.Close()
	if err != nil {
		t.Fatal(err)
	}
	// DuckDB caches only files not modified in the last 10 seconds.
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}

	c, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "22MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	conn := c.Conn()
	if _, err := conn.ExecContext(ctx, "SET threads = 1"); err != nil {
		t.Fatal(err)
	}
	grouped := fmt.Sprintf("SELECT count(*) FROM (SELECT path_in_schema, max(stats_max) FROM parquet_metadata('%s') GROUP BY 1)", path)
	for i := 0; i < 2; i++ {
		var n int64
		if err := conn.QueryRowContext(ctx, grouped).Scan(&n); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
	}
	var cached int64
	if err := conn.QueryRowContext(ctx, "SELECT coalesce(sum(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory() WHERE tag = 'EXTERNAL_FILE_CACHE'").Scan(&cached); err != nil {
		t.Fatal(err)
	}
	if cached != 0 {
		t.Errorf("the external file cache holds %d bytes after the reads, want 0", cached)
	}

	file, err := duckdb.OpenWith(ctx, filepath.Join(dir, "seg"), duckdb.OpenOptions{MemoryLimit: "64MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	for name, inst := range map[string]*duckdb.Connection{"in-memory": c, "file-backed": file} {
		var on bool
		if err := inst.DB().QueryRowContext(ctx, "SELECT current_setting('enable_external_file_cache')").Scan(&on); err != nil {
			t.Fatal(err)
		}
		if on {
			t.Errorf("a %s instance has DuckDB's external file cache on", name)
		}
	}
}

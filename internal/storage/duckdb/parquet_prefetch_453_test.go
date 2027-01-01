package duckdb_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A read of a local Parquet file holds a column chunk's compressed bytes
// once. DuckDB 2.0 prefetches local files by default, which holds them a
// second time, more than a sealed read is counted for (#453). A chunk
// here is 30MB, 15MB compressed, and the read needs 51MB without
// prefetching and 66MB with it.
func TestParquetPrefetch453_IsOff(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	// One connection: a new one turns prefetching off again.
	conn, err := c.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	path := filepath.Join(t.TempDir(), "a.parquet")
	exec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("SET threads=1")
	exec(fmt.Sprintf(`COPY (SELECT (SELECT string_agg(md5((i * 1000 + k)::VARCHAR), '') FROM range(125) q(k)) AS raw FROM range(20000) r(i))
		TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 1, ROW_GROUP_SIZE 8192)`, path))
	exec("SET memory_limit='58MB'")
	read := func() error {
		var n int
		return conn.QueryRowContext(ctx, `SELECT count(*) FROM read_parquet('`+path+`') WHERE contains(raw, 'no such text')`).Scan(&n)
	}
	if err := read(); err != nil {
		t.Errorf("a read under 58MB: %v", err)
	}
	// Counterexample: with prefetching the same read does not fit.
	exec("SET GLOBAL disable_parquet_prefetching=false")
	if err := read(); err == nil || !strings.Contains(err.Error(), "Out of Memory") {
		t.Errorf("with prefetching = %v; the test no longer shows what it costs", err)
	}
}

// An instance starts no threads besides the ones Logpond gives it. DuckDB
// 2.0 starts four for each CPU by default, for reads and writes in the
// background. They come on top of the threads that a segment's memory is
// planned for, and of the one thread a checkpoint runs on (#453).
func TestAsyncThreads453_None(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mem, err := duckdb.Open(ctx, "", "64MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mem.Close() }()
	file, err := duckdb.Open(ctx, filepath.Join(dir, "s.duckdb"), "64MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	for name, c := range map[string]*duckdb.Connection{"in memory": mem, "a segment's": file} {
		var n int
		if err := c.DB().QueryRowContext(ctx, "SELECT current_setting('async_threads')").Scan(&n); err != nil || n != 0 {
			t.Errorf("%s: %d async threads, %v; want none", name, n, err)
		}
	}
}

package duckdb_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func TestConnection_InsertAndSelect(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "seg.duckdb")
	c, err := duckdb.Open(ctx, path, "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()

	events := []ingest.Event{
		{
			Timestamp: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
			Service:   "api",
			Level:     "info",
			Message:   "hello",
			Host:      "h1",
			Source:    "default",
			Attributes: map[string]any{
				"user_id":      42,
				"logpond_late": false,
			},
			Rest: `{"msg":"hello"}`,
		},
		{
			Timestamp:  time.Date(2026, 5, 12, 14, 0, 1, 0, time.UTC),
			Level:      "error",
			Source:     "default",
			Attributes: map[string]any{},
			Rest:       `{"msg":"oops"}`,
		},
	}
	if err := c.InsertBatch(ctx, events); err != nil {
		t.Fatalf("insert: %v", err)
	}

	n, err := c.RowCount(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}

	rows, err := c.DB().QueryContext(ctx, "SELECT service, level, attributes FROM events ORDER BY timestamp")
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	defer rows.Close()

	var got []struct {
		Service sql.NullString
		Level   sql.NullString
		Attrs   string
	}
	for rows.Next() {
		var r struct {
			Service sql.NullString
			Level   sql.NullString
			Attrs   string
		}
		if err := rows.Scan(&r.Service, &r.Level, &r.Attrs); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 2 {
		t.Fatalf("rows scanned = %d, want 2", len(got))
	}
	if got[0].Service.String != "api" || got[0].Level.String != "info" {
		t.Errorf("row 0 mismatch: %+v", got[0])
	}
	if got[1].Service.Valid {
		t.Errorf("row 1 should have NULL service, got %q", got[1].Service.String)
	}
}

func TestConnection_ExportParquet(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src.duckdb")
	c, err := duckdb.Open(ctx, srcPath, "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()

	now := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	events := make([]ingest.Event, 0, 5)
	for i := 0; i < 5; i++ {
		events = append(events, ingest.Event{
			Timestamp:  now.Add(time.Duration(i) * time.Second),
			Source:     "default",
			Level:      "info",
			Message:    "row",
			Attributes: map[string]any{"i": i},
			Rest:       `{}`,
		})
	}
	if err := c.InsertBatch(ctx, events); err != nil {
		t.Fatalf("insert: %v", err)
	}

	parquetPath := filepath.Join(dir, "out.parquet")
	if err := c.ExportParquet(ctx, parquetPath); err != nil {
		t.Fatalf("export: %v", err)
	}

	// Read the Parquet file back via a fresh in-memory DuckDB.
	verify, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("verify open: %v", err)
	}
	defer verify.Close()
	var rows int64
	if err := verify.DB().QueryRowContext(ctx,
		"SELECT count(*) FROM read_parquet('"+parquetPath+"')").Scan(&rows); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if rows != 5 {
		t.Errorf("read_parquet rows = %d, want 5", rows)
	}
}

// TestConnection_ExportParquetTypes checks the Parquet types sealing
// writes (PRD §7.2, §8.5, #86): timestamp as TIMESTAMP_MICROS with
// isAdjustedToUTC=true, attributes with the JSON logical type. The
// values must survive unchanged: the same instant (no time zone shift)
// and the same attributes text.
func TestConnection_ExportParquetTypes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	c, err := duckdb.Open(ctx, filepath.Join(dir, "src.duckdb"), "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()

	ts := time.Date(2026, 5, 12, 14, 0, 0, 123456000, time.UTC)
	if err := c.InsertBatch(ctx, []ingest.Event{{
		Timestamp:  ts,
		Source:     "default",
		Attributes: map[string]any{"big": 1e21, "nested": map[string]any{"z": 1, "a": "é <&>"}},
		Rest:       `{}`,
	}}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var wantAttrs string
	if err := c.Conn().QueryRowContext(ctx, "SELECT attributes FROM events").Scan(&wantAttrs); err != nil {
		t.Fatalf("read attributes: %v", err)
	}
	parquetPath := filepath.Join(dir, "out.parquet")
	if err := c.ExportParquet(ctx, parquetPath); err != nil {
		t.Fatalf("export: %v", err)
	}

	verify, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("verify open: %v", err)
	}
	defer verify.Close()
	src := "'" + parquetPath + "'"
	logical := map[string]string{}
	rows, err := verify.DB().QueryContext(ctx, "SELECT name, logical_type FROM parquet_schema("+src+") WHERE logical_type IS NOT NULL")
	if err != nil {
		t.Fatalf("parquet_schema: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, lt string
		if err := rows.Scan(&name, &lt); err != nil {
			t.Fatal(err)
		}
		logical[name] = lt
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if lt := logical["timestamp"]; !strings.Contains(lt, "isAdjustedToUTC=1") || !strings.Contains(lt, "MICROS=MicroSeconds()") {
		t.Errorf("timestamp logical type = %q, want UTC-adjusted micros", lt)
	}
	if lt := logical["attributes"]; !strings.HasPrefix(lt, "JsonType") {
		t.Errorf("attributes logical type = %q, want JsonType", lt)
	}

	// The zstd level is recorded in the footer (#162), and the columns
	// are written with it.
	var level string
	if err := verify.DB().QueryRowContext(ctx, "SELECT decode(value) FROM parquet_kv_metadata("+src+") WHERE decode(key) = ?", duckdb.ZstdLevelKey).Scan(&level); err != nil {
		t.Fatalf("reading the level key: %v", err)
	}
	if level != fmt.Sprint(duckdb.SealZstdLevel) {
		t.Errorf("footer level = %q, want %d", level, duckdb.SealZstdLevel)
	}
	var codecs string
	if err := verify.DB().QueryRowContext(ctx, "SELECT string_agg(DISTINCT compression, ',') FROM parquet_metadata("+src+")").Scan(&codecs); err != nil {
		t.Fatal(err)
	}
	if codecs != "ZSTD" {
		t.Errorf("column codecs = %q, want ZSTD", codecs)
	}

	var gotTS time.Time
	var gotAttrs string
	if err := verify.DB().QueryRowContext(ctx,
		"SELECT timestamp, CAST(attributes AS VARCHAR) FROM read_parquet("+src+")").Scan(&gotTS, &gotAttrs); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !gotTS.Equal(ts) {
		t.Errorf("timestamp = %s, want %s", gotTS.UTC(), ts)
	}
	if gotAttrs != wantAttrs {
		t.Errorf("attributes = %s, want %s", gotAttrs, wantAttrs)
	}
}

// TestOpen_PinsUTCTimeZone guards the session time zone every connection
// uses. DuckDB defaults it to the host's zone, which would shift
// timestamps when sealing casts to TIMESTAMPTZ, and when queries compare
// sealed timestamps against bound times, on a host outside UTC.
func TestOpen_PinsUTCTimeZone(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()
	// The setting is per connection, so check more than one from the pool.
	for i := 0; i < 3; i++ {
		conn, err := c.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		var tz string
		if err := conn.QueryRowContext(ctx, "SELECT current_setting('TimeZone')").Scan(&tz); err != nil {
			t.Fatal(err)
		}
		if tz != "UTC" {
			t.Errorf("conn %d TimeZone = %q, want UTC", i, tz)
		}
	}
}

// TestConnection_ReleaseMemory checks that ReleaseMemory empties the
// buffer manager's cache, applies the new limit and keeps every row
// (#116).
func TestConnection_ReleaseMemory(t *testing.T) {
	ctx := context.Background()
	// No background checkpoint before the release, so the blocks it
	// evicts are still cached.
	c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()
	const n = 100_000
	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	pad := strings.Repeat("x", 300)
	batch := make([]ingest.Event, 0, 5000)
	for i := 0; i < n; i++ {
		batch = append(batch, ingest.Event{Timestamp: start.Add(time.Duration(i) * time.Millisecond), Source: "default", Message: pad, Rest: pad})
		if len(batch) == cap(batch) {
			if err := c.InsertBatch(ctx, batch); err != nil {
				t.Fatalf("insert: %v", err)
			}
			batch = batch[:0]
		}
	}
	used := func() int64 {
		var b sql.NullInt64
		if err := c.Conn().QueryRowContext(ctx, "SELECT sum(memory_usage_bytes) FROM duckdb_memory()").Scan(&b); err != nil {
			t.Fatal(err)
		}
		return b.Int64
	}
	if before := used(); before < 20<<20 {
		t.Fatalf("only %d bytes in use before releasing; the test needs more", before)
	}
	if err := c.ReleaseMemory(ctx, "64MB"); err != nil {
		t.Fatalf("release: %v", err)
	}
	if after := used(); after > 2<<20 {
		t.Errorf("%d bytes still in use after releasing", after)
	}
	var limit string
	if err := c.Conn().QueryRowContext(ctx, "SELECT current_setting('memory_limit')").Scan(&limit); err != nil {
		t.Fatal(err)
	}
	if limit != "61.0 MiB" {
		t.Errorf("memory_limit = %q, want 64MB (61.0 MiB)", limit)
	}
	if got, err := c.RowCount(ctx); err != nil || got != n {
		t.Errorf("rows = %d (%v), want %d", got, err, n)
	}
}

// TestOpen_SmallRowGroups checks that a segment file is written in row
// groups of ActiveRowGroupSize rows, that every pooled connection uses
// the file and its spill directory, and that the rows survive closing
// and reopening the file (#116).
func TestOpen_SmallRowGroups(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := duckdb.Open(ctx, path, "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	const n = 3*duckdb.ActiveRowGroupSize + 100
	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	batch := make([]ingest.Event, 0, 1000)
	for i := 0; i < n; i++ {
		batch = append(batch, ingest.Event{Timestamp: start.Add(time.Duration(i) * time.Millisecond), Source: "default", Message: "m", Rest: "{}"})
		if len(batch) == cap(batch) || i == n-1 {
			if err := c.InsertBatch(ctx, batch); err != nil {
				t.Fatalf("insert: %v", err)
			}
			batch = batch[:0]
		}
	}
	// Hold three connections at once so the pool opens new ones (the
	// writer and the checkpointer hold the other two).
	conns := make([]*sql.Conn, 3)
	for i := range conns {
		conn, err := c.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = conn
	}
	for i, conn := range conns {
		var tmp string
		var rows int64
		err := conn.QueryRowContext(ctx, "SELECT current_setting('temp_directory'), (SELECT count(*) FROM events)").Scan(&tmp, &rows)
		_ = conn.Close()
		if err != nil {
			t.Fatalf("conn %d: %v", i, err)
		}
		if tmp != path+".tmp" {
			t.Errorf("conn %d temp_directory = %q, want %q", i, tmp, path+".tmp")
		}
		if rows != n {
			t.Errorf("conn %d sees %d rows, want %d", i, rows, n)
		}
	}
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	var groups, largest int64
	err = c.DB().QueryRowContext(ctx, `SELECT count(*), max(c) FROM (
		SELECT row_group_id, max(start + count) - min(start) AS c
		FROM pragma_storage_info('a.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id
		UNION ALL
		SELECT row_group_id, max(start + count) - min(start) AS c
		FROM pragma_storage_info('b.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id)`).Scan(&groups, &largest)
	if err != nil {
		t.Fatalf("storage info: %v", err)
	}
	if groups < 4 || largest > duckdb.ActiveRowGroupSize {
		t.Errorf("%d row groups, largest %d rows; want at least 4 of at most %d", groups, largest, duckdb.ActiveRowGroupSize)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	c, err = duckdb.Open(ctx, path, "128MB")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer c.Close()
	got, err := c.RowCount(ctx)
	if err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if got != n {
		t.Errorf("rows after reopen = %d, want %d", got, n)
	}
}

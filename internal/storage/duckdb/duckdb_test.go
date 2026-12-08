package duckdb_test

import (
	"context"
	"database/sql"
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
			Raw: `{"msg":"hello"}`,
		},
		{
			Timestamp:  time.Date(2026, 5, 12, 14, 0, 1, 0, time.UTC),
			Level:      "error",
			Source:     "default",
			Attributes: map[string]any{},
			Raw:        `{"msg":"oops"}`,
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
			Raw:        `{}`,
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
		Raw:        `{}`,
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

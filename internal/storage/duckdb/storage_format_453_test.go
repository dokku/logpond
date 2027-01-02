package duckdb_test

import (
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The storage version of the files Logpond makes, and of those that an
// earlier Logpond with DuckDB 1.5.6 made. 1.5.6 opens none above 68, the
// 1.4.1 of v0.1.4 none above 67, and 2.0 would write 69.
const (
	formatNew = 66
	format156 = 64
)

// storageVersion is the version in the main header of the database file
// at path: a checksum, "DUCK", and the version.
func storageVersion(t *testing.T, path string) uint64 {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) < 20 || string(b[8:12]) != "DUCK" {
		t.Fatalf("%s is no DuckDB database", path)
	}
	return binary.LittleEndian.Uint64(b[12:20])
}

// Files that Logpond makes have a format that the DuckDB of the release
// before #453 opens (#453).
func TestStorageFormat453_NewFiles(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, p := range duckdb.FilePaths(path) {
		if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) || strings.HasSuffix(p, ".wal") {
			continue
		}
		checked++
		if v := storageVersion(t, p); v != formatNew {
			t.Errorf("%s has storage version %d, want %d", filepath.Base(p), v, formatNew)
		}
	}
	if checked == 0 {
		t.Fatal("no database file")
	}
}

// The open hour of a server that ran DuckDB 1.5.6 and was killed: 100
// events in its database and 200 in its WAL. It opens with every event,
// takes more, and keeps its format through a checkpoint (#453).
func TestStorageFormat453_OpenHourOf156(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "open-hour-1.5.6.duckdb")
	wals := 0
	for _, p := range duckdb.FilePaths(path) {
		in, err := os.Open(filepath.Join("testdata", filepath.Base(p)+".gz"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		z, err := gzip.NewReader(in)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(z)
		_ = in.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(p, ".wal") {
			wals++
		}
	}
	if wals == 0 {
		t.Fatal("the fixture has no WAL")
	}
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	check := func(when string, want, wantSum int64) {
		t.Helper()
		rows, err := c.Query(ctx, `SELECT count(*), sum(json_extract(attributes, '$.n')::BIGINT)::BIGINT FROM events WHERE rest = message`)
		if err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		defer rows.Close()
		var n, sum int64
		if !rows.Next() || rows.Scan(&n, &sum) != nil || n != want || sum != wantSum {
			t.Errorf("%s: %d events with sum %d, %v; want %d with %d", when, n, sum, rows.Err(), want, wantSum)
		}
	}
	check("opened", 300, 299*300/2)
	at := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	if err := c.InsertBatch(ctx, []ingest.Event{{Timestamp: at, Source: "s", Message: "event 300", Rest: "event 300", Attributes: map[string]any{"n": 300}}}); err != nil {
		t.Fatal(err)
	}
	check("stored one more", 301, 300*301/2)
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	check("checkpointed", 301, 300*301/2)
	// The two methods whose memory 2.0 counts, and the one that makes
	// reads of large values slow, are off (instanceDSN).
	var off string
	if err := c.DB().QueryRowContext(ctx, "SELECT lower(current_setting('disabled_compression_methods'))").Scan(&off); err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"fsst", "dictionary", "zstd"} {
		if !strings.Contains(off, method) {
			t.Errorf("compression methods turned off: %q, without %s", off, method)
		}
	}
	for _, p := range duckdb.FilePaths(path) {
		if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) || strings.HasSuffix(p, ".wal") {
			continue
		}
		if v := storageVersion(t, p); v != format156 {
			t.Errorf("%s has storage version %d after a checkpoint, want %d", filepath.Base(p), v, format156)
		}
	}
}

// Large values are not stored with ZSTD, which DuckDB 2.0 picks for them
// in a new file: reading one then unpacks up to 2,047 others (#453).
func TestStorageFormat453_LargeValuesWithoutZstd(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.OpenWith(ctx, filepath.Join(t.TempDir(), "s.duckdb"), duckdb.OpenOptions{CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	at := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	batch := make([]ingest.Event, 200)
	for i := range batch {
		var line strings.Builder
		for n := 0; line.Len() < 32<<10; n++ {
			fmt.Fprintf(&line, "request %d of worker %d took %dms ", i*7919+n, n%13, (i+n)*31%997)
		}
		batch[i] = ingest.Event{Timestamp: at, Source: "s", Message: line.String(), Rest: line.String()}
	}
	if err := c.InsertBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := c.Query(ctx, `SELECT database_name FROM duckdb_tables() WHERE table_name = 'events'`)
	if err != nil {
		t.Fatal(err)
	}
	var dbs []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		dbs = append(dbs, name)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Fatal(err)
	}
	var stored int64
	for _, db := range dbs {
		var n, zstd int64
		q := fmt.Sprintf(`SELECT coalesce(sum("count"), 0)::BIGINT, count(*) FILTER (compression ILIKE '%%zstd%%') FROM pragma_storage_info('"%s".main.events') WHERE column_name IN ('message', 'rest') AND segment_type = 'VARCHAR'`, db)
		if err := c.DB().QueryRowContext(ctx, q).Scan(&n, &zstd); err != nil {
			t.Fatal(err)
		}
		stored += n
		if zstd != 0 {
			t.Errorf("%s: %d segments of large values are stored with ZSTD", db, zstd)
		}
	}
	if want := int64(2 * len(batch)); stored != want {
		t.Errorf("%d values stored in segments, want %d", stored, want)
	}
}

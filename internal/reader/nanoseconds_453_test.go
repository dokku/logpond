package reader_test

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A file whose times are in nanoseconds with a zone, as pyarrow can write
// them, is read as one in microseconds, the rest cut off. DuckDB 2.0 has
// a type of its own for it, and rounds where a value is cast (#453).
func TestRead453_NanosecondsWithAZone(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	nanos := filepath.Join(t.TempDir(), "nanos.parquet")
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	stmt := fmt.Sprintf(`COPY (SELECT * REPLACE (make_timestamp_ns(epoch_ns("timestamp") + 999)::TIMESTAMPTZ_NS AS "timestamp") FROM read_parquet('%s')) TO '%s' (FORMAT PARQUET)`, f.paths[12], nanos)
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	want := readAll(t, reader.Options{Paths: []string{f.paths[12]}}, 1000)
	if len(want) == 0 {
		t.Fatal("no events")
	}
	if got := readAll(t, reader.Options{Paths: []string{nanos}}, 1000); !reflect.DeepEqual(keys(got), keys(want)) {
		t.Errorf("got %v\nwant %v", keys(got), keys(want))
	}
}

// Before 1970 too, where the footer's bounds are floored: a file whose
// only event is half a microsecond before it was read as empty.
func TestRead453_NanosecondsBefore1970(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for ns, us := range map[int64]int64{-500: -1, -1000: -1, -1001: -2} {
		p := filepath.Join(t.TempDir(), "before.parquet")
		if _, err := conn.DB().ExecContext(ctx, fmt.Sprintf(`COPY (SELECT make_timestamp_ns(%d)::TIMESTAMPTZ_NS AS "timestamp", 'api' AS service, 'info' AS level, 'h' AS host,
			'default' AS source, 'm' AS message, '{}' AS attributes, 'r' AS raw) TO '%s' (FORMAT PARQUET)`, ns, p)); err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, reader.Options{Paths: []string{p}}, 0); len(got) != 1 || got[0].Timestamp.UnixMicro() != us {
			t.Errorf("%dns: got %v, want one event at %dus", ns, keys(got), us)
		}
	}
}

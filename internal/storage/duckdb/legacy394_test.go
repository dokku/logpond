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

// legacyFile writes a database file with the events table of before
// #143 and n whole-line rows named prefix-i.
func legacyFile(t *testing.T, path, prefix string, n int) {
	t.Helper()
	ctx := context.Background()
	raw, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	conn, err := raw.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, s := range []string{
		"ATTACH '" + path + "' AS x",
		strings.Replace(duckdb.LegacySchemaSQL, "EXISTS events", "EXISTS x.events", 1),
		fmt.Sprintf(`INSERT INTO x.events SELECT TIMESTAMP '2026-05-12 14:00:00' + to_milliseconds(i), NULL, 'info', 'm', NULL, 'default', '{}', '%s-' || i FROM range(%d) t(i)`, prefix, n),
		"DETACH x",
	} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

func legacyRests(t *testing.T, q func(string) (int64, int64, error), from string) (rows, whole int64) {
	t.Helper()
	rows, whole, err := q("SELECT count(*), count(*) FILTER (WHERE rest LIKE '%-%' AND message_at IS NULL AND line_bytes IS NULL AND body_offset IS NULL AND body_length IS NULL AND body_cuts IS NULL) FROM " + from)
	if err != nil {
		t.Fatalf("%s: %v", from, err)
	}
	return rows, whole
}

// A file from before #143 keeps its table. It reads as version 2 rows
// through every view, on the writer and on a sealing reader, takes
// whole-line rows, and is counted and sealed late as it is.
func TestLegacyFile_ReadWriteThroughProjection(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	legacyFile(t, path, "a", 10)
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.LegacyFiles(); got != [2]bool{true, false} {
		t.Fatalf("LegacyFiles = %v", got)
	}
	split := ingest.Event{Timestamp: time.Date(2026, 5, 12, 14, 1, 0, 0, time.UTC), Source: "default", Message: "hello", Rest: `{"k-1":1,"message":}`, MessageAt: 19}
	line := split.RawLine()
	for _, cat := range []string{duckdb.CatalogA, duckdb.CatalogB} {
		duckdb.SetWriteFileForTest(c, cat)
		evs := []ingest.Event{split}
		if err := c.InsertBatch(ctx, evs); err != nil {
			t.Fatalf("insert into %s: %v", cat, err)
		}
		// The batch says how each event was stored.
		if wantSplit := cat == duckdb.CatalogB; evs[0].IsSplit() != wantSplit || evs[0].RawLine() != line {
			t.Fatalf("after the insert into %s: split %v, line %q", cat, evs[0].IsSplit(), evs[0].RawLine())
		}
	}
	writer := func(q string) (a, b int64, err error) {
		err = c.DB().QueryRowContext(ctx, q).Scan(&a, &b)
		return
	}
	for from, want := range map[string][2]int64{
		"events":                 {12, 11},
		duckdb.KeyedEventsView:   {12, 11},
		duckdb.FileEventsView(0): {11, 11},
		duckdb.FileEventsView(1): {1, 0},
	} {
		if rows, whole := legacyRests(t, writer, from); rows != want[0] || whole != want[1] {
			t.Errorf("writer, %s: %d rows, %d whole-line; want %v", from, rows, whole, want)
		}
	}
	var stored string
	if err := c.DB().QueryRowContext(ctx, "SELECT raw FROM a.main.events WHERE message = 'hello'").Scan(&stored); err != nil || stored != line {
		t.Fatalf("the old file's raw: %q, %v", stored, err)
	}
	var at, lineBytes int64
	if err := c.DB().QueryRowContext(ctx, "SELECT rest, message_at, line_bytes FROM b.main.events").Scan(&stored, &at, &lineBytes); err != nil ||
		stored != split.Rest || at != 19 || lineBytes != int64(len(line)) {
		t.Fatalf("the new file's row: %q at %d, %d bytes, %v", stored, at, lineBytes, err)
	}

	// A reader while the segment seals.
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := duckdb.OpenReader(ctx, c.Path(), duckdb.ReaderOptions{TempDir: t.TempDir(), MemoryLimit: 64 << 20, Threads: 1, MaxTempBytes: -1, Legacy: c.LegacyFiles()})
	if err != nil {
		t.Fatal(err)
	}
	reader := func(q string) (a, b int64, err error) {
		rows, err := r.Query(ctx, q)
		if err != nil {
			return 0, 0, err
		}
		defer rows.Close()
		for rows.Next() {
			err = rows.Scan(&a, &b)
		}
		return a, b, err
	}
	for _, from := range []string{"events", duckdb.KeyedEventsView, duckdb.FileEventsView(0)} {
		want := int64(12)
		if from == duckdb.FileEventsView(0) {
			want = 11
		}
		if rows, whole := legacyRests(t, reader, from); rows != want || whole != 11 {
			t.Errorf("reader, %s: %d rows, %d whole-line", from, rows, whole)
		}
	}
	_ = r.Close()

	// The seal writes version 2 columns from both files.
	out := filepath.Join(t.TempDir(), "seg.parquet")
	if _, err := c.ExportParquetWith(ctx, out, duckdb.SealExportOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	mem, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	parquet := func(q string) (a, b int64, err error) {
		err = mem.DB().QueryRowContext(ctx, q).Scan(&a, &b)
		return
	}
	if rows, whole := legacyRests(t, parquet, "read_parquet('"+out+"')"); rows != 12 || whole != 11 {
		t.Errorf("sealed parquet: %d rows, %d whole-line", rows, whole)
	}

	// The files are counted, and an old second file seals late.
	counts, err := duckdb.CountFiles(ctx, []string{path, path + ".b"}, duckdb.PrivateOptions{})
	if err != nil || counts[0] != 11 || counts[1] != 1 {
		t.Fatalf("CountFiles = %v, %v", counts, err)
	}
	for name, n := range map[string]int64{path: 11, path + ".b": 1} {
		late := filepath.Join(t.TempDir(), "late.parquet")
		res, err := duckdb.ExportLateParquet(ctx, name, late, "202605121400", duckdb.PrivateOptions{}, duckdb.SealExportOptions{})
		if err != nil || res.Rows != n {
			t.Fatalf("late export of %s: %d rows, %v", filepath.Base(name), res.Rows, err)
		}
		var rows, marked int64
		if err := mem.DB().QueryRowContext(ctx, "SELECT count(*), count(*) FILTER (WHERE rest IS NOT NULL AND json_extract_string(attributes, '$.logpond_intended_segment') = '202605121400') FROM read_parquet('"+late+"')").Scan(&rows, &marked); err != nil || rows != n || marked != n {
			t.Fatalf("late parquet of %s: %d rows, %d marked, %v", filepath.Base(name), rows, marked, err)
		}
		// The old file's row is a whole line; the new file's keeps its
		// split.
		var rest string
		var at sql.NullInt64
		if err := mem.DB().QueryRowContext(ctx, "SELECT rest, message_at FROM read_parquet('"+late+"') WHERE message = 'hello'").Scan(&rest, &at); err != nil {
			t.Fatal(err)
		}
		if old := name == path; (old && (rest != line || at.Valid)) || (!old && (rest != split.Rest || at.Int64 != 19)) {
			t.Fatalf("late parquet of %s: rest %q at %v", filepath.Base(name), rest, at)
		}
	}
}

// Connection.Reopen, which closes the instance and attaches the files
// again, keeps reading and writing an old file through its projection,
// and so does opening the files anew.
func TestLegacyFile_SurvivesReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	legacyFile(t, path, "a", 10)
	legacyFile(t, path+".b", "b", 5)
	ex := ingest.NewExtractor(ingest.SourceSpec{Name: "default", Extract: map[string][]string{"message": {"msg"}}})
	want := int64(15)
	check := func(c *duckdb.Connection, when string) {
		t.Helper()
		if got := c.LegacyFiles(); got != [2]bool{true, true} {
			t.Fatalf("%s: LegacyFiles = %v", when, got)
		}
		line := fmt.Sprintf(`{"n":%d,"msg":"after %s"}`, want, when)
		ev, err := ex.Extract([]byte(line))
		if err != nil || !ev.IsSplit() {
			t.Fatalf("%s: extract: split %v, %v", when, ev.IsSplit(), err)
		}
		ev.Timestamp = time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
		batch := []ingest.Event{ev}
		if err := c.InsertBatch(ctx, batch); err != nil {
			t.Fatalf("%s: insert: %v", when, err)
		}
		want++
		// Stored whole in the old file, and the batch says so.
		if batch[0].IsSplit() || batch[0].RawLine() != line {
			t.Fatalf("%s: the stored event is split %v, line %q", when, batch[0].IsSplit(), batch[0].RawLine())
		}
		var n, whole int64
		if err := c.DB().QueryRowContext(ctx, "SELECT count(*), count(*) FILTER (WHERE message_at IS NULL AND body_cuts IS NULL) FROM events").Scan(&n, &whole); err != nil || n != want || whole != want {
			t.Fatalf("%s: %d rows, %d whole-line, %v; want %d", when, n, whole, err, want)
		}
		var rest string
		if err := c.DB().QueryRowContext(ctx, "SELECT rest FROM events WHERE message = ?", "after "+when).Scan(&rest); err != nil || rest != line {
			t.Fatalf("%s: stored line %q, %v", when, rest, err)
		}
		// The function a filter on raw is answered by is on each new
		// instance too (a seal reopens the writer, #449).
		var registered int
		if err := c.DB().QueryRowContext(ctx, "SELECT count(*) FROM duckdb_functions() WHERE function_name = ?", duckdb.MaskFunction).Scan(&registered); err != nil || registered != 1 {
			t.Fatalf("%s: the mask function is registered %d times, %v", when, registered, err)
		}
	}
	for _, round := range []string{"first open", "second open"} {
		c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB"})
		if err != nil {
			t.Fatal(err)
		}
		check(c, round)
		if err := c.Reopen(ctx); err != nil {
			t.Fatalf("%s: reopen: %v", round, err)
		}
		check(c, round+" reopened")
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

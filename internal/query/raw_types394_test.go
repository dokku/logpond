package query_test

import (
	"bytes"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// integers394 are the types an import takes message_at in.
var integers394 = []string{"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"}

// copy394 writes the columns of the file at src to a new file of
// another writer's, and returns its path.
func copy394(t *testing.T, src, columns string) string {
	t.Helper()
	path, opt := t.TempDir()+"/copy.parquet", ""
	if strings.Contains(columns, "file_row_number") {
		columns, opt = strings.Replace(columns, "*", "* EXCLUDE (file_row_number)", 1), ", file_row_number = true"
	}
	split394Exec(t, fmt.Sprintf(`COPY (SELECT %s FROM read_parquet('%s'%s)) TO '%s' (FORMAT PARQUET)`, columns, src, opt, path))
	return path
}

// moved394 is hour 10's timestamp in hour to.
func moved394(to int) string {
	return fmt.Sprintf(`"timestamp" + INTERVAL (%d) HOUR AS "timestamp"`, to-10)
}

// insert394 adds the file at path as an import of hour to, and with
// check has the import look at it first.
func insert394(t *testing.T, e *sealedEnv, to, rows int, path string, check bool) string {
	t.Helper()
	if check {
		if err := query.CheckImport(e.ctx, segments.Manifest{SchemaVersion: 2, ManifestVersion: 2}, path); err != nil {
			t.Fatal(err)
		}
	}
	sum, _, err := segments.ParquetSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("20260512%02d00", to)
	if err := e.cat.InsertImportedSegment(e.ctx, catalog.ImportedSegment{ID: id, TimeStart: hm(to, 0), TimeEnd: hm(to+1, 0), RowCount: int64(rows), LocalPath: path, ParquetSHA256: sum, SchemaVersion: 2}); err != nil {
		t.Fatal(err)
	}
	return id
}

// Every integer type of message_at, over an hour with split rows whose
// footer says so and one whose footer says that no row is split: each
// kind of request gives the rows the hour gives as Logpond sealed it.
func TestRawForeign394_OffsetTypes(t *testing.T) {
	filters := map[string]query.Node{
		"contains":    query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"},
		"eq":          query.Leaf{Field: "raw", Op: query.OpEq, Value: maskLine394(1), CaseSensitive: true},
		"starts with": query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: maskLine394(1)[:30], CaseSensitive: true},
	}
	e := maskEnv394(t)
	check := func(what string, h int, id string, lie bool, want map[string]map[string]string) {
		t.Helper()
		if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed != lie {
			t.Errorf("%s: read as whole lines %v: %v", what, claimed, err)
		}
		for _, try := range []string{"first", "second"} {
			for name, filter := range filters {
				got := answers394(t, e, h, filter)
				for kind, w := range want[name] {
					if got[kind] != w {
						t.Errorf("%s, %s, %s, %s search: %s, and %s on the hour Logpond sealed", what, name, kind, try, got[kind], w)
					}
				}
			}
		}
		if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed {
			t.Errorf("%s: still read as whole lines: %v", what, err)
		}
	}
	want := map[string]map[string]string{}
	for name, filter := range filters {
		want[name] = answers394(t, e, 10, filter)
	}
	for i, typ := range integers394 {
		if i == len(integers394)/2 {
			e = maskEnv394(t)
		}
		for j, lie := range []bool{false, true} {
			h := 2*(i%(len(integers394)/2)) + j
			src, err := e.cat.GetSegment(e.ctx, "202605121000")
			if err != nil {
				t.Fatal(err)
			}
			path := copy394(t, src.LocalPath.String, "* REPLACE ("+moved394(h)+", message_at::"+typ+" AS message_at)")
			if lie {
				allNull394(t, path, "message_at")
			}
			id := insert394(t, e, h, 600, path, true)
			check(fmt.Sprintf("%s, false statistics %v", typ, lie), h, id, lie, want)
		}
	}
	// An import refuses a column of the wrong type; a segment that is
	// there is read with the column cast.
	src, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	path := copy394(t, src.LocalPath.String, "* EXCLUDE (service) REPLACE ("+moved394(8)+", 1.5::DOUBLE AS host)")
	allNull394(t, path, "message_at")
	check("host cast, service missing, false statistics", 8, insert394(t, e, 8, 600, path, false), true, want)
}

// arrowWhole394 writes an hour of whole lines with another writer: with
// message_at as a column without a type, as pyarrow writes one that is
// always null, or as a BIGINT without statistics.
func arrowWhole394(t *testing.T, to, rows int, line func(int) string, untyped bool) string {
	t.Helper()
	at := arrow.DataType(arrow.PrimitiveTypes.Int64)
	if untyped {
		at = arrow.Null
	}
	fields := []arrow.Field{{Name: "timestamp", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true}}
	for _, c := range []string{"service", "level", "host", "source", "attributes", "message", "rest"} {
		fields = append(fields, arrow.Field{Name: c, Type: arrow.BinaryTypes.String, Nullable: true})
	}
	fields = append(fields, arrow.Field{Name: "message_at", Type: at, Nullable: true},
		arrow.Field{Name: "line_bytes", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for i := range rows {
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(hm(to, 0).UnixMicro() + int64(i)*1_000_000))
		l := line(i)
		for c, v := range []string{"api", "info", "h", "default", "{}", l[len(`{"message":"`) : len(l)-2], l} {
			b.Field(1 + c).(*array.StringBuilder).Append(v)
		}
		b.Field(8).AppendNull()
		b.Field(9).AppendNull()
	}
	rec := b.NewRecord()
	defer rec.Release()
	path := t.TempDir() + "/arrow.parquet"
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(schema, out, parquet.NewWriterProperties(parquet.WithStats(untyped), parquet.WithCompression(compress.Codecs.Zstd)), pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// An imported hour of 5KB whole lines is answered at the default limits
// by its rest alone, whatever integer type message_at has, without a
// type, with the columns' names in another case, and with other columns
// cast or added: only an INTEGER was, and the others were charged the
// messages and a line's buffer (142.8MB against a pool of 109MB, #394
// review). A file without statistics shows nothing, and is charged them.
func TestRawForeign394_WholeLinesOfEveryOffsetType(t *testing.T) {
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	const rows = 2048
	pad := strings.Repeat("x", 5<<10)
	line := func(i int) string { return fmt.Sprintf(`{"message":"%d\u003c%s"}`, i, pad) }
	e.hour(10, rows, 0, func(i int) ingest.Event {
		ev, err := ex.Extract([]byte(line(i)))
		if err != nil || ev.IsSplit() {
			t.Fatalf("split %v: %v", ev.IsSplit(), err)
		}
		return ev
	})
	src, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	type hour struct {
		name  string
		path  string
		check bool
		whole bool
	}
	var hours []hour
	for i, typ := range integers394 {
		hours = append(hours, hour{typ, copy394(t, src.LocalPath.String, "* REPLACE ("+moved394(i)+", message_at::"+typ+" AS message_at)"), true, true})
	}
	add := func(name, path string, check, whole bool) { hours = append(hours, hour{name, path, check, whole}) }
	add("no type", arrowWhole394(t, len(hours), rows, line, true), true, true)
	add("names in capitals", copy394(t, src.LocalPath.String, `* EXCLUDE (message_at, line_bytes, message, rest) REPLACE (`+moved394(len(hours))+`), message AS "MESSAGE", rest AS "Rest", message_at::BIGINT AS "Message_At", line_bytes AS "LINE_BYTES"`), true, true)
	// An import refuses the next two; a segment that is there is read.
	at := func() int { return len(hours) + 1 } // not hour 10
	add("host cast, service missing", copy394(t, src.LocalPath.String, `* EXCLUDE (service) REPLACE (`+moved394(at())+`, 1.5::DOUBLE AS host)`), false, true)
	add("rest cast", copy394(t, src.LocalPath.String, `* REPLACE (`+moved394(at())+`, encode(rest) AS rest)`), false, true)
	add("below 0", copy394(t, src.LocalPath.String, `* REPLACE (`+moved394(at())+`, -1::INTEGER AS message_at)`), true, true)
	add("NULL and below 0, BIGINT", copy394(t, src.LocalPath.String, `* REPLACE (`+moved394(at())+`, CASE WHEN file_row_number % 2 = 0 THEN -5000000000 END::BIGINT AS message_at)`), true, true)
	add("no statistics", arrowWhole394(t, at(), rows, line, false), true, false)
	ids := map[string]int{}
	for i, h := range hours {
		if i >= 10 {
			i++
		}
		insert394(t, e, i, rows, h.path, h.check)
		ids[h.name] = i
	}
	e.pool(limits.DeriveSealedReads(1024), 1)
	filters := map[string]query.Node{
		"contains":    query.Leaf{Field: "raw", Op: query.OpContains, Value: "xxx", CaseSensitive: true},
		"gte":         query.Leaf{Field: "raw", Op: query.OpGte, Value: "a"},
		"starts with": query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: "{"},
	}
	want := map[string]map[string]string{}
	for name, filter := range filters {
		want[name] = answers394(t, e, 10, filter, "count", "histogram", "page")
		if want[name]["count"] != fmt.Sprint(rows) {
			t.Fatalf("%s: the hour Logpond sealed: %v", name, want[name])
		}
	}
	for _, h := range hours {
		id := fmt.Sprintf("20260512%02d00", ids[h.name])
		if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed != h.whole {
			t.Errorf("%s: read as whole lines %v: %v", h.name, claimed, err)
		}
		for name, filter := range filters {
			got := answers394(t, e, ids[h.name], filter, "count", "histogram", "page")
			for kind, w := range want[name] {
				if !h.whole {
					w = "too large"
				}
				if got[kind] != w {
					t.Errorf("%s, %s, %s: %s, want %s", h.name, name, kind, got[kind], w)
				}
			}
		}
	}
	e.pool(1_000_000_000, 1)
	recs := recordStmts(t)
	for _, h := range hours {
		recs.take()
		if got := answers394(t, e, ids[h.name], filters["contains"], "count")["count"]; got != fmt.Sprint(rows) {
			t.Errorf("%s in a large pool: %s", h.name, got)
		}
		for _, r := range recs.take() {
			t.Logf("%s: charged %d bytes and a footer of %d", h.name, r.Need, r.Footer)
		}
	}
	for name, filter := range filters {
		if got := answers394(t, e, ids["no statistics"], filter, "count")["count"]; got != want[name]["count"] {
			t.Errorf("no statistics, %s in a large pool: %s, want %s", name, got, want[name]["count"])
		}
	}
}

// logpond read rebuilds the lines of a file whose footer says that no
// row is split, and its estimate counts the line's buffer: what the
// footer says is taken from the rows. A file that does hold whole lines
// only is charged no buffer.
func TestSealedNeed394_FalseOffsetStatistics(t *testing.T) {
	e := maskEnv394(t)
	src, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	db, err := duckdb.Open(e.ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	need := func(path string) int64 {
		t.Helper()
		n, _, err := query.SealedNeed(e.ctx, db.DB(), path)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	longest := int64(0)
	for i := range 600 {
		if i%11 != 0 {
			longest = max(longest, int64(len(maskLine394(i))))
		}
	}
	// Offsets below 0 are whole lines too, and statistics that say so of
	// split rows are not taken for it.
	for typ, size := range map[string]int{"INTEGER": 4, "BIGINT": 8} {
		path := copy394(t, src.LocalPath.String, "* REPLACE (message_at::"+typ+" AS message_at)")
		right := need(path)
		below := bytes.Repeat([]byte{0xff}, size)
		stats394(t, path, "message_at", func(int, int64) ([]byte, []byte, int64) { return below, below, 0 })
		if got := need(path); got != right {
			t.Errorf("%s said to be below 0: a need of %d, and %d with the right statistics", typ, got, right)
		}
		whole := need(copy394(t, src.LocalPath.String, "* REPLACE (CASE WHEN line_bytes % 2 = 0 THEN -7 END::"+typ+" AS message_at, NULL::INTEGER AS line_bytes)"))
		if right-whole != longest {
			t.Errorf("%s: lines marked below 0 need %d and split ones %d, where the longest line is %d", typ, whole, right, longest)
		}
	}
	for _, typ := range integers394 {
		path := copy394(t, src.LocalPath.String, "* REPLACE (message_at::"+typ+" AS message_at)")
		right := need(path)
		whole := need(copy394(t, src.LocalPath.String, "* REPLACE (NULL::"+typ+" AS message_at, NULL::INTEGER AS line_bytes)"))
		for _, column := range []string{"message_at", "line_bytes"} {
			allNull394(t, path, column)
			if got := need(path); got < right {
				t.Errorf("%s, %s said to be NULL: a need of %d, and %d with the right statistics", typ, column, got, right)
			}
			for _, q := range []string{"", "raw:*needle*", "raw:*m00001*"} {
				want := map[string]bool{}
				for i := range 600 {
					if q != "raw:*m00001*" || i == 1 {
						want[maskLine394(i)] = true
					}
				}
				r, err := reader.Open(e.ctx, reader.Options{Paths: []string{path}, Query: q})
				if err != nil {
					t.Fatal(err)
				}
				_, err = r.Each(e.ctx, reader.AllColumns, 0, func(ev query.ResultEvent) error {
					if !want[ev.Raw] {
						return fmt.Errorf("%s is not expected, or came twice", ev.Raw)
					}
					delete(want, ev.Raw)
					return nil
				})
				if err != nil || len(want) > 0 {
					t.Errorf("%s, %s said to be NULL, %q: %d lines missing: %v", typ, column, q, len(want), err)
				}
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			}
		}
		if right-whole != longest {
			t.Errorf("%s: whole lines need %d and split ones %d, %d more, where the longest line is %d", typ, whole, right, right-whole, longest)
		}
	}
	// Without a type, and the same file without anything that says that
	// its lines are whole.
	line := func(i int) string { return fmt.Sprintf(`{"message":"%d\u003c%s"}`, i, strings.Repeat("x", 1024)) }
	untyped, silent := need(arrowWhole394(t, 10, 600, line, true)), need(arrowWhole394(t, 10, 600, line, false))
	if untyped+600*1024 > silent {
		t.Errorf("whole lines without a type need %d, and without statistics %d", untyped, silent)
	}
}

package reader_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// promotedFields are the fields the fixture promotes in its promoted
// windows, one of each type.
var promotedFields = []promote.Field{
	{Name: "attributes.status", Type: promote.TypeNumber},
	{Name: "attributes.http.method", Type: promote.TypeString},
	{Name: "attributes.ok", Type: promote.TypeBool},
}

// fixtureWindow describes one sealed segment of the fixture.
type fixtureWindow struct {
	hour     int
	legacy   bool // pre-#86 types: plain TIMESTAMP, VARCHAR attributes
	promoted bool // sealed with the promoted columns
}

// fixtureWindows covers every combination of the two type layouts and
// promoted columns.
var fixtureWindows = []fixtureWindow{
	{hour: 10, legacy: true, promoted: false},
	{hour: 11, legacy: true, promoted: true},
	{hour: 12, legacy: false, promoted: false},
	{hour: 13, legacy: false, promoted: true},
}

type fixture struct {
	dataDir string
	sealed  string // the sealed segments directory
	paths   map[int]string
	// sealedV2 holds a copy of each window's file as this build sealed
	// it, a row schema version 2 file; paths are the same events as
	// version 1 files, the kind every build before #394 sealed.
	sealedV2 map[int]string
	cat      *catalog.Catalog
	executor *query.Executor
}

// windowEvents is twelve events in one hour, with unique timestamps and
// attribute values that exercise typed promoted comparisons (a number
// stored as a string, a bool as a string, a value that is not a number,
// a missing field).
func windowEvents(hour int) []ingest.Event {
	var out []ingest.Event
	for i := 0; i < 12; i++ {
		ts := time.Date(2026, 5, 12, hour, 2+i*4, i, (hour*100+i)*1000, time.UTC)
		attrs := map[string]any{
			"status":      200 + 100*(i%4),
			"http":        map[string]any{"method": []string{"GET", "POST", "PUT"}[i%3], "path": fmt.Sprintf("/items/%d", i)},
			"ok":          i%3 != 0,
			"duration_ms": float64(i) * 12.5,
		}
		switch i {
		case 4:
			attrs["status"] = "500" // numeric string
			attrs["ok"] = "TRUE"
		case 7:
			attrs["status"] = "n/a"
		case 9:
			delete(attrs, "status")
			delete(attrs, "http")
		}
		ev := ingest.Event{
			Timestamp:  ts,
			Service:    []string{"api", "worker"}[i%2],
			Level:      []string{"info", "error", "warn", "debug"}[i%4],
			Message:    fmt.Sprintf("request %d in hour %d", i, hour),
			Host:       fmt.Sprintf("web-%d", i%3),
			Source:     "default",
			Attributes: attrs,
		}
		if i == 10 {
			ev.Service, ev.Message, ev.Host = "", "", ""
			ev.Source = "nginx"
		}
		raw, _ := json.Marshal(map[string]any{"msg": ev.Message, "i": i, "hour": hour})
		ev.Rest = string(raw)
		out = append(out, ev)
	}
	return out
}

// newFixture seals each fixture window through the real segment
// manager, rewrites the legacy ones with the pre-#86 Parquet types, and
// returns an executor over the same catalog, configured with the
// promoted fields, as the server would be.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })

	var clock time.Time
	set := promote.NewSet(nil)
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Now:         func() time.Time { return clock },
		Promoted:    set,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	f := &fixture{dataDir: dir, paths: map[int]string{}, cat: cat}
	for _, w := range fixtureWindows {
		clock = time.Date(2026, 5, 12, w.hour, 1, 0, 0, time.UTC)
		if w.promoted {
			set.Store(promotedFields)
		} else {
			set.Store(nil)
		}
		if err := mgr.Flush(ctx, windowEvents(w.hour)); err != nil {
			t.Fatalf("flush: %v", err)
		}
		clock = time.Date(2026, 5, 12, w.hour+1, 0, 30, 0, time.UTC)
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatalf("seal: %v", err)
		}
		id := segments.SegmentID(time.Date(2026, 5, 12, w.hour, 0, 0, 0, time.UTC), time.Hour)
		seg, err := cat.GetSegment(ctx, id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if seg.State != catalog.StateSealed || !seg.LocalPath.Valid {
			t.Fatalf("segment %s is %s, want sealed", id, seg.State)
		}
		if f.sealedV2 == nil {
			f.sealedV2 = map[int]string{}
		}
		f.sealedV2[w.hour] = filepath.Join(t.TempDir(), filepath.Base(seg.LocalPath.String))
		copyFile(t, seg.LocalPath.String, f.sealedV2[w.hour])
		if err := schema2test.Version1(ctx, seg.LocalPath.String); err != nil {
			t.Fatalf("rewrite as version 1: %v", err)
		}
		if w.legacy {
			rewriteLegacy(t, seg.LocalPath.String)
		}
		f.paths[w.hour] = seg.LocalPath.String
		f.sealed = filepath.Dir(seg.LocalPath.String)
		checkLayout(t, seg.LocalPath.String, w)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("close manager: %v", err)
	}
	f.executor = query.NewExecutor(cat, nil, nil)
	f.executor.SetPromoted(promote.NewSet(promotedFields))
	return f
}

// rewriteLegacy rewrites a sealed file with the column types sealing
// wrote before #86, keeping any promoted columns.
func rewriteLegacy(t *testing.T, path string) {
	t.Helper()
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer conn.Close()
	tmp := path + ".legacy"
	stmt := fmt.Sprintf(`COPY (SELECT * REPLACE (CAST("timestamp" AS TIMESTAMP) AS "timestamp", CAST(attributes AS VARCHAR) AS attributes) FROM read_parquet('%s') ORDER BY "timestamp") TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd')`, path, tmp)
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatalf("rewrite legacy: %v", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// checkLayout confirms a fixture file has the types and columns its
// window asks for.
func checkLayout(t *testing.T, path string, w fixtureWindow) {
	t.Helper()
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer conn.Close()
	rows, err := conn.DB().QueryContext(ctx, fmt.Sprintf(`SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('%s'))`, path))
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	defer rows.Close()
	cols := map[string]string{}
	for rows.Next() {
		var n, ty string
		if err := rows.Scan(&n, &ty); err != nil {
			t.Fatal(err)
		}
		cols[n] = ty
	}
	wantTS, wantAttrs := "TIMESTAMP WITH TIME ZONE", "JSON"
	if w.legacy {
		wantTS, wantAttrs = "TIMESTAMP", "VARCHAR"
	}
	if cols["timestamp"] != wantTS || cols["attributes"] != wantAttrs {
		t.Fatalf("hour %d: types %s/%s, want %s/%s", w.hour, cols["timestamp"], cols["attributes"], wantTS, wantAttrs)
	}
	_, hasStatus := cols["attributes.status"]
	if hasStatus != w.promoted {
		t.Fatalf("hour %d: promoted column present = %v, want %v", w.hour, hasStatus, w.promoted)
	}
}

func readAll(t *testing.T, opts reader.Options, limit int) []query.ResultEvent {
	t.Helper()
	ctx := context.Background()
	r, err := reader.Open(ctx, opts)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer r.Close()
	var out []query.ResultEvent
	if _, err := r.Each(ctx, reader.AllColumns, limit, func(ev query.ResultEvent) error {
		out = append(out, ev)
		return nil
	}); err != nil {
		t.Fatalf("each: %v", err)
	}
	return out
}

// key identifies an event for comparison; the segment id differs (the
// executor reports the catalog id, the reader the file path).
type key struct {
	TS         time.Time
	Service    string
	Level      string
	Message    string
	Host       string
	Source     string
	Attributes string
	Raw        string
}

func keys(evs []query.ResultEvent) []key {
	out := make([]key, 0, len(evs))
	for _, ev := range evs {
		var attrs any
		_ = json.Unmarshal([]byte(ev.Attributes), &attrs)
		a, _ := json.Marshal(attrs)
		out = append(out, key{ev.Timestamp.UTC(), ev.Service.String, ev.Level.String, ev.Message.String, ev.Host.String, ev.Source, string(a), ev.Raw})
	}
	return out
}

var fixtureFrom = time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
var fixtureTo = time.Date(2026, 5, 13, 0, 0, 0, 0, time.UTC)

// TestReadMatchesExecutor checks that the reader returns the same
// events as the server's executor (what the search view shows) for the
// same query and range over the same segments, across old and new type
// layouts with and without promoted columns.
func TestReadMatchesExecutor(t *testing.T) {
	f := newFixture(t)
	queries := []string{
		"",
		"level:error",
		"service:api -level:debug",
		"@status:500",
		"@status:>=300",
		"@status:[300 TO 400]",
		"-@status:200",
		"@http.method:GET",
		"@http.method:(GET OR PUT)",
		"@ok:true",
		"@ok:false",
		"@duration_ms:>50",
		"@http.path:/items/1*",
		"source:nginx",
		"request 3",
		`"hour 11"`,
		"@status:* level:info",
		"host:web-1 OR level:warn",
		`timestamp:>="2026-05-12T11:30:00Z"`,
		// Free text (#321): each word on its own, wildcards, nested terms.
		"hour 11 request",
		"req*st 1?",
		"hour**3",
		"level:warn OR \"hour 12\"",
		"request -11",
	}
	ctx := context.Background()
	for _, q := range queries {
		for _, desc := range []bool{true, false} {
			name := fmt.Sprintf("%q desc=%v", q, desc)
			pres, err := parser.Parse(q)
			if err != nil {
				t.Fatalf("%s: parse: %v", name, err)
			}
			order := "asc"
			if desc {
				order = "desc"
			}
			want, err := f.executor.Run(ctx, query.Request{
				From: fixtureFrom, To: fixtureTo, Filter: pres.Filter, Search: pres.Search,
				Sort: []query.SortKey{{Field: "timestamp", Order: order}}, Limit: query.MaxLimit,
			})
			if err != nil {
				t.Fatalf("%s: executor: %v", name, err)
			}
			got := readAll(t, reader.Options{Paths: []string{f.dataDir}, Query: q, From: fixtureFrom, To: fixtureTo, Desc: desc}, 0)
			if !reflect.DeepEqual(keys(got), keys(want.Events)) {
				t.Errorf("%s: reader returned %d events, executor %d\nreader:   %v\nexecutor: %v", name, len(got), len(want.Events), keys(got), keys(want.Events))
			}
		}
	}
}

// TestReadLimitMatchesSearchView checks the default view: newest first,
// one page of results.
func TestReadLimitMatchesSearchView(t *testing.T) {
	f := newFixture(t)
	want, err := f.executor.Run(context.Background(), query.Request{From: fixtureFrom, To: fixtureTo, Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	got := readAll(t, reader.Options{Paths: []string{f.sealed}, Desc: true}, 5)
	if !reflect.DeepEqual(keys(got), keys(want.Events)) {
		t.Fatalf("got %v, want %v", keys(got), keys(want.Events))
	}
}

// TestReadTimeBounds checks --from/--to: inclusive bounds, open ends,
// and that manifests and statistics prune whole files.
func TestReadTimeBounds(t *testing.T) {
	f := newFixture(t)
	writeManifests(t, f)
	first := windowEvents(11)[3].Timestamp
	last := windowEvents(12)[5].Timestamp
	ctx := context.Background()
	want, err := f.executor.Run(ctx, query.Request{From: first, To: last, Limit: query.MaxLimit, Sort: []query.SortKey{{Field: "timestamp", Order: "asc"}}})
	if err != nil {
		t.Fatal(err)
	}
	got := readAll(t, reader.Options{Paths: []string{f.sealed}, From: first, To: last}, 0)
	if len(got) != 9+6 {
		t.Fatalf("got %d events, want 15", len(got))
	}
	if !got[0].Timestamp.Equal(first) || !got[len(got)-1].Timestamp.Equal(last) {
		t.Fatalf("bounds not inclusive: %s .. %s", got[0].Timestamp, got[len(got)-1].Timestamp)
	}
	if !reflect.DeepEqual(keys(got), keys(want.Events)) {
		t.Fatalf("reader and executor differ")
	}

	r, err := reader.Open(ctx, reader.Options{Paths: []string{f.sealed}, From: first, To: last})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Files() != 2 {
		t.Fatalf("files after pruning = %d, want 2", r.Files())
	}

	open := readAll(t, reader.Options{Paths: []string{f.sealed}, From: windowEvents(13)[10].Timestamp}, 0)
	if len(open) != 2 {
		t.Fatalf("open-ended --from returned %d events, want 2", len(open))
	}
	open = readAll(t, reader.Options{Paths: []string{f.sealed}, To: windowEvents(10)[1].Timestamp}, 0)
	if len(open) != 2 {
		t.Fatalf("open-ended --to returned %d events, want 2", len(open))
	}
	none := readAll(t, reader.Options{Paths: []string{f.sealed}, From: fixtureTo}, 0)
	if len(none) != 0 {
		t.Fatalf("range after the data returned %d events", len(none))
	}
}

// writeManifests writes a manifest next to every fixture file, the way
// archiving does.
func writeManifests(t *testing.T, f *fixture) {
	t.Helper()
	ctx := context.Background()
	for _, w := range fixtureWindows {
		id := segments.SegmentID(time.Date(2026, 5, 12, w.hour, 0, 0, 0, time.UTC), time.Hour)
		seg, err := f.cat.GetSegment(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		m, err := segments.BuildManifest(id, seg.TimeStart, seg.TimeEnd, seg.RowCount, seg.SizeBytes, 0, []string{"default"}, f.paths[w.hour], "", false, 3)
		if err != nil {
			t.Fatal(err)
		}
		if err := segments.WriteManifestFile(m, filepath.Join(f.sealed, segments.ManifestFilename(id))); err != nil {
			t.Fatal(err)
		}
	}
}

// TestReadPaths checks files, manifests, globs and directories, with
// and without manifests.
func TestReadPaths(t *testing.T) {
	f := newFixture(t)
	// A data dir reads segments/sealed and rehydrated only: the import
	// folder keeps a copy of every imported file.
	rehydrated := filepath.Join(f.dataDir, "rehydrated")
	imported := filepath.Join(f.dataDir, "import", "imported", "202605120900")
	for _, d := range []string{rehydrated, imported} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	extra := writeShiftedCopy(t, f.paths[10], filepath.Join(rehydrated, "segment-202605120900.parquet"))
	copyFile(t, extra, filepath.Join(imported, "segment-202605120900.parquet"))
	all := len(readAll(t, reader.Options{Paths: []string{f.dataDir}}, 0))
	if all != 60 {
		t.Fatalf("data dir: %d events, want 60", all)
	}
	if err := os.RemoveAll(filepath.Join(f.dataDir, "import")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(rehydrated); err != nil {
		t.Fatal(err)
	}
	if n := len(readAll(t, reader.Options{Paths: []string{f.paths[10], f.paths[13]}}, 0)); n != 24 {
		t.Fatalf("two files: %d events, want 24", n)
	}
	if n := len(readAll(t, reader.Options{Paths: []string{filepath.Join(f.sealed, "segment-2026051211*.parquet")}}, 0)); n != 12 {
		t.Fatalf("glob: %d events, want 12", n)
	}
	// A file named twice is read once.
	if n := len(readAll(t, reader.Options{Paths: []string{f.paths[12], f.sealed}}, 0)); n != 48 {
		t.Fatalf("duplicate path: %d events, want 48", n)
	}
	writeManifests(t, f)
	if n := len(readAll(t, reader.Options{Paths: []string{f.sealed}}, 0)); n != 48 {
		t.Fatalf("with manifests: %d events, want 48", n)
	}
	manifest := filepath.Join(f.sealed, segments.ManifestFilename("202605121300"))
	if n := len(readAll(t, reader.Options{Paths: []string{manifest}}, 0)); n != 12 {
		t.Fatalf("manifest path: %d events, want 12", n)
	}
	// An archive download: the file and its manifest copied elsewhere.
	dl := t.TempDir()
	copyFile(t, f.paths[11], filepath.Join(dl, filepath.Base(f.paths[11])))
	copyFile(t, filepath.Join(f.sealed, segments.ManifestFilename("202605121100")), filepath.Join(dl, segments.ManifestFilename("202605121100")))
	if n := len(readAll(t, reader.Options{Paths: []string{dl}, Query: "@status:>=300"}, 0)); n != 8 {
		t.Fatalf("archive download: %d events, want 8", n)
	}
}

// writeShiftedCopy writes the events of src an hour earlier to dst, a
// stand-in for a rehydrated segment.
func writeShiftedCopy(t *testing.T, src, dst string) string {
	t.Helper()
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	stmt := fmt.Sprintf(`COPY (SELECT * REPLACE ("timestamp" - INTERVAL 1 HOUR AS "timestamp") FROM read_parquet('%s')) TO '%s' (FORMAT PARQUET)`, src, dst)
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	return dst
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestReadSmallBatches forces window splitting and checks the order
// and completeness of the result in both directions.
func TestReadSmallBatches(t *testing.T) {
	f := newFixture(t)
	for _, desc := range []bool{false, true} {
		full := readAll(t, reader.Options{Paths: []string{f.sealed}, Desc: desc}, 0)
		for _, batch := range []int{1, 2, 3, 7} {
			got := readAll(t, reader.Options{Paths: []string{f.sealed}, Desc: desc, BatchSize: batch}, 0)
			if !reflect.DeepEqual(keys(got), keys(full)) {
				t.Fatalf("batch %d desc=%v: %d events differ from %d", batch, desc, len(got), len(full))
			}
			limited := readAll(t, reader.Options{Paths: []string{f.sealed}, Desc: desc, BatchSize: batch}, 10)
			if !reflect.DeepEqual(keys(limited), keys(full[:10])) {
				t.Fatalf("batch %d desc=%v limit 10 differs", batch, desc)
			}
		}
		for i := 1; i < len(full); i++ {
			a, b := full[i-1].Timestamp, full[i].Timestamp
			if (desc && a.Before(b)) || (!desc && a.After(b)) {
				t.Fatalf("desc=%v: out of order at %d: %s then %s", desc, i, a, b)
			}
		}
	}
}

// TestReadSameInstant checks many events sharing one microsecond, which
// a window cannot split.
func TestReadSameInstant(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "same.parquet")
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	stmt := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2026-05-12 10:00:00+00' AS "timestamp", 'api' AS service, 'info' AS level, 'm ' || i AS message, NULL::VARCHAR AS host, 'default' AS source, CAST('{}' AS JSON) AS attributes, '' AS raw FROM range(25) t(i)) TO '%s' (FORMAT PARQUET)`, path)
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	got := readAll(t, reader.Options{Paths: []string{path}, BatchSize: 4}, 0)
	if len(got) != 25 {
		t.Fatalf("got %d events, want 25", len(got))
	}
}

func writeOutput(t *testing.T, paths []string, q, format string, limit int) string {
	t.Helper()
	ctx := context.Background()
	r, err := reader.Open(ctx, reader.Options{Paths: paths, Query: q})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer r.Close()
	var buf bytes.Buffer
	if _, err := r.Write(ctx, &buf, reader.WriteOptions{Format: format, Limit: limit}); err != nil {
		t.Fatalf("write %s: %v", format, err)
	}
	return buf.String()
}

func TestWriteFormats(t *testing.T) {
	f := newFixture(t)
	paths := []string{f.paths[13]}

	text := writeOutput(t, paths, "@status:400", "text", 0)
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("text: %d lines, want 3:\n%s", len(lines), text)
	}
	ev := windowEvents(13)[6]
	want := ev.Timestamp.UTC().Format("2006-01-02T15:04:05.000000Z") + " WARN  api web-0 request 6 in hour 13"
	if lines[1] != want {
		t.Fatalf("text line = %q, want %q", lines[1], want)
	}
	// An event without a message shows its raw line.
	text = writeOutput(t, paths, "source:nginx", "text", 0)
	if !strings.Contains(text, `{"hour":13,"i":10,"msg":""}`) {
		t.Fatalf("text without message = %q", text)
	}

	nd := writeOutput(t, paths, "", "json", 2)
	ndLines := strings.Split(strings.TrimRight(nd, "\n"), "\n")
	if len(ndLines) != 2 {
		t.Fatalf("json: %d lines, want 2", len(ndLines))
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(ndLines[0]), &obj); err != nil {
		t.Fatalf("json line: %v", err)
	}
	if obj["timestamp"] != windowEvents(13)[0].Timestamp.Format(time.RFC3339Nano) || obj["source"] != "default" {
		t.Fatalf("json line = %v", obj)
	}
	attrs, ok := obj["attributes"].(map[string]any)
	if !ok || attrs["http"].(map[string]any)["method"] != "GET" {
		t.Fatalf("json attributes = %v", obj["attributes"])
	}
	for _, k := range []string{"service", "level", "message", "host", "raw"} {
		if _, ok := obj[k]; !ok {
			t.Fatalf("json line misses %s: %v", k, obj)
		}
	}

	out := writeOutput(t, paths, "level:error", "csv", 0)
	recs, err := csv.NewReader(strings.NewReader(out)).ReadAll()
	if err != nil {
		t.Fatalf("csv: %v", err)
	}
	wantHeader := []string{"timestamp", "level", "service", "host", "source", "message", "attributes.duration_ms", "attributes.http.method", "attributes.http.path", "attributes.ok", "attributes.status"}
	if !reflect.DeepEqual(recs[0], wantHeader) {
		t.Fatalf("csv header = %v", recs[0])
	}
	if len(recs) != 4 {
		t.Fatalf("csv: %d records, want header + 3", len(recs))
	}
	if recs[1][1] != "error" || recs[1][10] != "300" {
		t.Fatalf("csv row = %v", recs[1])
	}
}

func TestReadErrors(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	dir := t.TempDir()
	notParquet := filepath.Join(dir, "notes.parquet")
	if err := os.WriteFile(notParquet, []byte("hello, this is not parquet"), 0o644); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "other.parquet")
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.DB().ExecContext(ctx, fmt.Sprintf(`COPY (SELECT 1 AS x, 'y' AS "timestamp") TO '%s' (FORMAT PARQUET)`, other)); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	empty := t.TempDir()

	cases := []struct {
		name  string
		opts  reader.Options
		input bool
		query bool
		msg   string
	}{
		{"missing file", reader.Options{Paths: []string{filepath.Join(dir, "nope.parquet")}}, true, false, "no such file or directory"},
		{"glob without matches", reader.Options{Paths: []string{filepath.Join(dir, "*.nothing")}}, true, false, "pattern matches no files"},
		{"empty directory", reader.Options{Paths: []string{empty}}, true, false, "no .parquet files"},
		{"not parquet", reader.Options{Paths: []string{notParquet}}, true, false, "not a Parquet file"},
		{"not a segment", reader.Options{Paths: []string{other}}, true, false, "not a Logpond segment (missing columns: service, level, message, host, source, attributes, raw)"},
		{"bad query", reader.Options{Paths: []string{f.sealed}, Query: "level:(error"}, false, true, "invalid query at column"},
		{"no paths", reader.Options{}, true, false, "no files given"},
	}
	for _, c := range cases {
		r, err := reader.Open(ctx, c.opts)
		if err == nil {
			r.Close()
			t.Fatalf("%s: no error", c.name)
		}
		if reader.IsInputError(err) != c.input || reader.IsQueryError(err) != c.query {
			t.Fatalf("%s: error kind wrong: %v", c.name, err)
		}
		if !strings.Contains(err.Error(), c.msg) {
			t.Fatalf("%s: error %q does not contain %q", c.name, err, c.msg)
		}
	}
}

func TestLooksLikePath(t *testing.T) {
	f := newFixture(t)
	for arg, want := range map[string]bool{
		f.sealed:                             true,
		filepath.Join(f.sealed, "*.parquet"): true,
		"missing.parquet":                    true,
		"level:error":                        false,
		"@status:>=500 -service:api":         false,
		filepath.Join(f.sealed, "*.nothing"): false,
	} {
		if got := reader.LooksLikePath(arg); got != want {
			t.Errorf("LooksLikePath(%q) = %v, want %v", arg, got, want)
		}
	}
}

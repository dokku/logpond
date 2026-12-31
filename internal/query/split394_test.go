package query_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #394: an event's message is stored once. These tests write events as
// ingest extracts them and read them back from the open segment and
// from its sealed Parquet.

var split394Source = ingest.SourceSpec{Name: "default", Extract: map[string][]string{
	"timestamp": {"timestamp"},
	"level":     {"level"},
	"message":   {"message", "msg"},
	"service":   {"service"},
	"host":      {"host"},
}}

// split394Line writes one NDJSON line around message, with the message
// in one of the encodings a sender may use.
func split394Line(r *rand.Rand, i int, message string) string {
	var enc string
	switch r.Intn(5) {
	case 0:
		// encoding/json: escapes <, >, & and U+2028 as \uXXXX.
		b, _ := json.Marshal(message)
		enc = string(b)
	case 1:
		// Every byte below 0x80 that is not a letter as \u00XX.
		var sb strings.Builder
		sb.WriteByte('"')
		for _, c := range []byte(strings.ToValidUTF8(message, "?")) {
			if c < 0x80 && (c < 'a' || c > 'z') {
				fmt.Fprintf(&sb, `\u00%02X`, c)
			} else {
				sb.WriteByte(c)
			}
		}
		sb.WriteByte('"')
		enc = sb.String()
	default:
		enc = string(ingest.AppendCanonicalString(nil, message))
	}
	key := []string{"message", "msg"}[r.Intn(2)]
	parts := []string{
		fmt.Sprintf(`"n":%d`, i),
		`"service":"api"`,
		fmt.Sprintf(`"nested":{"message":"decoy %d","k":["]","}"]}`, i),
		`"` + key + `":` + enc,
	}
	r.Shuffle(len(parts), func(a, b int) { parts[a], parts[b] = parts[b], parts[a] })
	sep := []string{",", ", ", " ,\t"}[r.Intn(3)]
	line := "{" + strings.Join(parts, sep) + "}"
	switch r.Intn(8) {
	case 0:
		line += " trailing"
	case 1:
		// A bare NUL after the JSON object.
		line += "\x00after" + enc
	}
	return line
}

func split394Message(r *rand.Rand) string {
	alphabet := []string{"a", "b", "z", " ", `"`, `\`, "/", "<", ">", "&", "\n", "\t", "\r", "\b", "\f", "\x00", "\x01", "\x1f", "\x7f",
		"é", "日本", "\u2028", "\U0001F680", "message", `":"`, "{", "}", "[", "]", ","}
	var sb strings.Builder
	for n := r.Intn(24); n > 0; n-- {
		sb.WriteString(alphabet[r.Intn(len(alphabet))])
	}
	return sb.String()
}

// split394Events extracts n lines, a millisecond apart from 13:10, and
// returns them with the lines as stored. It always holds a message with
// a NUL byte that splits, and a line with a bare NUL after its object.
func split394Events(t *testing.T, n int) ([]ingest.Event, map[time.Time]string) {
	t.Helper()
	r := rand.New(rand.NewSource(394))
	ex := ingest.NewExtractor(split394Source)
	lines := []string{
		`{"n":-1,"message":"nul \u0000 inside"}`,
		`{"n":-2,"message":"before"}` + "\x00bare nul after",
		`{"n":-3,"message":"caf\u00e9 not canonical"}` + "\x00bare nul, whole line",
		`{"n":-4,"message":42}`,
		`{"n":-5}`,
	}
	for i := 0; len(lines) < n; i++ {
		lines = append(lines, split394Line(r, i, split394Message(r)))
	}
	evs := make([]ingest.Event, 0, n)
	want := map[time.Time]string{}
	var split, nulSplit, bareNul int
	for i, line := range lines {
		ev, err := ex.Extract([]byte(line))
		if err != nil {
			t.Fatalf("line %d %q: %v", i, line, err)
		}
		ev.Timestamp = time.Date(2026, 5, 12, 13, 10, 0, i*int(time.Millisecond), time.UTC)
		if ev.RawLine() != line {
			t.Fatalf("line %d extracted as %q, want %q", i, ev.RawLine(), line)
		}
		if ev.IsSplit() {
			split++
			if strings.Contains(ev.Message, "\x00") {
				nulSplit++
			}
		}
		if strings.Contains(ev.Rest, "\x00") {
			bareNul++
		}
		want[ev.Timestamp] = line
		evs = append(evs, ev)
	}
	if split < n/3 || split > n-n/5 || nulSplit == 0 || bareNul == 0 {
		t.Fatalf("%d of %d events split, %d of them with a NUL in the message, %d with a bare NUL in rest", split, n, nulSplit, bareNul)
	}
	return evs, want
}

// split394Check reads every row back three ways (an export, a search
// page and the live tail's id) and compares each line byte for byte.
func split394Check(t *testing.T, label string, exec *query.Executor, evs []ingest.Event, want map[time.Time]string) {
	t.Helper()
	ctx := context.Background()
	got := map[time.Time]string{}
	if _, err := stream(t, exec, snapshotRange, query.StreamAll, func(ev query.ResultEvent) { got[ev.Timestamp] = ev.Raw }); err != nil {
		t.Fatalf("%s: export: %v", label, err)
	}
	if len(got) != len(want) {
		t.Fatalf("%s: export read %d rows, want %d", label, len(got), len(want))
	}
	for ts, line := range want {
		if got[ts] != line {
			t.Fatalf("%s: export row %s is %q, want %q", label, ts.Format("05.000"), got[ts], line)
		}
	}
	req := snapshotRange
	req.Limit = 100
	req.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}}
	res, err := exec.Run(ctx, req)
	if err != nil {
		t.Fatalf("%s: search: %v", label, err)
	}
	if len(res.Events) != 100 {
		t.Fatalf("%s: search returned %d rows", label, len(res.Events))
	}
	for _, ev := range res.Events {
		if ev.Raw != want[ev.Timestamp] || ev.RawBytes != int64(len(ev.Raw)) {
			t.Fatalf("%s: search row %s is %q (%d bytes), want %q", label, ev.Timestamp.Format("05.000"), ev.Raw, ev.RawBytes, want[ev.Timestamp])
		}
		// The id a search mints names the same row.
		r, err := exec.Event(ctx, ev.ID)
		if err != nil || r.Event.Raw != ev.Raw {
			t.Fatalf("%s: search id of %s: %v, line %q", label, ev.Timestamp.Format("05.000"), err, r.Event.Raw)
		}
	}
	for i, ev := range evs {
		r, err := exec.Event(ctx, query.TailEventID(ev))
		if err != nil || r.Event.Raw != want[ev.Timestamp] || r.Event.Message.String != ev.Message {
			t.Fatalf("%s: tail id of event %d (split %v): %v, line %q, want %q", label, i, ev.IsSplit(), err, r.Event.Raw, want[ev.Timestamp])
		}
	}
}

func split394Seal(t *testing.T, fx *hourFixture, id string) string {
	t.Helper()
	ctx := context.Background()
	fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	sealed, err := fx.mgr.SealOnce(ctx)
	if err != nil || len(sealed) != 1 || sealed[0] != id {
		t.Fatalf("sealed %v: %v", sealed, err)
	}
	seg, err := fx.cat.GetSegment(ctx, id)
	if err != nil || seg.State != catalog.StateSealed || seg.Schema() != segments.SchemaVersion2 {
		t.Fatalf("catalog row: state %q schema %d: %v", seg.State, seg.Schema(), err)
	}
	if v, err := segments.ParquetSchemaVersion(seg.LocalPath.String); err != nil || v != segments.SchemaVersion2 {
		t.Fatalf("parquet schema version %d: %v", v, err)
	}
	return seg.LocalPath.String
}

func split394Scan(t *testing.T, q string, dest ...any) {
	t.Helper()
	c, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.DB().QueryRowContext(context.Background(), q).Scan(dest...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// Property: whatever the message and however the line spells it, the
// line read back is the line stored, byte for byte, from the active
// table and from the sealed Parquet, and the live tail's id names the
// row in both. A message with a NUL byte splits, and a line with a bare
// NUL after its JSON object keeps every byte (#406).
func TestSplit394_RebuildsThroughActiveAndSealed(t *testing.T) {
	fx := newHourFixture(t, 0)
	evs, want := split394Events(t, 600)
	batch := append([]ingest.Event(nil), evs...)
	for start := 0; start < len(batch); start += 150 {
		if err := fx.mgr.Flush(context.Background(), batch[start:start+150]); err != nil {
			t.Fatal(err)
		}
	}
	for i := range batch {
		if batch[i].IsSplit() != evs[i].IsSplit() {
			t.Fatalf("event %d changed kind in a new file", i)
		}
	}
	exec := query.NewExecutor(fx.cat, fx.mgr, nil)
	split394Check(t, "active", exec, batch, want)

	id := fx.mgr.SegmentID(evs[0].Timestamp)
	path := split394Seal(t, fx, id)
	split394Check(t, "sealed", exec, batch, want)

	// The Parquet has the version 2 columns, the three body columns
	// NULL in every row, and says its version in its metadata.
	var rows, split, bodies, lineBytes int64
	src := "read_parquet('" + path + "')"
	split394Scan(t, `SELECT count(*), count(message_at), count(body_offset) + count(body_length) + count(body_cuts),
		count(*) FILTER (WHERE (line_bytes IS NULL) = (message_at IS NULL)) FROM `+src, &rows, &split, &bodies, &lineBytes)
	var wantSplit int64
	for _, ev := range evs {
		if ev.IsSplit() {
			wantSplit++
		}
	}
	if rows != int64(len(evs)) || split != wantSplit || bodies != 0 || lineBytes != rows {
		t.Fatalf("parquet: %d rows, %d split (want %d), %d body values, %d rows with line_bytes beside message_at", rows, split, wantSplit, bodies, lineBytes)
	}
	var cols, version string
	split394Scan(t, `SELECT string_agg(name, ',' ORDER BY file_row_number) FROM (SELECT name, row_number() OVER () AS file_row_number FROM parquet_schema('`+path+`') WHERE name <> 'duckdb_schema')`, &cols)
	if cols != "timestamp,service,level,message,host,source,attributes,rest,message_at,line_bytes,body_offset,body_length,body_cuts,list,element" &&
		cols != "timestamp,service,level,message,host,source,attributes,rest,message_at,line_bytes,body_offset,body_length,body_cuts,list,array" {
		t.Fatalf("parquet columns: %s", cols)
	}
	split394Scan(t, `SELECT decode(value) FROM parquet_kv_metadata('`+path+`') WHERE decode(key) = '`+duckdb.SchemaVersionKey+`'`, &version)
	if version != "2" {
		t.Fatalf("parquet %s = %q", duckdb.SchemaVersionKey, version)
	}
}

// split394Legacy writes a database file as a Logpond from before #143
// left it: the old table, n whole-line rows, and a WAL that was never
// checkpointed.
func split394Legacy(t *testing.T, path string, n, from int) map[time.Time]string {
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
	want := map[time.Time]string{}
	stmts := []string{
		"SET checkpoint_threshold='1TB'",
		"PRAGMA disable_checkpoint_on_shutdown",
		"ATTACH '" + path + "' AS x",
		strings.Replace(duckdb.LegacySchemaSQL, "EXISTS events", "EXISTS x.events", 1),
	}
	for _, s := range stmts {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for i := from; i < from+n; i++ {
		ts := time.Date(2026, 5, 12, 13, 20, 0, i*int(time.Millisecond), time.UTC)
		msg := fmt.Sprintf("old %d \"quoted\"", i)
		line := fmt.Sprintf(`{"n":%d,"message":%s}`, i, ingest.AppendCanonicalString(nil, msg))
		if _, err := conn.ExecContext(ctx, `INSERT INTO x.events VALUES (?, NULL, 'info', ?, NULL, 'default', ?, ?)`, ts, msg, fmt.Sprintf(`{"n":%d}`, i), line); err != nil {
			t.Fatal(err)
		}
		want[ts] = line
	}
	return want
}

func split394Columns(t *testing.T, mgr *segments.Manager, id, cat string) string {
	t.Helper()
	rows, open, err := mgr.QueryActive(context.Background(), id,
		"SELECT string_agg(column_name, ',' ORDER BY column_index) FROM duckdb_columns() WHERE database_name = '"+cat+"' AND table_name = 'events'")
	if err != nil || !open {
		t.Fatalf("columns of %s: open %v: %v", cat, open, err)
	}
	defer rows.Close()
	var cols sql.NullString
	for rows.Next() {
		if err := rows.Scan(&cols); err != nil {
			t.Fatal(err)
		}
	}
	return cols.String
}

const (
	split394OldCols = "timestamp,service,level,message,host,source,attributes,raw"
	split394NewCols = "timestamp,service,level,message,host,source,attributes,rest,message_at,line_bytes,body_offset,body_length,body_cuts"
)

// An active segment from before the upgrade is read and written
// through a projection, never altered, and seals as a version 2 file.
// An event written to an old file is stored as a whole line, the batch
// says so, and its live tail id resolves. Both shapes are covered: two
// old files, and one old file beside a new one.
func TestSplit394_LegacyActiveFiles(t *testing.T) {
	for _, c := range []struct {
		name    string
		oldB    bool
		newCols string
	}{
		{"both files old", true, split394OldCols},
		{"one old file and one new", false, split394NewCols},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			// A small checkpoint size, so writes move between the files.
			fx := newHourFixture(t, 64<<10)
			id := fx.mgr.SegmentID(time.Date(2026, 5, 12, 13, 10, 0, 0, time.UTC))
			path := filepath.Join(fx.dir, "segments", "active", id+".duckdb")
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			want := split394Legacy(t, path, 50, 0)
			if c.oldB {
				for ts, line := range split394Legacy(t, path+".b", 50, 50) {
					want[ts] = line
				}
			}

			evs, lines := split394Events(t, 600)
			for ts, line := range lines {
				want[ts] = line
			}
			batch := append([]ingest.Event(nil), evs...)
			for start := 0; start < len(batch); start += 50 {
				if err := fx.mgr.Flush(ctx, batch[start:start+50]); err != nil {
					t.Fatal(err)
				}
				// Let the background checkpoint switch the file.
				time.Sleep(20 * time.Millisecond)
			}
			if got := split394Columns(t, fx.mgr, id, duckdb.CatalogA); got != split394OldCols {
				t.Fatalf("file A's table was changed: %s", got)
			}
			if got := split394Columns(t, fx.mgr, id, duckdb.CatalogB); got != c.newCols {
				t.Fatalf("file B's table: %s, want %s", got, c.newCols)
			}
			// What each event was stored as: an old file's rows are whole
			// lines, and the flush marked the batch to match.
			var whole, kept int
			for i := range batch {
				if batch[i].RawLine() != evs[i].RawLine() {
					t.Fatalf("event %d: the flush changed the line", i)
				}
				switch {
				case evs[i].IsSplit() && !batch[i].IsSplit():
					whole++
				case evs[i].IsSplit():
					kept++
				}
			}
			var storedSplit int64
			rows, _, err := fx.mgr.QueryActive(ctx, id, "SELECT count(message_at) FROM events")
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				_ = rows.Scan(&storedSplit)
			}
			rows.Close()
			if whole == 0 || int64(kept) != storedSplit || (c.oldB && kept != 0) || (!c.oldB && kept == 0) {
				t.Fatalf("%d events marked whole-line, %d kept split, %d rows stored split", whole, kept, storedSplit)
			}

			exec := query.NewExecutor(fx.cat, fx.mgr, nil)
			old := snapshotRange
			old.Search = `"quoted"`
			if n, _, _, _, err := exec.Count(ctx, old, 0); err != nil || n != int64(len(want)-len(lines)) {
				t.Fatalf("free text over the old rows: %d, %v", n, err)
			}
			check := func(label string) {
				t.Helper()
				got := map[time.Time]string{}
				if _, err := stream(t, exec, snapshotRange, query.StreamAll, func(ev query.ResultEvent) { got[ev.Timestamp] = ev.Raw }); err != nil {
					t.Fatalf("%s: %v", label, err)
				}
				if len(got) != len(want) {
					t.Fatalf("%s: read %d rows, want %d", label, len(got), len(want))
				}
				for ts, line := range want {
					if got[ts] != line {
						t.Fatalf("%s: row %s is %q, want %q", label, ts.Format("04:05.000"), got[ts], line)
					}
				}
				for i, ev := range batch {
					r, err := exec.Event(ctx, query.TailEventID(ev))
					if err != nil || r.Event.Raw != ev.RawLine() {
						t.Fatalf("%s: tail id of event %d (split %v): %v, line %q", label, i, ev.IsSplit(), err, r.Event.Raw)
					}
				}
				// An old row's id is its line's md5, as before the upgrade.
				for ts, line := range want {
					if _, mine := lines[ts]; mine {
						continue
					}
					r, err := exec.Event(ctx, query.TailEventID(ingest.Event{Timestamp: ts, Source: "default", Rest: line}))
					if err != nil || r.Event.Raw != line {
						t.Fatalf("%s: id of old row %s: %v, line %q", label, ts.Format("04:05.000"), err, r.Event.Raw)
					}
				}
			}
			check("active")
			sealedPath := split394Seal(t, fx, id)
			check("sealed")
			var n, split int64
			split394Scan(t, "SELECT count(*), count(message_at) FROM read_parquet('"+sealedPath+"')", &n, &split)
			if n != int64(len(want)) || split != storedSplit {
				t.Fatalf("sealed parquet: %d rows, %d split; want %d and %d", n, split, len(want), storedSplit)
			}
		})
	}
}

// The live tail's free text reads an event's message and the rest of
// its line, as SQL reads the stored row: a term inside either part
// matches, and a term that spans the edge of a split event's message
// does not (the accepted change, PRD §7.3.2).
func TestSplit394_TailFreeText(t *testing.T) {
	ex := ingest.NewExtractor(split394Source)
	ev, err := ex.Extract([]byte(`{"n":7,"message":"Connection \"reset\"","peer":"10.0.0.1"}`))
	if err != nil || !ev.IsSplit() {
		t.Fatalf("split %v: %v", ev.IsSplit(), err)
	}
	whole := ev.WholeLine()
	for _, c := range []struct {
		search      string
		split, line bool
	}{
		{`connection`, true, true},
		{`"reset"`, true, true},
		{`10.0.0.1`, true, true},
		{`"\"n\":7"`, true, true},
		{`"message\":\"Conn"`, false, true},
		{`"\\\"reset"`, false, true},
		{`absent`, false, false},
	} {
		if got := query.MatchSearch(c.search, ev); got != c.split {
			t.Errorf("split event, %s: %v", c.search, got)
		}
		if got := query.MatchSearch(c.search, whole); got != c.line {
			t.Errorf("whole-line event, %s: %v", c.search, got)
		}
		p := query.PrepareSearch(c.search)
		if p.Match(ev) != c.split || p.Match(whole) != c.line {
			t.Errorf("prepared, %s: split %v, whole %v", c.search, p.Match(ev), p.Match(whole))
		}
	}
}

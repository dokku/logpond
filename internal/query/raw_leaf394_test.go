package query_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// rawLeaves394 is filters on raw built from the stored lines: pieces of
// a line taken anywhere, across the edge of its message, from the
// message's own text, whole lines and their starts, and values with a
// quote, a backslash, a control character or a NUL byte, under every
// operator, with and without case.
// rawLeavesPerValue394 is how many filters rawLeaves394 makes of a value.
const rawLeavesPerValue394 = 13

// rawEdgeLines394 are lines for the places where a wrong answer to a
// filter on raw would hide (the re-checks of 0000a9b): text that is in
// the line only through an escape of the message, the same text in the
// message and in the rest of the line, a rest that is not ASCII on
// either side of the message, and characters whose lowered form has
// another length in bytes, in the message, in the rest and in a line
// stored whole.
func rawEdgeLines394() []string {
	msg := func(before, message, after string) string {
		return before + string(ingest.AppendCanonicalString(nil, message)) + after
	}
	lines := []string{
		msg(`{"k":"x","message":`, "zz\x1b[0m end", `}`),
		msg(`{"k":"x","message":`, "zz\x1b[0m", `,"z":"zz u001b[0m 1b[0m"}`),
		msg(`{"k":"zz u001b[0m","message":`, "nothing in here", `}`),
		msg(`{"k":"x","message":`, "line\nnext and tab\there", `}`),
		msg(`{"k":"nnext there","message":`, "line\nnext and tab\there", `,"z":"next"}`),
		msg(`{"k":"x","message":`, "bell\x07 unit\x1f form\x0c back\x08 cr\r nul\x00 end", `}`),
		msg(`{"k":"x","message":`, `q"uote back\slash and u001b[0m written out`, `}`),
		msg(`{"k":"é before 日本","message":`, "plain text", `,"z":"日本 after é"}`),
		msg(`{"k":"é before 日本","message":`, "été \x1b[1m日本", `,"z":"日本 after é"}`),
		msg(`{"k":"ascii before","message":`, "plain text", `,"z":"ascii after"}`),
		// K is the kelvin sign (3 bytes, lowers to k), İ lowers to i (2 to
		// 1), ẞ to ß (3 to 2) and Ⱥ to ⱥ (2 to 3).
		msg(`{"k":"x","message":`, "KKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKK", `}`),
		msg(`{"k":"x","message":`, "kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk", `}`),
		msg(`{"k":"KKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKK","message":`, "m", `}`),
		msg(`{"k":"x","message":`, "İstanbul ẞ ȺȺȺȺȺȺȺȺȺȺȺȺȺȺȺȺȺȺȺȺ", `}`),
		msg(`{"k":"x","message":`, "istanbul ß ⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥⱥ", `}`),
		// Lowering that is not one letter to one of the same length, or
		// that Go and DuckDB may do differently: a sigma at a word's end,
		// and letters that got a lower case in Unicode 16 (#342).
		msg(`{"k":"ΟΔΟΣ","message":`, "ΟΔΟΣ ΤΕΛΟΣ \"ΣΣ\" \U00001C89 \uA7CB \U00010D50", `,"z":"ΤΕΛΟΣ"}`),
		msg(`{"k":"οδος","message":`, "οδος τελος \"σς\"", `,"z":"τελοσ"}`),
		msg(`{"k":"x","message":`, "İİİİ ẞẞẞẞ \x1b[1mKKKK\x1b[0m \n İ", `}`),
		// Stored whole: the message is not in the canonical encoding.
		`{"k":"İẞK","message":"\u0130stanbul \u1E9E \u212A \u03A3 caf\u00e9"}`,
		`{"k":"KKKKKKKKKKKKKKKKKKKK","message":"caf\u00e9 ȺȺȺȺ"}`,
	}
	return lines
}

// rawEdgeValues394 are values for rawEdgeLines394: inside an escape and
// from each position of one into the text after it, in both cases, and
// each edge line with its letters in the other case.
func rawEdgeValues394(lines []string) []string {
	values := []string{"001", "01", "0", "u", "u00", "u001b", "U001B", "001b", "1b", "1B", "b", "n", "N", "t", "r", "f",
		"u001b[0m", "001b[0m", "01b[0m", "1b[0m", "1B[0M", "b[0m", "[0m", "u001b[1m日本", "b[1m日",
		"nnext", "next", "NEXT", "nnext and", "there", "tthere", "THERE", "ext and tab", "u0007 unit", "07 unit", "7 UNIT", "u001f form", "1f form", "f form", "fform",
		"f back", "b cr", "r nul", "u0000 end", "0000 end", "0 end", "zz", "zz u001b[0m", "uote back", "slash and u001b",
		"é before", "日本 after", "before 日本", "after é", "ascii before", "ascii after", `:,`, `日本",`, "plain text", "été ",
		"kkkk", "KKKK", "KKKK", "istanbul ß", "İSTANBUL ẞ", "ⱥⱥ", "ȺȺ", "é ȺȺȺȺ", "É ⱥⱥⱥⱥ"}
	values = append(values, "ΟΔΟΣ", "οδος", "οδοσ", "ΤΕΛΟΣ \"ΣΣ\"", "τελος \"σς\"", "τελοσ \"σσ\"", "İİ", "ii", "i̇i̇", "ẞẞ", "ßß", "ssss", "\U00001C89", "\U00001C8A", "\uA7CB", "\u0264", "\U00010D50", "\U00010D70",
		`\u0130stanbul`, `\U0130STANBUL`, `\u1e9e`, `\u212a`, `\u03a3`, `\u03c3 caf`, "1b[1mkkkk", "1B[1MKKKK", "n i")
	swap := strings.NewReplacer("K", "k", "k", "K", "İ", "i", "ẞ", "ß", "ß", "ẞ", "Ⱥ", "ⱥ", "ⱥ", "Ⱥ", "Σ", "σ", "σ", "Σ", "ς", "Σ")
	for _, line := range lines {
		values = append(values, swap.Replace(line), swap.Replace(string([]rune(line)[:len([]rune(line))/2])), strings.ToUpper(string([]rune(line)[:12])), strings.ToUpper(line), strings.ToLower(line))
	}
	// A value with a great many strings in it, under and over the most
	// that are collected.
	for _, n := range []int{200, 300} {
		values = append(values, `{"k":[`+strings.Repeat(`"x","y\\n",`, n/2)+`"message"]}`)
	}
	return values
}

func rawLeaves394(evs []ingest.Event, edge []string) []query.Leaf {
	r := rand.New(rand.NewSource(3940))
	piece := func(s string, from, n int) string {
		rs := []rune(s)
		from = max(0, min(from, len(rs)))
		return string(rs[from:min(from+n, len(rs))])
	}
	var values []string
	for i := 0; i < 24; i++ {
		ev := evs[r.Intn(len(evs))]
		line := ev.RawLine()
		runes := len([]rune(line))
		values = append(values, piece(line, r.Intn(runes), 1+r.Intn(6)))
		if ev.IsSplit() {
			// Around the message's opening quote, and its closing one.
			at := len([]rune(line[:ev.SplitAt()]))
			values = append(values, piece(line, at-r.Intn(4), 2+r.Intn(6)))
			end := len([]rune(line[:ev.SplitAt()+ingest.CanonicalStringLen(ev.Message)]))
			values = append(values, piece(line, end-1-r.Intn(4), 2+r.Intn(6)))
		}
		if ev.Message != "" {
			values = append(values, piece(ev.Message, r.Intn(len([]rune(ev.Message))), 1+r.Intn(5)))
		}
		switch i % 4 {
		case 0:
			values = append(values, line)
		case 1:
			values = append(values, piece(line, 0, 1+r.Intn(runes)))
		case 2:
			values = append(values, strings.ToUpper(line))
		}
	}
	values = append(values, "", `"`, `\`, `\n`, "\n", `\"`, `":"`, `":`, `:,`, `,"`, "message", "MESSAGE", "\x00", `\u0000`, "u0000", `{"n":`, `{"N":`, "}", "é", "É", `"}`, "after", "decoy 7")
	values = append(values, edge...)
	var out []query.Leaf
	for i, v := range values {
		for _, cs := range []bool{false, true} {
			out = append(out,
				query.Leaf{Field: "raw", Op: query.OpContains, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpEq, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpNeq, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpIn, Value: []any{v, values[(i+7)%len(values)]}, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpNotIn, Value: []any{v, nil}, CaseSensitive: cs},
			)
		}
		out = append(out, query.Leaf{Field: "raw", Op: []query.Op{query.OpGt, query.OpLt, query.OpGte, query.OpLte}[i%4], Value: v})
	}
	return append(out, query.Leaf{Field: "raw", Op: query.OpExists})
}

// Property (#394): a filter on raw matches the line as it was sent.
// The same events are read from the open segment, from the version 2
// Parquet they seal into, and from that file rewritten as version 1,
// where raw is a column; each must give the rows the live tail's
// matcher gives for the events, and a case-sensitive contains the rows
// strings.Contains gives for the lines.
func TestRawLeaf394_MatchesTheLineAsSent(t *testing.T) {
	ctx := context.Background()
	fx := newHourFixture(t, 0)
	evs, _ := split394Events(t, 400)
	edge := rawEdgeLines394()
	ex := ingest.NewExtractor(split394Source)
	for i, line := range edge {
		ev, err := ex.Extract([]byte(line))
		if err != nil || ev.RawLine() != line || ev.IsSplit() == (i >= len(edge)-2) {
			t.Fatalf("edge line %q: split %v: %v", line, ev.IsSplit(), err)
		}
		ev.Timestamp = time.Date(2026, 5, 12, 13, 10, 0, (len(evs)+1)*int(time.Millisecond), time.UTC)
		evs = append(evs, ev)
	}
	if err := fx.mgr.Flush(ctx, append([]ingest.Event(nil), evs...)); err != nil {
		t.Fatal(err)
	}
	leaves := rawLeaves394(evs, rawEdgeValues394(edge))
	key := func(ts time.Time) string { return ts.Format("05.000") }
	want := make([][]string, len(leaves))
	var some, all, none int
	for i, l := range leaves {
		for _, ev := range evs {
			m := query.Match(l, ev)
			if v, ok := l.Value.(string); ok && l.Op == query.OpContains && l.CaseSensitive && m != strings.Contains(ev.RawLine(), v) {
				t.Fatalf("the matcher gives %v for raw contains %q on %q", m, v, ev.RawLine())
			}
			if m {
				want[i] = append(want[i], key(ev.Timestamp))
			}
		}
		switch len(want[i]) {
		case 0:
			none++
		case len(evs):
			all++
		default:
			some++
		}
	}
	if some < len(leaves)/6 {
		t.Fatalf("of %d filters, %d match some rows, %d all and %d none: too few tell rows apart", len(leaves), some, all, none)
	}
	compare := true
	// Each stage takes one value in so many, with every operator on it:
	// the second number, so that the package's tests stay short, or the
	// first with LOGPOND_RAW394_LONG set, which takes about ten times as
	// long. The first value's filters and the exists filter always run.
	long := os.Getenv("LOGPOND_RAW394_LONG") != ""
	picked := func(i, every, short int) bool {
		if !long {
			every = short
		}
		return (i/rawLeavesPerValue394)%every == 0 || i == len(leaves)-1
	}
	// The whole path, for one value in every under each operator: the
	// executor's columns to read and its skipping by statistics do not
	// depend on the value.
	check := func(state string, every, short int) {
		t.Helper()
		exec := query.NewExecutor(fx.cat, fx.mgr, nil)
		defer exec.Close()
		bad := 0
		for i, l := range leaves {
			if !picked(i, every, short) {
				continue
			}
			req := snapshotRange
			req.Filter = l
			var got []string
			if _, err := stream(t, exec, req, query.StreamAll, func(ev query.ResultEvent) { got = append(got, key(ev.Timestamp)) }); err != nil {
				t.Fatalf("%s: %s %q case=%v: %v", state, l.Op, l.Value, l.CaseSensitive, err)
			}
			sort.Strings(got)
			if compare && fmt.Sprint(got) != fmt.Sprint(want[i]) {
				t.Errorf("%s: raw %s %q case=%v: rows %v, a raw column gives %v", state, l.Op, l.Value, l.CaseSensitive, got, want[i])
				if bad++; bad > 10 {
					t.FailNow()
				}
			}
		}
	}
	// Every filter's clause, as the compiler writes it for the file's
	// version, on the file's rows: a hundred clauses a statement.
	db, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	answers := func(state string, version int, src string, of []int) [][]string {
		t.Helper()
		layout := query.Layout(nil).WithSchema(version)
		all := make([][]string, 0, len(of))
		for from := 0; from < len(of); from += 100 {
			var part []query.Leaf
			for _, i := range of[from:min(from+100, len(of))] {
				part = append(part, leaves[i])
			}
			var bits []string
			var args []any
			var compiled []query.Compiled
			for _, l := range part {
				c, err := query.CompileWith(l, promote.Snapshot{}, layout)
				if err != nil {
					t.Fatalf("%s: %s %q: %v", state, l.Op, l.Value, err)
				}
				bits = append(bits, "CASE WHEN "+c.SQL+" THEN '1' ELSE '0' END")
				args = append(args, c.Args...)
				compiled = append(compiled, c)
			}
			// On version 2 the statement's source answers the hundred
			// filters' conditions in one call a row.
			rows, err := db.DB().QueryContext(ctx, `SELECT "timestamp", concat(`+strings.Join(bits, ", ")+`) FROM `+query.MaskedForTest(src, layout, compiled...)+` ORDER BY "timestamp"`, args...)
			if err != nil {
				t.Fatalf("%s: %v", state, err)
			}
			got := make([][]string, len(part))
			for rows.Next() {
				var ts time.Time
				var row string
				if err := rows.Scan(&ts, &row); err != nil {
					t.Fatal(err)
				}
				for k := range part {
					if row[k] == '1' {
						got[k] = append(got[k], key(ts.UTC()))
					}
				}
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("%s: %v", state, err)
			}
			_ = rows.Close()
			all = append(all, got...)
		}
		return all
	}
	clauses := func(state string, version int, src string, short int) {
		t.Helper()
		var of []int
		for i := range leaves {
			if picked(i, 1, short) {
				of = append(of, i)
			}
		}
		bad := 0
		for k, got := range answers(state, version, src, of) {
			i := of[k]
			if l := leaves[i]; compare && fmt.Sprint(got) != fmt.Sprint(want[i]) {
				t.Errorf("%s: clause of raw %s %q case=%v: rows %v, a raw column gives %v", state, l.Op, l.Value, l.CaseSensitive, got, want[i])
				if bad++; bad > 10 {
					t.FailNow()
				}
			}
		}
	}
	// What main compares: the lines in a raw column. The matcher's rows
	// are held to it first, and every stage after to both.
	if _, err := db.DB().ExecContext(ctx, `CREATE TABLE sent ("timestamp" TIMESTAMP, raw VARCHAR)`); err != nil {
		t.Fatal(err)
	}
	for _, ev := range evs {
		if _, err := db.DB().ExecContext(ctx, `INSERT INTO sent VALUES (?, decode(?::BLOB))`, ev.Timestamp, []byte(ev.RawLine())); err != nil {
			t.Fatal(err)
		}
	}
	clauses("the lines in a raw column", query.SchemaV1, "sent", 4)
	check("open segment", 15, 120)
	path := split394Seal(t, fx, fx.mgr.SegmentID(evs[0].Timestamp))
	check("sealed, version 2", 15, 120)
	file := "read_parquet('" + path + "')"
	clauses("sealed, version 2", query.SchemaV2, file, 4)
	if err := query.CheckImport(ctx, segments.Manifest{ManifestVersion: segments.ManifestVersionFor(segments.SchemaVersion2), SchemaVersion: segments.SchemaVersion2}, path); err != nil {
		t.Fatalf("the sealed file does not pass the import check: %v", err)
	}
	// The file as an import may hold it (#411): the offset in another
	// integer type and no line_bytes.
	foreign := path + ".foreign"
	split394Exec(t, `COPY (SELECT * REPLACE (message_at::BIGINT AS message_at, NULL::INTEGER AS line_bytes) FROM read_parquet('`+path+`')) TO '`+foreign+`' (FORMAT PARQUET)`)
	if err := os.Rename(foreign, path); err != nil {
		t.Fatal(err)
	}
	// Without line_bytes the file's chunks bound a line.
	check("sealed, version 2 without line_bytes", 45, 180)
	clauses("sealed, version 2 without line_bytes", query.SchemaV2, file, 16)
	sealed, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	good := path + ".v2"
	if err := os.WriteFile(good, sealed, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := schema2test.Version1(ctx, path); err != nil {
		t.Fatal(err)
	}
	check("sealed, version 1", 15, 120)
	clauses("sealed, version 1", query.SchemaV1, file, 4)
	// Columns no Logpond wrote, which the import check lets through or
	// an older import left to be cast: an offset inside a character, at
	// 0, at the largest INTEGER and past the line's end, a line_bytes that
	// is not the line's length or is at the ends of BIGINT, rest as bytes that are not all
	// text and message as a number. No filter fails on
	// them.
	split394Exec(t, `COPY (SELECT * REPLACE (
			CASE row_number() OVER () % 5 WHEN 0 THEN 0 WHEN 1 THEN 18446744073709551615 WHEN 2 THEN strlen(rest) - 1 WHEN 3 THEN 2147483647 ELSE message_at + 1 END::UBIGINT AS message_at,
			CASE row_number() OVER () % 4 WHEN 0 THEN -9223372036854775808 WHEN 1 THEN 9223372036854775807 WHEN 2 THEN 2147483647 ELSE row_number() OVER () % 7 END::BIGINT AS line_bytes,
			CASE row_number() OVER () % 2 WHEN 0 THEN encode(rest || 'é日本') ELSE encode(rest) || '\xFF\xFE'::BLOB END AS rest, 7 AS message)
		FROM read_parquet('`+good+`')) TO '`+foreign+`' (FORMAT PARQUET)`)
	if err := os.Rename(foreign, path); err != nil {
		t.Fatal(err)
	}
	compare = false
	check("sealed, version 2 with columns to cast", 45, 180)
	// With the casts a search reads such a file through (#411).
	clauses("sealed, version 2 with columns to cast", query.SchemaV2,
		"(SELECT * REPLACE (coalesce(TRY(decode(rest)), rest::VARCHAR) AS rest, message::VARCHAR AS message) FROM "+file+")", 16)
	compare = true
}

func split394Exec(t *testing.T, stmt string) {
	t.Helper()
	c, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.DB().ExecContext(context.Background(), stmt); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

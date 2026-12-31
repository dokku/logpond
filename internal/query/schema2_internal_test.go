package query

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func TestLayout_SchemaVersion(t *testing.T) {
	v1 := LayoutOf(map[string]string{"timestamp": "TIMESTAMP", "raw": "VARCHAR", "attributes.user": "VARCHAR"})
	v2 := LayoutOf(map[string]string{"timestamp": "TIMESTAMP", "rest": "VARCHAR", "message_at": "INTEGER", "attributes.user": "VARCHAR"})
	if Layout(nil).SchemaVersion() != SchemaV1 || (Layout{}).SchemaVersion() != SchemaV1 || v1.SchemaVersion() != SchemaV1 || v2.SchemaVersion() != SchemaV2 {
		t.Fatalf("versions: nil %d, v1 %d, v2 %d", Layout(nil).SchemaVersion(), v1.SchemaVersion(), v2.SchemaVersion())
	}
	if v1.lineColumn() != "raw" || v2.lineColumn() != "rest" {
		t.Errorf("line columns %s, %s", v1.lineColumn(), v2.lineColumn())
	}
	for name, l := range map[string]Layout{"v1": v1, "v2": v2} {
		var names []string
		l.Promoted(func(n, typ string) { names = append(names, n+" "+typ) })
		if len(names) != 1 || names[0] != "attributes.user VARCHAR" {
			t.Errorf("%s promoted columns: %v", name, names)
		}
	}
	// A file that has both columns is read as version 1.
	if LayoutOf(map[string]string{"raw": "VARCHAR", "rest": "VARCHAR"}).SchemaVersion() != SchemaV1 {
		t.Error("a file with raw is version 1")
	}
	if got := v1.WithSchema(SchemaV2); got.SchemaVersion() != SchemaV2 || got["attributes.user"] != "VARCHAR" || v1.SchemaVersion() != SchemaV1 {
		t.Errorf("WithSchema: %v", got)
	}
	if v2.WithSchema(SchemaV1).SchemaVersion() != SchemaV1 {
		t.Error("WithSchema back to version 1")
	}
}

// Free text and a filter on raw compile per row schema version; a
// clause that reads neither is the same text for both, and a promoted
// field still compiles per layout.
func TestSegmentWhere_PerSchemaVersion(t *testing.T) {
	v1, v2 := Layout{}, Layout(nil).WithSchema(SchemaV2)
	sqlFor := func(w *segmentWhere, l Layout) string {
		t.Helper()
		c, err := w.forLayout(l)
		if err != nil {
			t.Fatal(err)
		}
		return c.SQL
	}
	// A term of version 1, and of version 2 in a file Logpond may not
	// have written: the message was taken out of rest at message_at,
	// so a term found in rest has to be in one of its two parts, which
	// are text only where the offset is between two characters (#394).
	const at = "TRY_CAST(message_at AS INTEGER)"
	// test is the predicate on a column or a text, as a pattern or,
	// for a term too long for one, as a lowered contains.
	type form struct{ v1, v2 string }
	var forms []form
	for _, test := range []func(string) string{
		func(text string) string { return "regexp_matches(" + text + ", ?)" },
		func(text string) string { return "contains(LOWER(" + text + "), ?)" },
	} {
		forms = append(forms, form{
			v1: "(" + test("message") + " OR " + test("raw") + ")",
			v2: "(" + test("message") + " OR (" + test("rest") + " AND (" + at + " IS NULL OR " + at + " < 0 OR coalesce(" +
				test("try(decode(encode(rest)[1:"+at+"]))") + " OR " + test("try(decode(encode(rest)["+at+" + 1:]))") + ", true))))",
		})
	}
	// version2 is the version 1 clause a with each of its terms in
	// version 2's form, and how many terms that is.
	version2 := func(a string) (string, int) {
		terms := 0
		for _, f := range forms {
			terms += strings.Count(a, f.v1)
			a = strings.ReplaceAll(a, f.v1, f.v2)
		}
		return a, terms
	}
	level := Leaf{Field: "level", Op: OpEq, Value: "error"}
	for _, c := range []struct {
		name   string
		filter Node
		search string
		differ bool
	}{
		{"no body", level, "", false},
		{"search", nil, "refused", true},
		{"search and filter", level, "conn* refused", true},
		{"search leaf", Group{Op: OpOr, Children: []Node{level, Leaf{Op: OpSearch, Value: "refused"}}}, "", true},
		{"raw leaf", Leaf{Field: "raw", Op: OpContains, Value: "x"}, "", true},
		{"long term", nil, strings.Repeat("x", MaxSearchPositions+1), true},
	} {
		w, err := newSegmentWhere(c.filter, promote.Snapshot{}, nil, c.search)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		a, b := sqlFor(w, v1), sqlFor(w, v2)
		if (a != b) != c.differ {
			t.Errorf("%s: version 1 %q, version 2 %q", c.name, a, b)
		}
		if strings.Contains(strings.ReplaceAll(b, maskPrefix, ""), "raw") || strings.Contains(a, "rest") {
			t.Errorf("%s: a clause names the other version's column: %q, %q", c.name, a, b)
		}
		switch {
		case c.name == "raw leaf":
			// A filter on raw compares the line as sent, which version 2
			// has its statement's source answer from the message and
			// the rest (#394).
			if c2, _ := w.forLayout(v2); len(c2.mask) != 1 || b != quoteIdent(maskPrefix+c2.mask[0].id()) {
				t.Errorf("%s: version 2 does not leave the line to the source: %q, %+v", c.name, b, c2.mask)
			}
			if c1, _ := w.forLayout(v1); len(c1.mask) != 0 {
				t.Errorf("%s: version 1 has conditions for a source: %+v", c.name, c1.mask)
			}
			if w.reads(v2)[colMessage] == 0 || w.reads(v1)[colMessage] != 0 {
				t.Errorf("%s: reads %v, %v", c.name, w.reads(v1), w.reads(v2))
			}
		case c.differ:
			want, terms := version2(a)
			c1, _ := w.forLayout(v1)
			c2, _ := w.forLayout(v2)
			if terms == 0 || b != want {
				t.Errorf("%s: version 2's clause is not version 1's with each of its %d terms looked for in the two parts of rest:\n%s\n%s\nwant\n%s", c.name, terms, a, b, want)
			}
			// Four arguments a term in place of two.
			if len(c2.Args) != len(c1.Args)+2*terms {
				t.Errorf("%s: %d arguments for version 1 and %d for version 2, with %d terms", c.name, len(c1.Args), len(c2.Args), terms)
			}
		}
		if sqlFor(w, nil) != a {
			t.Errorf("%s: an open segment's clause is not version 1's", c.name)
		}
		if (w.reads(v1)[colRaw] > 0) != c.differ || (w.reads(v2)[colRaw] > 0) != c.differ {
			t.Errorf("%s: reads %v, %v", c.name, w.reads(v1), w.reads(v2))
		}
	}
	promoted := promote.NewSnapshot([]promote.Field{{Name: "attributes.user", Type: promote.TypeString}})
	w, err := newSegmentWhere(Leaf{Field: "attributes.user", Op: OpEq, Value: "u1", CaseSensitive: true}, promoted, nil, "refused")
	if err != nil {
		t.Fatal(err)
	}
	col := Layout{"attributes.user": "VARCHAR"}
	got := sqlFor(w, col.WithSchema(SchemaV2))
	if !strings.Contains(got, `"attributes.user"`) || !strings.Contains(got, "regexp_matches(rest") || strings.Contains(got, "raw") {
		t.Errorf("promoted column on version 2: %q", got)
	}
	if got := sqlFor(w, col); !strings.Contains(got, `"attributes.user"`) || !strings.Contains(got, "regexp_matches(raw") {
		t.Errorf("promoted column on version 1: %q", got)
	}
	if got := sqlFor(w, v2); strings.Contains(got, `"attributes.user"`) || !strings.Contains(got, "regexp_matches(rest") {
		t.Errorf("no promoted column on version 2: %q", got)
	}
}

// schema2File writes a small version 1 Parquet and its version 2
// rewrite, and returns both paths with the rows' lines.
func schema2File(t *testing.T, db *sql.DB) (v1, v2 string, lines []string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	v1, v2 = filepath.Join(dir, "v1.parquet"), filepath.Join(dir, "v2.parquet")
	msgs := []string{"héllo wörld", "quote \" and \\ slash", "", "not canonical", strings.Repeat("é", 2000)}
	var values []string
	for i, m := range msgs {
		enc := string(schema2Canonical(m))
		line := fmt.Sprintf(`{"ünï":%d,"msg":%s,"after":true}`, i, enc)
		if m == "not canonical" {
			line = `{"msg":"not\u0020canonical"}`
		}
		lines = append(lines, line)
		q := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
		values = append(values, fmt.Sprintf("(TIMESTAMPTZ '2026-05-12 13:00:0%d+00', 'api', 'info', %s, 'h', 'default', '{}'::JSON, %s)", i, q(m), q(line)))
	}
	stmt := `COPY (SELECT * FROM (VALUES ` + strings.Join(values, ", ") + `) t("timestamp", service, level, message, host, source, attributes, raw)) TO '` + v1 + `' (FORMAT PARQUET)`
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `COPY (SELECT * FROM read_parquet('`+v1+`')) TO '`+v2+`' (FORMAT PARQUET)`); err != nil {
		t.Fatal(err)
	}
	if n, err := schema2test.Rewrite(ctx, v2, schema2test.Split); err != nil || n != 3 {
		t.Fatalf("rewrite: %d split, %v", n, err)
	}
	return v1, v2, lines
}

// The footer of a version 2 file names its version, and sizes the line
// column under the key the need's read sets use.
func TestReadFooter_Schema2(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	v1, v2, _ := schema2File(t, conn.DB())
	f1, err := readFooter(ctx, conn.DB(), v1)
	if err != nil {
		t.Fatal(err)
	}
	f2, err := readFooter(ctx, conn.DB(), v2)
	if err != nil {
		t.Fatal(err)
	}
	if f1.layout.SchemaVersion() != SchemaV1 || f2.layout.SchemaVersion() != SchemaV2 {
		t.Fatalf("versions %d, %d", f1.layout.SchemaVersion(), f2.layout.SchemaVersion())
	}
	if f1.rows != 5 || f2.rows != 5 || f2.chunks[colRaw][0] <= 0 || f2.chunks[colMessage][0] <= 0 {
		t.Errorf("version 2 footer: rows %d, chunks %v", f2.rows, f2.chunks)
	}
	if f2.chunks[colRaw][0] >= f1.chunks[colRaw][0] {
		t.Errorf("rest's chunk (%d) is not smaller than raw's (%d)", f2.chunks[colRaw][0], f1.chunks[colRaw][0])
	}
	if f2.need(fetchReads()) <= needBase {
		t.Errorf("version 2 fetch need %d", f2.need(fetchReads()))
	}
}

// timeSumSQL on a stored row is TimeSum of its parts, also in a select
// list that cuts message and the line, and a version 2 whole-line
// row's sum is the version 1 row's.
func TestTimeSum_MatchesSQL(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	v1, v2, lines := schema2File(t, conn.DB())
	api := fetchCols{form: FormAPI, prefix: 5}
	sums := func(path string, l Layout) (out []string) {
		t.Helper()
		rows, err := conn.DB().QueryContext(ctx, "SELECT "+api.list(true, l)+", file_row_number FROM read_parquet('"+path+"', file_row_number=true) ORDER BY file_row_number")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if err := scanFetched(rows, "s", api, func(ev ResultEvent, pos int64) error {
			if !ev.mint.hasSum {
				t.Errorf("row %d: no sum", pos)
			}
			if ev.RawBytes != int64(len(lines[pos])) || !strings.HasPrefix(lines[pos], ev.Raw) {
				t.Errorf("row %d: line %q of %d bytes, want a prefix of %q", pos, ev.Raw, ev.RawBytes, lines[pos])
			}
			out = append(out, hex.EncodeToString(ev.mint.rawSum[:]))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	old := sums(v1, Layout{})
	got := sums(v2, Layout(nil).WithSchema(SchemaV2))
	msgs := []string{"héllo wörld", "quote \" and \\ slash", "", "not canonical", strings.Repeat("é", 2000)}
	for i, line := range lines {
		whole := TimeSum("", line, -1)
		if old[i] != hex.EncodeToString(whole[:]) {
			t.Errorf("row %d: version 1 sum %s, want the line's md5", i, old[i])
		}
		rest, at, ok := schema2test.SplitLine(line, msgs[i])
		want := TimeSum(msgs[i], rest, at)
		if got[i] != hex.EncodeToString(want[:]) {
			t.Errorf("row %d: version 2 sum %s, want %x", i, got[i], want)
		}
		if ok == (got[i] == old[i]) {
			t.Errorf("row %d: split %v, but its sum equal to the line's is %v", i, ok, got[i] == old[i])
		}
	}
}

func schema2Canonical(s string) []byte { return ingest.AppendCanonicalString(nil, s) }

// A stored message_at below 0, which only a file Logpond did not write
// can hold, is a whole-line row in SQL and in Go: the line is rest and
// the sum is its md5.
func TestTimeSum_NegativeOffset(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	path := filepath.Join(t.TempDir(), "foreign.parquet")
	line := `{"msg":"m","k":1}`
	stmt := `COPY (SELECT * FROM (VALUES (TIMESTAMPTZ '2026-05-12 13:00:00+00', 'api', 'info', 'm', 'h', 'default', '{}'::JSON, '` + line + `', -1, NULL::INTEGER))
		t("timestamp", service, level, message, host, source, attributes, rest, message_at, line_bytes)) TO '` + path + `' (FORMAT PARQUET)`
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	want := TimeSum("m", line, -1)
	for _, fc := range []fetchCols{{form: FormFull}, {form: FormAPI, prefix: 5}} {
		rows, err := conn.DB().QueryContext(ctx, "SELECT "+fc.list(true, Layout(nil).WithSchema(SchemaV2))+", file_row_number FROM read_parquet('"+path+"', file_row_number=true)")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		if err := scanFetched(rows, "s", fc, func(ev ResultEvent, _ int64) error {
			n++
			if !strings.HasPrefix(line, ev.Raw) || ev.Raw == "" || (fc.form == FormFull && ev.Raw != line) {
				t.Errorf("form %v: line %q", fc.form, ev.Raw)
			}
			if ev.mint.hasSum && ev.mint.rawSum != want {
				t.Errorf("form %v: sum %x, want %x", fc.form, ev.mint.rawSum, want)
			}
			if !ev.mint.hasSum && !ev.mint.rawWhole {
				t.Errorf("form %v: no sum and not a whole line", fc.form)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if n != 1 {
			t.Errorf("form %v: %d rows", fc.form, n)
		}
	}
}

// A statement is counted as one the function answers alone (maskNeed)
// only when its filter is conditions on raw and nothing else: free
// text and a filter on message lower a copy of their column, which
// need's two vectors are for, and a filter on any other column reads
// that column beside what maskNeed was measured on.
func TestSegmentWhere_MaskOnly(t *testing.T) {
	v1, v2 := Layout{}, Layout(nil).WithSchema(SchemaV2)
	raw := Leaf{Field: "raw", Op: OpContains, Value: "x"}
	level := Leaf{Field: "level", Op: OpEq, Value: "error"}
	and := func(n ...Node) Node { return Group{Op: OpAnd, Children: n} }
	for _, c := range []struct {
		name   string
		filter Node
		search string
		alone  bool
	}{
		{"raw", raw, "", true},
		{"raw twice", and(raw, Leaf{Field: "raw", Op: OpGte, Value: "a"}), "", true},
		{"the same condition twice", Group{Op: OpOr, Children: []Node{raw, raw}}, "", true},
		{"the same condition nested and negated", and(raw, Group{Op: OpOr, Not: true, Children: []Node{raw, and(raw, raw)}}), "", true},
		{"raw and a field", and(raw, level), "", false},
		{"raw and an attribute", and(raw, Leaf{Field: "attributes.k", Op: OpEq, Value: "v"}), "", false},
		{"raw and message", and(raw, Leaf{Field: "message", Op: OpContains, Value: "x"}), "", false},
		{"raw and free text", raw, "refused", false},
		{"raw and a search leaf", and(raw, Leaf{Op: OpSearch, Value: "refused"}), "", false},
		{"no raw", level, "", false},
		{"free text", nil, "refused", false},
	} {
		w, err := newSegmentWhere(c.filter, promote.Snapshot{}, nil, c.search)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := w.reads(v2)[colMaskOnly] != 0; got != c.alone {
			t.Errorf("%s: answered by the function alone %v, want %v: %v", c.name, got, c.alone, w.reads(v2))
		}
		if w.reads(v1)[colMaskOnly] != 0 {
			t.Errorf("%s: a version 1 file has no function: %v", c.name, w.reads(v1))
		}
	}
	// Leaves on one condition are one column of the function, and a
	// range that the clause compares with rest is none of them: with
	// one the statement keeps the older estimate.
	sealed := Layout{layoutSchemaKey: "2", layoutOwnKey: "1", layoutSplitFromKey: "50"}
	short := Leaf{Field: "raw", Op: OpGte, Value: "a"}
	for name, c := range map[string]struct {
		filter Node
		lines  int
		alone  bool
	}{
		"the same condition twice":          {and(raw, raw), 1, true},
		"twice beside a range on rest":      {and(raw, raw, short), 1, false},
		"a range on rest":                   {short, 0, false},
		"a range on rest twice beside raw":  {and(short, raw, short), 1, false},
		"two conditions, one of them twice": {and(raw, Leaf{Field: "raw", Op: OpContains, Value: "y"}, raw), 2, true},
	} {
		w, err := newSegmentWhere(c.filter, promote.Snapshot{}, nil, "")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		r := w.reads(sealed)
		if r[colLines] != c.lines || (r[colMaskOnly] != 0) != c.alone {
			t.Errorf("%s: %d columns of the function, alone %v; want %d and %v: %v", name, r[colLines], r[colMaskOnly] != 0, c.lines, c.alone, r)
		}
	}
	w, err := newSegmentWhere(raw, promote.Snapshot{}, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	alone := func() readSet { return w.reads(v2) }
	text := readSet{colMessage: readFilter, colRaw: readFilter}
	for name, c := range map[string]struct {
		r    readSet
		want bool
	}{
		"with a text filter":       {alone().union(text), false},
		"a text filter with it":    {readSet{colMessage: readFilter}.union(alone()), false},
		"with an attribute":        {alone().union(readSet{colAttributes: readJSON}), true},
		"with another of its kind": {alone().union(alone()), true},
		"with nothing":             {readSet(nil).union(alone()), true},
	} {
		if got := c.r[colMaskOnly] != 0; got != c.want {
			t.Errorf("%s: %v, want %v: %v", name, got, c.want, c.r)
		}
	}
	// It counts two pages of each column, rest's compressed page, the
	// margin and the function's own, and a statement with free text
	// beside keeps need's terms.
	f := (needFooter{colMessage: {20.711323, 4.309008}, colRaw: {10.742303, 2.251922}, "groups": {9, 2222}}).footer()
	f.layout, f.lineMax, f.restLast = Layout{layoutSchemaKey: "2"}, 9000, true
	if got, want := f.need(alone()), 2*(int64(32<<20)+16<<20)+4<<20+maskMargin+f.rebuilt(alone()); got != want {
		t.Errorf("the function alone on the 8KB hour: %d, want %d", got, want)
	}
	if got := f.need(alone()); got+1<<20 > limits.DeriveSealedReads(1024) {
		t.Errorf("the 8KB hour needs %d, more than the default pool has beside a footer of 1MiB", got)
	}
	// A file that stores rest first is counted the larger compressed
	// page.
	f.restLast = false
	if got, want := f.need(alone()), 2*(int64(32<<20)+16<<20)+8<<20+maskMargin+f.rebuilt(alone()); got != want {
		t.Errorf("the function alone on a file in another order: %d, want %d", got, want)
	}
	f.restLast = true
	if with, without := f.need(alone().union(text)), f.need(alone()); with <= without || with != f.need(text.lines(1)) {
		t.Errorf("with a text filter: %d, and %d alone", with, without)
	}
}

// maskNeed against what was measured on bench-a (s-2vcpu-4gb, DuckDB
// 1.5.6, 2026-12-31): for each hour the largest chunks of its footer,
// the smallest memory_limit that answered a count with a filter on raw
// that reads every line, and what the process took over what it held
// idle for one such count in a pool of what it is charged, with one
// condition and with 200. The need is at least both: a count charged
// less is let in and then runs out of memory, or takes more than it
// was granted.
func TestMaskNeed_Measured(t *testing.T) {
	const mib = 1 << 20
	for _, c := range []struct {
		name                string
		message, rest       [2]int64
		groups              int
		rows                int64
		line                int64
		limit               int64
		process, process200 int64
	}{
		{"mixed 4KB", [2]int64{13083131, 2726026}, [2]int64{7038800, 1481305}, 38, 100000, 5000, 53334016, 54 * mib, 67 * mib},
		{"mixed 8KB", [2]int64{20711323, 4309008}, [2]int64{10742303, 2251922}, 9, 20000, 9000, 105558016, 75 * mib, 88 * mib},
		{"mixed 16KB", [2]int64{37348283, 7764634}, [2]int64{19034814, 3979594}, 10, 20000, 17000, 206872576, 124 * mib, 138 * mib},
		{"8KB that does not compress", [2]int64{20711323, 13541049}, [2]int64{10742341, 6885007}, 9, 20000, 9000, 109735936, 78 * mib, 93 * mib},
		{"16KB that does not compress", [2]int64{37610491, 24590143}, [2]int64{19158830, 12476015}, 5, 10000, 17000, 219406336, 130 * mib, 145 * mib},
		{"messages of 4MB", [2]int64{78979541, 16404424}, [2]int64{36224012, 7557655}, 15, 30000, 4700000, 411590656, 251 * mib, 259 * mib},
		{"8KB whole lines", [2]int64{}, [2]int64{21398183, 4475826}, 9, 20000, 0, 76312576, 57 * mib, 71 * mib},
	} {
		f := &footer{chunks: map[string][2]int64{colRaw: c.rest}, rowGroups: c.groups, rows: c.rows, lineMax: c.line, restLast: true, layout: Layout{layoutSchemaKey: "2"}}
		r := readSet{colRaw: readFilter, colLines: 1, colMaskOnly: 1}
		if c.message[0] > 0 {
			f.chunks[colMessage] = c.message
			r[colMessage] = readFilter
		} else {
			f.splitNone = true
		}
		if n := f.need(r); n < c.limit || n < c.process {
			t.Errorf("%s: a need of %d, where DuckDB needed up to %d and the process took %d", c.name, n, c.limit, c.process)
		}
		r[colLines] = 200
		if n := f.need(r); n < c.limit || n < c.process200 {
			t.Errorf("%s, 200 conditions: a need of %d, where DuckDB needed up to %d and the process took %d", c.name, n, c.limit, c.process200)
		}
	}
}

// A message or rest that is cast as it is read is a copy of its own,
// which maskNeed was not measured with: a statement that reads it is
// charged by the older estimate, and one that does not is not.
func TestMaskNeed_CastColumns(t *testing.T) {
	whole := readSet{}.add(colRaw, readFilter)
	whole[colLines], whole[colMaskOnly] = 1, 1
	split := readSet{}.add(colRaw, readFilter).add(colMessage, readFilter)
	split[colLines], split[colMaskOnly] = 1, 1
	older := func(r readSet) readSet {
		o := readSet{}
		for c, k := range r {
			if c != colMaskOnly {
				o[c] = k
			}
		}
		return o
	}
	for _, c := range []struct {
		cast                    string
		wholeOlder, splitsOlder bool
	}{{colRest, true, true}, {colMessage, false, true}, {"host", false, false}} {
		f := &footer{chunks: map[string][2]int64{colRaw: {10 << 20, 1 << 20}, colMessage: {10 << 20, 1 << 20}}, rowGroups: 1, rows: 2048, lineMax: 6000,
			casts: []string{castText(`"`+c.cast+`"`, "BLOB") + ` AS "` + c.cast + `"`}}
		for r, want := range map[*readSet]bool{&whole: c.wholeOlder, &split: c.splitsOlder} {
			if got := f.need(*r) == f.need(older(*r)); got != want {
				t.Errorf("%s cast, reads %v: charged by the older estimate %v, want %v", c.cast, *r, got, want)
			}
		}
	}
}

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
		if strings.Contains(b, "raw") || strings.Contains(a, "rest") {
			t.Errorf("%s: a clause names the other version's column: %q, %q", c.name, a, b)
		}
		if c.differ && strings.ReplaceAll(b, "rest", "raw") != a {
			t.Errorf("%s: the clauses differ by more than the column: %q, %q", c.name, a, b)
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

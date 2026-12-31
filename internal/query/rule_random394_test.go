package query_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

const randomRows394 = 20

// random394 are families of columns that DuckDB renames, or whose name or
// nested leaf's path can be taken for another's: the leaf of the column
// attributes."a that reads attributes."a, b".x_1. %s is the value.
var random394 = [][]struct{ name, value string }{
	{
		{"attributes.x", "%s"}, {"attributes.x", "%s"}, {"attributes.X", "%s"}, {"attributes.x_1", "%s"}, {"attributes.X_1", "%s"},
		{"attributes.x_1_1", "%s"}, {"attributes.x_2", "%s"},
		{"attributes.x", "{'q': %s, 'r': [%[1]s]}"}, {"attributes.X", "MAP {'k': %s}"}, {"attributes.x_1", "[%s]"}, {"attributes.x_1_1", "{'q': %s}"},
	},
	{
		{`attributes."a, b"`, "%s"}, {`attributes."a, b"`, "%s"}, {`attributes."A, b"`, "%s"}, {`attributes."a, b, c"`, "%s"}, {`attributes."a.b"`, "%s"},
		{`attributes."a`, `{'b"': %s}`}, {`attributes."A`, `{'b"': %s}`}, {`attributes."a`, `{'b': {'c"': %s}}`}, {`attributes."a, b"`, "[%s]"},
	},
	{
		{`attributes."a, b".x`, "%s"}, {`attributes."a, b".x`, "%s"}, {`attributes."a, b".X`, "%s"}, {`attributes."a, b".x_1`, "%s"},
		{`attributes."a`, `{'b".x_1': %s}`}, {`attributes."a`, `{'b".x_1': %s}`}, {`attributes."a`, `{'b".x': %s}`},
	},
	{
		{"service", "%s"}, {"SERVICE", "%s"}, {"service_1", "%s"}, {"host", "%s"}, {"Host", "%s"}, {"level", "%s"}, {"source", "%s"},
		{"service", "{'q': %s}"}, {"attributes.x", "%s"}, {"attributes.X", "%s"},
	},
}

// randomFile394 writes the file at src with a few more columns before
// and after its own, each with a value of its own in every row, and moved
// to hour 8.
func randomFile394(t *testing.T, r *rand.Rand, src string, file int) string {
	t.Helper()
	names := map[string]string{}
	var before, after []string
	family := random394[file%len(random394)]
	for i := range 2 + r.IntN(5) {
		value := fmt.Sprintf("'v%d'", i)
		if r.IntN(6) == 0 {
			value = "NULL::VARCHAR"
		}
		c := family[r.IntN(len(family))]
		as := fmt.Sprintf("c%d", i)
		value, names[as] = fmt.Sprintf(c.value, value), c.name
		if r.IntN(2) == 0 {
			before = append(before, value+" AS "+as)
		} else {
			after = append(after, value+" AS "+as)
		}
	}
	columns := append(append(before, "* REPLACE ("+moved394(8)+")"), after...)
	return named394(t, src, strings.Join(columns, ", "), names)
}

// describe394 is the columns DuckDB gives for the file at path.
func describe394(t *testing.T, db *duckdb.Connection, path, options string) []query.FileColumn {
	t.Helper()
	rows, err := db.DB().Query("SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('" + path + "'" + options + "))")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []query.FileColumn
	for rows.Next() {
		var c query.FileColumn
		if err := rows.Scan(&c.Name, &c.Type); err != nil {
			t.Fatal(err)
		}
		out = append(out, c)
	}
	return out
}

// ownStats394 checks the statistics kept for the file at path against
// what DuckDB reads by each column's name, and gives the promoted and
// core columns that have a string: their value, or "" for NULL.
func ownStats394(t *testing.T, db *duckdb.Connection, path string, columns []query.FileColumn) map[string]string {
	t.Helper()
	fs, err := query.ReadFileStats(t.Context(), db.DB(), path, columns)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, c := range columns {
		core := slices.Contains([]string{"service", "host", "level", "source"}, c.Name)
		if !core && !strings.HasPrefix(c.Name, query.AttributePrefix) {
			continue
		}
		cs, has := fs.Columns[c.Name]
		if want := c.Type == "VARCHAR"; has && cs.StatsOK != want || !has && want {
			t.Errorf("%s %s: has statistics %v", c.Name, c.Type, has)
		}
		if c.Type != "VARCHAR" {
			continue
		}
		var lo, hi string
		var nulls int64
		q := `"` + strings.ReplaceAll(c.Name, `"`, `""`) + `"`
		if err := db.DB().QueryRow("SELECT coalesce(min("+q+"), ''), coalesce(max("+q+"), ''), count(*) - count("+q+") FROM read_parquet('"+path+"')").Scan(&lo, &hi, &nulls); err != nil {
			t.Fatal(err)
		}
		if cs.MinStr != lo || cs.MaxStr != hi || cs.Nulls != nulls || !cs.StatsOK {
			t.Errorf("%s: statistics %q to %q with %d NULL, and the column has %q to %q with %d", c.Name, cs.MinStr, cs.MaxStr, cs.Nulls, lo, hi, nulls)
		}
		out[c.Name] = hi
	}
	return out
}

// Files with columns that DuckDB renames and nested ones whose leaves
// read as other columns: every filter gives the same rows with file
// skipping on and off, and logpond read gives them too (#394 review).
func TestRuleRandom394(t *testing.T) {
	e := maskEnv394(t)
	seg, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(t.TempDir(), "src.parquet")
	split394Exec(t, fmt.Sprintf("COPY (SELECT * FROM read_parquet('%s') LIMIT %d) TO '%s' (FORMAT PARQUET)", seg.LocalPath.String, randomRows394, src))
	db, err := duckdb.Open(e.ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r := rand.New(rand.NewPCG(394, 422))
	filters, out, reads := 0, 0, 0
	for n := range 48 {
		path := randomFile394(t, r, src, n)
		columns := describe394(t, db, path, "")
		values := ownStats394(t, db, path, columns)
		var spelled, fields []string
		for _, c := range columns {
			spelled = append(spelled, c.Name)
		}
		var promoted []promote.Field
		for _, name := range slices.Sorted(func(yield func(string) bool) {
			for name := range values {
				if !yield(name) {
					return
				}
			}
		}) {
			if strings.HasPrefix(name, query.AttributePrefix) {
				if c, err := promote.CanonicalName(name); err != nil || c != name {
					continue
				}
				promoted = append(promoted, promote.Field{Name: name, Type: promote.TypeString})
			}
			fields = append(fields, name)
		}
		e.exec.SetPromoted(promote.NewSet(promoted))
		id := insert394(t, e, 8, randomRows394, path, false)
		count := func(l query.Leaf, on bool) int64 {
			defer query.SetRuleSkipsForTest(on)()
			req := sealedReq(t, "", hm(8, 0), hm(8, 59))
			req.Filter = l
			n, _, _, _, err := e.exec.Count(e.ctx, req, 0)
			if err != nil {
				t.Fatalf("file %d, %v, %v: %v", n, spelled, l, err)
			}
			return n
		}
		for _, f := range fields {
			for _, l := range []query.Leaf{
				{Field: f, Op: query.OpEq, Value: values[f], CaseSensitive: true},
				{Field: f, Op: query.OpEq, Value: fmt.Sprintf("v%d", r.IntN(7)), CaseSensitive: true},
				{Field: f, Op: query.OpNeq, Value: values[f], CaseSensitive: true},
				{Field: f, Op: query.OpExists},
			} {
				filters++
				skipped, _, err := e.exec.RuledOutForTest(e.ctx, id, l)
				if err != nil {
					t.Fatal(err)
				}
				if !skipped {
					// Read the same way with skipping on and off.
					continue
				}
				out++
				if on, off := count(l, true), count(l, false); on != off {
					t.Errorf("file %d, %v: %s %s %v: %d rows with skipping, %d without", n, spelled, f, l.Op, l.Value, on, off)
				}
			}
		}
		// One field's own value through the other statements, and
		// through logpond read, which takes a while to open.
		if f := fields[r.IntN(len(fields))]; n%8 < 4 && values[f] != "" {
			l := query.Leaf{Field: f, Op: query.OpEq, Value: values[f], CaseSensitive: true}
			want := count(l, false)
			for kind, got := range answers394(t, e, 8, l) {
				if got != fmt.Sprint(want) {
					t.Errorf("file %d, %v: %s of %s: %s rows, want %d", n, spelled, kind, f, got, want)
				}
			}
			// It refuses a file whose first service or host is nested or
			// spelled another way.
			if !slices.ContainsFunc([]string{"service", "host", "level", "source"}, func(c string) bool {
				return !slices.Contains(columns, query.FileColumn{Name: c, Type: "VARCHAR"})
			}) {
				reads++
				read394(t, path, f, values[f], want)
			}
		}
		if err := e.cat.DeleteSegment(e.ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("%d filters, %d ruled their file out; %d files given to logpond read", filters, out, reads)
	if out < 100 || reads < 10 {
		t.Error("the files test too little")
	}
}

// read394 checks that logpond read finds want rows with field at value.
func read394(t *testing.T, path, field, value string, want int64) {
	t.Helper()
	q := field + ":" + value
	if p, ok := strings.CutPrefix(field, query.AttributePrefix); ok {
		q = "@" + p + ":" + value
	}
	r, err := reader.Open(context.Background(), reader.Options{Paths: []string{path}, Query: q})
	if err != nil {
		t.Errorf("logpond read %s: %v", q, err)
		return
	}
	defer r.Close()
	if n, err := r.Each(context.Background(), reader.AllColumns, 0, func(query.ResultEvent) error { return nil }); err != nil || int64(n) != want {
		t.Errorf("logpond read %s: %d rows, want %d: %v", q, n, want, err)
	}
}

// leafColumns goes by position. This is what it takes from DuckDB: the
// names in the file's order with every option Logpond reads with, and
// what those add after them.
func TestLeafColumns394_DuckDBsOrder(t *testing.T) {
	db, err := duckdb.Open(t.Context(), "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	src := dir + "/src.parquet"
	split394Exec(t, "COPY (SELECT 1 AS a, 'own' AS service) TO '"+src+"' (FORMAT PARQUET)")
	path := named394(t, src, `{'q': 'no'} AS c0, 'v1' AS c1, 'v2' AS c2, * EXCLUDE (service), []::VARCHAR[] AS c3, NULL::VARCHAR AS c4, MAP {'k': 'no'} AS c5, 'v6' AS c6, NULL AS c7, service, 'v8' AS c8`, map[string]string{
		"c0": "attributes.x", "c1": "attributes.X", "c2": "attributes.x", "c3": "attributes.x_1", "c4": "attributes.x_1", "c5": "attributes.y", "c6": "attributes.Y", "c7": "attributes.z", "c8": "service"})
	names := func(columns []query.FileColumn) (out []string) {
		for _, c := range columns {
			out = append(out, c.Name)
		}
		return out
	}
	want := []string{"attributes.x", "attributes.X_1", "attributes.x_2", "a", "attributes.x_1_1", "attributes.x_1_2", "attributes.y", "attributes.Y_1", "attributes.z", "service", "service_1"}
	hive := dir + "/zone=eu/file.parquet"
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(hive), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hive, b, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		path, options string
		added         []string
	}{
		{path, "", nil},
		{path, ", hive_partitioning = false", nil},
		{path, ", file_row_number = true", []string{"file_row_number"}},
		{path, ", hive_partitioning=false, filename='lp_file', file_row_number=true", []string{"file_row_number", "lp_file"}},
		{hive, "", []string{"zone"}},
		{hive, ", file_row_number = true", []string{"file_row_number", "zone"}},
	} {
		columns := describe394(t, db, c.path, c.options)
		if got := names(columns); !slices.Equal(got, append(slices.Clone(want), c.added...)) {
			t.Errorf("read_parquet%s: columns %q, want %q and %q", c.options, got, want, c.added)
		}
		if c.options == "" {
			got := ownStats394(t, db, c.path, columns)
			for name, v := range map[string]string{"attributes.X_1": "v1", "attributes.x_2": "v2", "attributes.x_1_2": "", "attributes.Y_1": "v6", "service": "own"} {
				if got[name] != v {
					t.Errorf("%s is %q, want %q", name, got[name], v)
				}
			}
		}
	}
	// Columns that are not the file's say nothing.
	columns := describe394(t, db, path, "")
	for what, wrong := range map[string][]query.FileColumn{
		"one too few":   columns[:len(columns)-2],
		"another order": append([]query.FileColumn{columns[1], columns[0]}, columns[2:]...),
	} {
		if fs, err := query.ReadFileStats(t.Context(), db.DB(), path, wrong); err != nil || len(fs.Columns) != 0 {
			t.Errorf("%s: statistics of %d columns: %v", what, len(fs.Columns), err)
		}
	}
	// A nested column that holds nothing has no leaf, and the metadata
	// gives the leaves after it the type of the one before.
	split394Exec(t, "COPY (SELECT 'a' AS a, 's' AS service) TO '"+src+"' (FORMAT PARQUET)")
	empty := named394(t, src, `{'q': 'no'} AS "attributes.x", 'v' AS "attributes.X_1", *`, nil)
	footer394(t, empty, func(m *metadata.FileMetaData) {
		none := int32(0)
		m.FileMetaData.Schema[1].NumChildren = &none
		m.FileMetaData.Schema = slices.Delete(m.FileMetaData.Schema, 2, 3)
		for _, rg := range m.RowGroups {
			rg.Columns = slices.Delete(rg.Columns, 0, 1)
		}
	})
	if fs, err := query.ReadFileStats(t.Context(), db.DB(), empty, []query.FileColumn{{Name: "attributes.x", Type: "STRUCT()"}, {Name: "attributes.X_1", Type: "VARCHAR"}, {Name: "a", Type: "VARCHAR"}, {Name: "service", Type: "VARCHAR"}}); err == nil && len(fs.Columns) != 0 {
		t.Errorf("an empty nested column: statistics %v", fs.Columns)
	} else {
		t.Log(err)
	}
}

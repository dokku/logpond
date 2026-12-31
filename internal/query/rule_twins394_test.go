package query_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/reader"
)

// named394 writes the columns of the file at src to a new file, then
// gives the top-level columns in names their name there, which DuckDB
// would not write twice.
func named394(t *testing.T, src, columns string, names map[string]string) string {
	t.Helper()
	path := copy394(t, src, columns)
	footer394(t, path, func(m *metadata.FileMetaData) {
		for _, f := range m.FileMetaData.Schema {
			if n, ok := names[f.Name]; ok {
				f.Name = n
			}
		}
		for _, rg := range m.RowGroups {
			for _, c := range rg.Columns {
				if n, ok := names[c.MetaData.PathInSchema[0]]; ok {
					c.MetaData.PathInSchema[0] = n
				}
			}
		}
	})
	return path
}

// An import's footer names a column's leaves by their path, which can be
// the name of another column: a nested column's leaf that of a promoted
// field with a comma in its key, or a column's own name that DuckDB gave
// to an earlier one. A filter on the field was answered from the other's
// statistics, and an hour of matching rows was skipped without a warning
// (#394 review). A leaf's place in the file tells its column, so each
// column has its own statistics, and a nested one none.
func TestRuleTwins394(t *testing.T) {
	e := maskEnv394(t)
	src, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	const comma, suffix = `attributes."a, b"`, "attributes.x_1"
	e.exec.SetPromoted(promote.NewSet([]promote.Field{{Name: comma, Type: promote.TypeString}, {Name: suffix, Type: promote.TypeString}, {Name: comma + ".x_1", Type: promote.TypeString}}))
	const (
		own    = `'yes' AS "attributes.""a, b"""`
		nested = `{'b"': 'no'} AS "attributes.""a"`
		null   = `{'b"': NULL::VARCHAR} AS "attributes.""a"`
	)
	eq := func(field, v string) query.Leaf {
		return query.Leaf{Field: field, Op: query.OpEq, Value: v, CaseSensitive: true}
	}
	exists := func(field string) query.Leaf { return query.Leaf{Field: field, Op: query.OpExists} }
	early, late := "TIMESTAMPTZ '1990-01-01 00:00:00+00'", `"timestamp" + INTERVAL (-2) HOUR`
	for _, c := range []struct {
		name, columns string
		names         map[string]string
		filter        query.Leaf
		// q is the filter for logpond read, empty for none.
		q string
		// rows are the filter's, and skipped is whether the statistics
		// may rule the file out.
		rows    int64
		skipped bool
	}{
		{"one column, a match", own, nil, eq(comma, "yes"), `@"a, b":yes`, 600, false},
		{"one column, no match", own, nil, eq(comma, "zzz"), `@"a, b":zzz`, 0, true},
		{"a nested column before", nested + ", " + own, nil, eq(comma, "yes"), `@"a, b":yes`, 600, false},
		{"a nested column after", own + ", " + nested, nil, eq(comma, "yes"), `@"a, b":yes`, 600, false},
		{"a nested column of NULLs before", null + ", " + own, nil, exists(comma), "", 600, false},
		{"a nested column of NULLs, and a nested promoted one", `* EXCLUDE (attributes), '{"a, b":"yes"}'::VARCHAR AS attributes, ` + null + `, {'z': 'yes'} AS "attributes.""a, b"""`, nil, exists(comma), "", 600, false},
		{"a nested column before, another field", nested + ", " + own + `, 'k' AS "attributes.x_1"`, nil, eq(suffix, "zzz"), "", 0, true},
		// The nested leaf has the name that DuckDB makes up for the second
		// column.
		{"X, x, and a nested leaf that reads x_1", `{'b".x_1': 'no'} AS "attributes.""a", 'a' AS one, 'yes' AS two`, map[string]string{"one": comma + ".X", "two": comma + ".x"}, eq(comma+".x_1", "yes"), `@"a, b".x_1:yes`, 600, false},
		{"x and x_1", `'yes' AS "attributes.x", 'k' AS "attributes.x_1"`, nil, eq(suffix, "zzz"), "", 0, true},
		{"a nested x, x_1 and a nested x_1_1", `{'q': 1, 'r': 2} AS "attributes.x", 'k' AS "attributes.x_1", {'q': 1, 'r': 2} AS "attributes.x_1_1"`, nil, eq(suffix, "zzz"), "", 0, true},
		{"X, x_1 and x", `'a' AS one, 'yes' AS two, 'no' AS three`, map[string]string{"one": "attributes.X", "two": suffix, "three": "attributes.x"}, eq(suffix, "yes"), "", 600, false},
		{"X, x, x_1 and x_1_1", `'a' AS one, 'yes' AS two, 'no' AS three, 'no' AS four`, map[string]string{"one": "attributes.X", "two": "attributes.x", "three": suffix, "four": "attributes.x_1_1"}, eq(suffix, "yes"), "", 600, false},
		// DuckDB calls the second attributes.x_1, and the third something
		// else.
		{"X, x and x_1", `'a' AS one, 'yes' AS two, 'no' AS three`, map[string]string{"one": "attributes.X", "two": "attributes.x", "three": suffix}, eq(suffix, "yes"), "", 600, false},
		{"x, x and x_1", `'a' AS one, 'yes' AS two, 'no' AS three`, map[string]string{"one": "attributes.x", "two": "attributes.x", "three": suffix}, eq(suffix, "yes"), "", 600, false},
		{"a nested X, x and x_1", `{'q': 1} AS one, 'yes' AS two, 'no' AS three`, map[string]string{"one": "attributes.X", "two": "attributes.x", "three": suffix}, eq(suffix, "yes"), "", 600, false},
		{"service twice", "* EXCLUDE (service), 'yes' AS one, 'no' AS two", map[string]string{"one": "service", "two": "service"}, eq("service", "yes"), "service:yes", 600, false},
		{"service and SERVICE", "* EXCLUDE (service), 'yes' AS one, 'no' AS two", map[string]string{"one": "service", "two": "SERVICE"}, eq("service", "yes"), "service:yes", 600, false},
		{"SERVICE and service", "* EXCLUDE (service), 'yes' AS one, 'no' AS two", map[string]string{"one": "SERVICE", "two": "service"}, eq("service", "yes"), "", 600, false},
		{"level twice, the second NULL", "* EXCLUDE (level), 'warn' AS one, NULL::VARCHAR AS two", map[string]string{"one": "level", "two": "level"}, eq("level", "warn"), "level:warn", 600, false},
		{"host and a nested host", "* EXCLUDE (host), 'yes' AS one, {'q': 'no'} AS two", map[string]string{"one": "host", "two": "host"}, eq("host", "yes"), "host:yes", 600, false},
		{"timestamp twice", "TIME, " + late + " AS one, " + early + " AS two", map[string]string{"one": "timestamp", "two": "timestamp"}, query.Leaf{Field: "timestamp", Op: query.OpGte, Value: "2026-05-12T08:00:00Z"}, "", 600, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			columns := c.columns
			switch {
			case strings.HasPrefix(columns, "TIME, "):
				columns = `* EXCLUDE ("timestamp"), ` + strings.TrimPrefix(columns, "TIME, ")
			case strings.HasPrefix(columns, "* EXCLUDE"):
				columns = strings.Replace(columns, "), ", ") REPLACE ("+moved394(8)+"), ", 1)
			default:
				columns = "* REPLACE (" + moved394(8) + "), " + columns
			}
			path := named394(t, src.LocalPath.String, columns, c.names)
			id := insert394(t, e, 8, 600, path, true)
			defer func() {
				if err := e.cat.DeleteSegment(e.ctx, id); err != nil {
					t.Fatal(err)
				}
			}()
			out, has, err := e.exec.RuledOutForTest(e.ctx, id, c.filter)
			if err != nil || out != c.skipped {
				t.Errorf("ruled out %v, want %v: %v", out, c.skipped, err)
			}
			if own := !strings.Contains(c.name, "a nested promoted one"); strings.HasPrefix(c.filter.Field, query.AttributePrefix) && has != own {
				t.Errorf("has statistics of %s: %v, want %v", c.filter.Field, has, own)
			}
			want := map[string]string{"count": fmt.Sprint(c.rows), "histogram": fmt.Sprint(c.rows), "page": fmt.Sprint(min(c.rows, 50)), "export": fmt.Sprint(min(c.rows, 50))}
			for _, on := range []bool{true, false} {
				restore := query.SetRuleSkipsForTest(on)
				for kind, got := range answers394(t, e, 8, c.filter) {
					if got != want[kind] {
						t.Errorf("%s with skips %v: %s rows, want %s", kind, on, got, want[kind])
					}
				}
				restore()
			}
			if c.q == "" {
				return
			}
			r, err := reader.Open(context.Background(), reader.Options{Paths: []string{path}, Query: c.q})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if n, err := r.Each(context.Background(), reader.AllColumns, 0, func(query.ResultEvent) error { return nil }); err != nil || int64(n) != c.rows {
				t.Errorf("logpond read %s: %d rows, want %d: %v", c.q, n, c.rows, err)
			}
		})
	}
}

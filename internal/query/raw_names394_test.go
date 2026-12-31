package query_test

import (
	"maps"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// twice394 writes hour 10's file, moved to hour to, with two columns of
// one name: the first is the file's own, which a statement reads by the
// name, as DuckDB renames the later one, and the second holds other. The first is
// spelled first and the second second. Without other there is one column.
func twice394(t *testing.T, src string, to int, column, other, first, second string) string {
	t.Helper()
	columns, real := "* EXCLUDE ("+column+")", column
	if column == "timestamp" {
		real = strings.TrimSuffix(moved394(to), ` AS "timestamp"`)
	} else {
		columns += " REPLACE (" + moved394(to) + ")"
	}
	columns += ", " + real + " AS first394"
	if other != "" {
		columns += ", " + other + " AS second394"
	}
	path := copy394(t, src, columns)
	footer394(t, path, func(m *metadata.FileMetaData) {
		names := map[string]string{"first394": first, "second394": second}
		for _, f := range m.FileMetaData.Schema {
			if n, ok := names[f.Name]; ok {
				f.Name = n
			}
		}
		for _, rg := range m.RowGroups {
			for _, c := range rg.Columns {
				if n, ok := names[c.MetaData.PathInSchema[0]]; ok {
					if column == "line_bytes" && c.MetaData.PathInSchema[0] == "first394" {
						// Statistics are optional.
						c.MetaData.Statistics = nil
					}
					c.MetaData.PathInSchema[0] = n
				}
			}
		}
	})
	return path
}

// An import may hold a further column whose name is that of one Logpond
// reads, in another case or the same one. What its footer says is not the
// column's: a line_bytes of ones without statistics of the real one held
// every line to a byte, and searches left the hour out as damaged for an
// hour (#394 review). For each column that readFooter looks up in any
// case, every request gives the hour's rows, no file is taken for one of
// whole lines that is not, and none is charged less than the file without
// the further column.
func TestRawForeign394_ColumnsOfOneName(t *testing.T) {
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
	filters := map[string]query.Node{
		"contains": query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"},
		"eq":       query.Leaf{Field: "raw", Op: query.OpEq, Value: maskLine394(1), CaseSensitive: true},
	}
	want := map[string]map[string]string{}
	for name, filter := range filters {
		want[name] = answers394(t, e, 10, filter)
	}
	recs := recordStmts(t)
	charge := func(h int, what string) int64 {
		t.Helper()
		recs.take()
		for name, filter := range filters {
			if got := answers394(t, e, h, filter); !maps.Equal(got, want[name]) {
				t.Errorf("%s, %s: %v, and %v on the hour Logpond sealed", what, name, got, want[name])
			}
		}
		most := int64(0)
		for _, r := range recs.take() {
			most = max(most, r.Need)
		}
		return most
	}
	need := func(path string) int64 {
		t.Helper()
		n, _, err := query.SealedNeed(e.ctx, db.DB(), path)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	const whole = "CASE WHEN message_at IS NULL THEN rest ELSE left(rest, message_at) || to_json(message)::VARCHAR || substr(rest, message_at + 1) END"
	for _, c := range []struct{ column, other string }{
		{"line_bytes", "1::INTEGER"},
		{"message_at", "NULL::INTEGER"},
		{"message", "''"},
		{"rest", "'{}'"},
		{"attributes", "'{}'"},
		{"timestamp", "TIMESTAMPTZ '1970-01-02 00:00:00+00'"},
	} {
		upper := strings.ToUpper(c.column)
		alone := twice394(t, src.LocalPath.String, 0, c.column, "", c.column, "")
		e = maskEnv394(t)
		insert394(t, e, 0, 600, alone, true)
		least, leastNeed := charge(0, c.column+" alone"), need(alone)
		for i, names := range [][2]string{{c.column, upper}, {upper, c.column}, {c.column, c.column}} {
			what := names[0] + " and then " + names[1]
			path := twice394(t, src.LocalPath.String, 1+i, c.column, c.other, names[0], names[1])
			id := insert394(t, e, 1+i, 600, path, true)
			if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed {
				t.Errorf("%s: split rows read as whole lines %v: %v", what, claimed, err)
			}
			if got := charge(1+i, what); got < least {
				t.Errorf("%s: charged %d, and %d without the further column", what, got, least)
			}
			if got := need(path); got < leastNeed {
				t.Errorf("%s: logpond read needs %d, and %d without the further column", what, got, leastNeed)
			}
		}
		if c.column == "message_at" {
			// The other way round: a further column with offsets takes
			// nothing from a file of whole lines.
			for i, names := range [][2]string{{c.column, upper}, {upper, c.column}, {c.column, c.column}} {
				path := t.TempDir() + "/whole.parquet"
				split394Exec(t, "COPY (SELECT * REPLACE ("+whole+" AS rest, NULL::INTEGER AS message_at, NULL::INTEGER AS line_bytes) FROM read_parquet('"+src.LocalPath.String+"')) TO '"+path+"' (FORMAT PARQUET)")
				path = twice394(t, path, 4+i, c.column, "7::INTEGER", names[0], names[1])
				id := insert394(t, e, 4+i, 600, path, true)
				if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || !claimed {
					t.Errorf("%s and then %s with offsets: whole lines read as such %v: %v", names[0], names[1], claimed, err)
				}
				charge(4+i, names[0]+" and then "+names[1]+" with offsets")
			}
		}
	}
}

package reader_test

import (
	"context"
	"encoding/csv"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// csvAttributeCells writes path's events matching q as csv and returns
// the attribute cells of every record, the header included.
func csvAttributeCells(t *testing.T, path, q string) [][]string {
	t.Helper()
	out := writeOutput(t, []string{path}, q, "csv", 0)
	recs, err := csv.NewReader(strings.NewReader(out)).ReadAll()
	if err != nil {
		t.Fatalf("csv: %v\n%s", err, out)
	}
	for i, rec := range recs {
		recs[i] = rec[6:]
	}
	return recs
}

// #384: the csv format keeps both values of an event that holds a key
// with a dot and the same path nested, in columns named in the quoted
// path form. The other columns keep their names and order, and events
// that hold one of the two fill that path's column.
func TestWrite384_CSVCollidingAttributeColumns(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	path := filepath.Join(t.TempDir(), "collide.parquet")
	attrs := `CASE row_number() OVER (ORDER BY "timestamp")
		WHEN 1 THEN '{"a.b":1,"a":{"b":2},"a.a":"x","a.c":"y"}'
		WHEN 2 THEN '{"a.b":3}'
		ELSE '{"a":{"b":4},"label":{"com.dokku.app-name":"web"}}' END`
	stmt := fmt.Sprintf(`COPY (SELECT * REPLACE (CAST(%s AS JSON) AS attributes) FROM (SELECT * FROM read_parquet('%s') ORDER BY "timestamp" LIMIT 3) ORDER BY "timestamp") TO '%s' (FORMAT PARQUET)`, attrs, f.paths[12], path)
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"attributes.a.a", `attributes."a.b"`, "attributes.a.b", "attributes.a.c", "attributes.label.com.dokku.app-name"},
		{"x", "1", "2", "y", ""},
		{"", "3", "", "", ""},
		{"", "", "4", "", "web"},
	}
	// The columns come out in the same order on every run.
	for i := 0; i < 5; i++ {
		if got := csvAttributeCells(t, path, ""); !reflect.DeepEqual(got, want) {
			t.Fatalf("run %d: csv = %q\nwant %q", i, got, want)
		}
	}

	// Without the event that holds both, the two share the plain column
	// they had before #384.
	wantPlain := [][]string{
		{"attributes.a.b", "attributes.label.com.dokku.app-name"},
		{"3", ""},
		{"4", "web"},
	}
	if got := csvAttributeCells(t, path, `-@"a.c":y`); !reflect.DeepEqual(got, wantPlain) {
		t.Fatalf("csv = %q\nwant %q", got, wantPlain)
	}
}

package query

import (
	"context"
	"slices"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A file with one leaf a column is read without asking for its schema,
// which takes one more read of the footer: any that Logpond sealed, whose
// body_cuts is a list. Others are not.
func TestLeafColumns394_PlainFilesNeedNoSchema(t *testing.T) {
	db, err := duckdb.Open(t.Context(), "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Without a database, asking for the schema panics.
	asks := func(columns []FileColumn, paths []string) (asked bool, of []string) {
		defer func() { asked = recover() != nil }()
		of, _ = leafColumns(context.Background(), nil, "", columns, paths)
		return false, of
	}
	// An open segment's columns are a sealed one's.
	path := t.TempDir() + "/sealed.parquet"
	for _, q := range []string{duckdb.SchemaSQL, "INSERT INTO events (timestamp, source) VALUES ('2026-05-12 10:00:00', 'default')",
		`COPY (SELECT *, 'v' AS "attributes.a, b", 1.5::DOUBLE AS "attributes.n" FROM events) TO '` + path + `' (FORMAT PARQUET)`} {
		if _, err := db.DB().Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	read := func(q string) (out []string) {
		rows, err := db.DB().Query(q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		return out
	}
	names := read("SELECT column_name FROM (DESCRIBE SELECT * FROM read_parquet('" + path + "'))")
	types := read("SELECT column_type FROM (DESCRIBE SELECT * FROM read_parquet('" + path + "'))")
	paths := read("SELECT path_in_schema FROM parquet_metadata('" + path + "') ORDER BY column_id")
	var columns []FileColumn
	lists := 0
	for i := range names {
		columns = append(columns, FileColumn{names[i], types[i]})
		if types[i] == "VARCHAR[]" {
			lists++
		}
	}
	asked, of := asks(columns, paths)
	if asked || len(of) != len(names) || lists != 1 {
		t.Fatalf("a sealed file: asked %v, %d leaves of %d columns, %d lists", asked, len(of), len(names), lists)
	}
	if !slices.Equal(of, names) {
		t.Errorf("leaves of %q, want %q", of, names)
	}
	for what, c := range map[string]struct {
		columns []FileColumn
		paths   []string
		want    bool
	}{
		"a folder's column":     {[]FileColumn{{"a", "VARCHAR"}, {"zone", "VARCHAR"}}, []string{"a"}, false},
		"renamed":               {[]FileColumn{{"a", "VARCHAR"}, {"A_1", "VARCHAR"}}, []string{"a", "A"}, true},
		"nested":                {[]FileColumn{{"a", "STRUCT(b VARCHAR)"}}, []string{"a, b"}, true},
		"a list of nested ones": {[]FileColumn{{"a", "STRUCT(b VARCHAR)[]"}}, []string{"a, list, element, b"}, true},
		// The first holds nothing, and each leaf reads as the column
		// before its own.
		"an empty one": {[]FileColumn{{"a", "STRUCT()"}, {"a_1", "VARCHAR"}, {"a_1_1", "VARCHAR"}}, []string{"a", "a_1"}, true},
		"a variant":    {[]FileColumn{{"a", "VARIANT"}, {"a_1", "VARCHAR"}}, []string{"a"}, true},
		"one too many": {[]FileColumn{{"a", "VARCHAR"}}, []string{"a", "b"}, true},
	} {
		if asked, _ := asks(c.columns, c.paths); asked != c.want {
			t.Errorf("%s: asked for the schema %v, want %v", what, asked, c.want)
		}
	}
	// Leaves that are not the schema's belong to no column.
	src := t.TempDir() + "/nested.parquet"
	if _, err := db.DB().Exec("COPY (SELECT {'q': 1, 'r': 2} AS a, 3 AS b) TO '" + src + "' (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	columns = []FileColumn{{"a", "STRUCT(q INTEGER, r INTEGER)"}, {"b", "INTEGER"}}
	for _, c := range []struct{ paths, want []string }{
		{[]string{"a, q", "a, r", "b"}, []string{"a", "a", "b"}},
		{[]string{"a, q", "a, r"}, nil},
		{[]string{"a, q", "a, r", "b", "b"}, nil},
	} {
		if of, err := leafColumns(t.Context(), db.DB(), src, columns, c.paths); err != nil || !slices.Equal(of, c.want) {
			t.Errorf("leaves %q are of %q, want %q: %v", c.paths, of, c.want, err)
		}
	}
}

package reader_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #224: a promoted name may hold a comma, so two files whose column
// lists join to the same text with commas still compile apart. File a
// stores the promoted column attributes."x DOUBLE,attributes.y"; file b
// stores attributes."x (DOUBLE) and attributes.y" (VARCHAR). Joined with
// commas, both read `attributes."x DOUBLE,attributes.y" VARCHAR`, and b
// would get a's WHERE, naming a column b doesn't have.
func TestRead224_SchemaKeyWithComma(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a.parquet"), filepath.Join(dir, "b.parquet")
	for path, cols := range map[string]string{
		a: `'hit' AS "attributes.""x DOUBLE,attributes.y"""`,
		b: `CAST(1 AS DOUBLE) AS "attributes.""x", 'hit' AS "attributes.y"""`,
	} {
		stmt := fmt.Sprintf(`COPY (SELECT *, %s FROM read_parquet('%s') ORDER BY "timestamp") TO '%s' (FORMAT PARQUET)`, cols, f.paths[12], path)
		if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	got := readAll(t, reader.Options{Paths: []string{a, b}, Query: `@"x DOUBLE,attributes.y":hit`}, 1000)
	if len(got) != 12 {
		t.Errorf("matched %d events, want file a's 12", len(got))
	}
	for _, ev := range got {
		if ev.SegmentID != a {
			t.Errorf("event from %s", ev.SegmentID)
		}
	}
}

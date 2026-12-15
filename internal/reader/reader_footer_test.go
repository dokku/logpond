package reader_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// padFooter rewrites the Parquet at path with pad bytes of key-value
// metadata in its footer (#304): a footer as large as tens of thousands
// of row groups make, written in a moment.
func padFooter(t *testing.T, path string, pad int) {
	t.Helper()
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tmp := path + ".pad"
	q := fmt.Sprintf("COPY (SELECT * FROM read_parquet('%s')) TO '%s' (FORMAT parquet, KV_METADATA {pad304: '%s'})", path, tmp, strings.Repeat("x", pad))
	if _, err := db.DB().ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// #304: the reader sizes its derived limit by the files' footers, which
// DuckDB reads under memory_limit: one footer over the 64MB default is
// read (before #304: "could not allocate block of size 66.7 MiB"). A
// schema group whose footers together are over it reads too: DuckDB
// reads them one at a time.
func TestReadLargeFooters(t *testing.T) {
	if testing.Short() {
		t.Skip("70MB footers")
	}
	f := newFixture(t)
	dir := t.TempDir()
	a := filepath.Join(dir, "a.parquet")
	copyFile(t, f.paths[12], a)
	b := writeShiftedCopy(t, a, filepath.Join(dir, "b.parquet"))
	opts := reader.Options{Paths: []string{a, b}}
	want := keys(readAll(t, opts, 1000))
	if len(want) == 0 {
		t.Fatal("no events")
	}

	// Two footers of 40MB, read together by one read_parquet.
	padFooter(t, a, 40_000_000)
	padFooter(t, b, 40_000_000)
	if got := keys(readAll(t, opts, 1000)); !reflect.DeepEqual(got, want) {
		t.Errorf("two 40MB footers: %d events, want %d", len(got), len(want))
	}

	// One footer of 70MB.
	padFooter(t, a, 70_000_000)
	if got := keys(readAll(t, reader.Options{Paths: []string{a}}, 1000)); len(got) == 0 {
		t.Error("a 70MB footer: no events")
	}

	// A limit the user set is kept, and is an error when the footer
	// does not fit under it.
	if _, err := reader.Open(context.Background(), reader.Options{Paths: []string{a}, MemoryLimit: "64MB"}); err == nil {
		t.Error("a 70MB footer at a set 64MB: no error")
	}
}

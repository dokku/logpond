package reader_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #425: read fails on a file with damaged data, and names it among the
// files it was given.
func TestRead425_NamesTheDamagedFile(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	var paths []string
	for _, w := range fixtureWindows {
		paths = append(paths, f.paths[w.hour])
	}
	bad := paths[len(paths)-1]
	db, err := duckdb.Open(ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	var from, size int
	err = db.DB().QueryRow("SELECT coalesce(dictionary_page_offset, data_page_offset), total_compressed_size FROM parquet_metadata('"+bad+"') WHERE path_in_schema = 'raw' LIMIT 1").Scan(&from, &size)
	_ = db.Close()
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(bad)
	if err != nil {
		t.Fatal(err)
	}
	clear(b[from : from+size])
	if err := os.WriteFile(bad, b, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, given := range [][]string{paths, {bad}} {
		r, err := reader.Open(ctx, reader.Options{Paths: given})
		if err != nil {
			t.Fatal(err)
		}
		_, err = r.Each(ctx, reader.AllColumns, 0, func(query.ResultEvent) error { return nil })
		_ = r.Close()
		if err == nil || !strings.Contains(err.Error(), bad) {
			t.Errorf("%d files: %v, want an error that names %s", len(given), err, bad)
		}
	}
}

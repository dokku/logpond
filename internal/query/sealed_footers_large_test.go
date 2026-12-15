package query_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// padFooter rewrites the Parquet at path with pad bytes of key-value
// metadata in its footer (#304): a footer as large as many row groups
// make, written in a moment. DuckDB reads it into one buffer under
// memory_limit like any footer.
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

// segmentPath is the sealed segment id's file.
func (e *sealedEnv) segmentPath(id string) string {
	e.t.Helper()
	s, err := e.cat.GetSegment(e.ctx, id)
	if err != nil || !s.LocalPath.Valid {
		e.t.Fatalf("segment %s: %+v, %v", id, s, err)
	}
	return s.LocalPath.String
}

// A sealed file whose footer is over the footer reader's 16MB is read,
// searched and exported; before #304 its footer could not be read at
// all ("could not allocate block of size 19.2 MiB" at 7,143 row
// groups).
func TestSealedFooters_LargeFooter(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	padFooter(t, e.segmentPath("202605121000"), 20_000_000)
	e.pool(256_000_000, 2)
	rec := recordStmts(t)
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil || len(resp.Events) != 100 || len(resp.TooLarge) != 0 {
		t.Fatalf("search: %d events, too large %v, %v", len(resp.Events), resp.TooLarge, err)
	}
	for _, r := range rec.take() {
		if r.Footer < 20_000_000 {
			t.Errorf("statement %+v: want the padded footer", r)
		}
	}
	req.Limit = 1000
	x, err := e.exec.PrepareExport(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	n, err := x.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error { return nil })
	x.Close()
	if err != nil || n != 300 {
		t.Fatalf("export: %d rows, %v", n, err)
	}
	poolIdle(t, e, "after the large footer's reads")
}

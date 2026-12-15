package segments_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// padFooter rewrites the Parquet at path with pad bytes of key-value
// metadata in its footer (#304): a footer as large as tens of thousands
// of row groups make, written in a moment. DuckDB reads it into one
// buffer under memory_limit like any footer.
func padFooter(t *testing.T, path string, pad int) int64 {
	t.Helper()
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	tmp := path + ".pad"
	q := fmt.Sprintf("COPY (SELECT * FROM read_parquet('%s')) TO '%s' (FORMAT parquet, KV_METADATA {pad304: '%s'})", path, tmp, strings.Repeat("x", pad))
	if _, err := db.DB().ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	n, err := duckdb.ParquetFooterBytes(path)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// #304: the inspect reader sizes its limits by the file's footer, so a
// footer over the 64MB floor is read at startup and at runtime; at the
// floor alone it runs out of memory.
func TestInspect_LargeFooter(t *testing.T) {
	if testing.Short() {
		t.Skip("70MB footer")
	}
	ctx := context.Background()
	mgr, _, dir := newBoundManager(t, 200_000_000, 4)
	path := writeSealed(t, dir, "202605121300", 3*2048)
	footer := padFooter(t, path, 70_000_000)

	var mems []int64
	defer segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		mems = append(mems, memory)
		return nil
	})()
	for _, c := range []struct {
		name   string
		caller segments.InspectCaller
		want   int64
	}{
		// first = min(L_read, max(64MB, 16MiB) + footer), one thread
		// from the step: (200MB - first) / 16MiB more would exceed it.
		{"startup", segments.InspectAtStartup, 0},
		{"runtime", segments.InspectAtRuntime, footer + 32<<20},
		{"queue", segments.InspectInQueue, footer + 32<<20},
	} {
		mems = nil
		rows, err := segments.InspectParquet(ctx, mgr, path, c.caller)
		if err != nil || rows != 3*2048 {
			t.Fatalf("%s: %d rows, %v", c.name, rows, err)
		}
		if len(mems) != 1 || mems[0] < footer || (c.want > 0 && mems[0] != c.want) {
			t.Errorf("%s: memory limits %v, want one at least the footer %d (%d)", c.name, mems, footer, c.want)
		}
	}

	// Before #304 the statements ran at the floor.
	c, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "64000000B"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	var n int64
	err = c.Conn().QueryRowContext(ctx, "SELECT count(*) FROM read_parquet('"+path+"')").Scan(&n)
	if !duckdb.IsOutOfMemory(err) {
		t.Errorf("at the 64MB floor: %d rows, %v; want out of memory", n, err)
	}
}

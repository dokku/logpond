package duckdb

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// #304: the seal's row-group order check stays on the sealing instance,
// at the seal's limit. A 20MB footer (a threaded full 8KB hour) checks
// at 268MB. (Measured on real row groups, it needs about three times
// the footer plus 4MiB, so at 64MB a 40MB footer fails; the seal then
// fails as a failed copy and is retried. The check runs only when the
// final copy does not keep insertion order, which production builds
// do.)
func TestCheckRowGroupOrder_LargeFooter(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.parquet")
	w, err := Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	q := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2026-05-12 13:00:00+00' + to_microseconds(i) AS "timestamp" FROM range(3*2048) t(i))
		TO '%s' (FORMAT parquet, ROW_GROUP_SIZE 2048, KV_METADATA {pad304: '%s'})`, path, strings.Repeat("x", 20_000_000))
	if _, err := w.DB().ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if n, err := ParquetFooterBytes(path); err != nil || n < 20_000_000 {
		t.Fatalf("footer %d, %v", n, err)
	}
	c, err := Open(ctx, "", "268MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := checkRowGroupOrder(ctx, c.Conn(), path); err != nil {
		t.Fatalf("order check at 268MB: %v", err)
	}
}

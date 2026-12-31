package duckdb_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// sealedOrder is the order of the sealed rows: their time in milliseconds
// past orderBase and their seq.
func sealedOrder(t *testing.T, path string) (order [][2]int64) {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.Query(fmt.Sprintf(`SELECT epoch_ms("timestamp") - %d, CAST(substr(message, 5) AS BIGINT) FROM read_parquet('%s', file_row_number = true) ORDER BY file_row_number`, orderBase.UnixMilli(), path))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var r [2]int64
		if err := rows.Scan(&r[0], &r[1]); err != nil {
			t.Fatal(err)
		}
		order = append(order, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return order
}

// Timestamps that fill slices by themselves are copied as they are stored
// (#449): the sealed file is in time order all the same, their rows are
// in the order they were written, file a's first, on one thread and on
// several, and no slice makes more than one part.
func TestExportParquet_OneTimeSlices(t *testing.T) {
	defer duckdb.SetSealSliceBytesForTest(20_000)()
	c := orderSegment(t, 0)
	seq := 0
	writeTo(t, c, duckdb.CatalogA, &seq, span(0, 3000)...)
	writeTo(t, c, duckdb.CatalogA, &seq, rep(1500, 3000)...)
	writeTo(t, c, duckdb.CatalogB, &seq, rep(1500, 3000)...)
	writeTo(t, c, duckdb.CatalogB, &seq, rep(2000, 2500)...)
	writeTo(t, c, duckdb.CatalogB, &seq, span(1000, 4000)...)
	var first [][2]int64
	for _, threads := range []int{1, 4} {
		parts := 0
		var stats duckdb.SealStats
		restore := duckdb.SetSealStatsHook(func(s duckdb.SealStats) { stats = s })
		restorePart := duckdb.SetSealPartHook(func(string) { parts++ })
		out := filepath.Join(t.TempDir(), "out.parquet")
		_, err := c.ExportParquetWith(context.Background(), out, duckdb.SealExportOptions{CopyThreads: threads})
		restore()
		restorePart()
		if err != nil {
			t.Fatal(err)
		}
		checkSealedRows(t, c, out)
		if parts > stats.Slices || stats.Slices < 10 {
			t.Errorf("%d parts of %d slices", parts, stats.Slices)
		}
		order := sealedOrder(t, out)
		for i, r := range order {
			if i > 0 && r[0] == order[i-1][0] && (r[0] == 1500 || r[0] == 2000) && r[1] < order[i-1][1] {
				t.Fatalf("on %d threads the rows at %dms are not in the order they were written: %d before %d", threads, r[0], order[i-1][1], r[1])
			}
		}
		if first == nil {
			first = order
		} else if fmt.Sprint(first) != fmt.Sprint(order) {
			t.Error("several threads gave another order")
		}
	}
}

// An hour of small events with one time, or half of them, seals within a
// limit that its sort does not fit (#449).
func TestExportParquet_OneTimeWithinTheLimit(t *testing.T) {
	ctx := context.Background()
	defer duckdb.SetSealSliceBytesForTest(2 << 20)()
	for name, every := range map[string]int{"all": 1, "half": 2} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.duckdb")
			c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "512MB"})
			if err != nil {
				t.Fatal(err)
			}
			const n = 100_000
			for done := 0; done < n; {
				evs := make([]ingest.Event, 10_000)
				for i := range evs {
					ms := 1000
					if i%every != 0 {
						ms = (done + i) % 2000
					}
					evs[i] = orderEvent(ms, done+i)
					evs[i].Rest = strings.Repeat(evs[i].Message+" ", 25)
				}
				if err := c.InsertBatch(ctx, evs); err != nil {
					t.Fatal(err)
				}
				done += len(evs)
			}
			if err := c.CheckpointAll(ctx); err != nil {
				t.Fatal(err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if c, err = duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "40MB"}); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if err := c.ExportParquet(ctx, filepath.Join(t.TempDir(), "out.parquet")); err != nil {
				t.Fatal(err)
			}
		})
	}
}

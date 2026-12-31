package duckdb_test

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// sealEvents sizes TestExportParquet_HourWithinMemoryLimit. A full hour
// at the PRD §3.1 target rate is 3,600,000; the test is skipped unless the
// flag is set because it writes a few GB and takes a minute or more:
//
//	go test ./internal/storage/duckdb -run HourWithinMemoryLimit -seal-events 3600000 -v
var sealEvents = flag.Int("seal-events", 0, "events in the large sealing test (0 skips it)")

// fillSegment appends n events of about eventBytes each to c, spread over
// one hour starting at start. Batches of perBatch arrive in order, the
// events inside each batch shuffled, the way concurrent ingest requests
// interleave, so the export's sort has real work to do.
func fillSegment(t testing.TB, c *duckdb.Connection, start time.Time, n, eventBytes, perBatch int) {
	t.Helper()
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(1, 2))
	services := []string{"web", "api", "worker", "billing", "auth", "scheduler"}
	levels := []string{"info", "info", "info", "warn", "error", "debug"}
	endpoints := []string{"/", "/products", "/cart", "/checkout", "/api/orders", "/api/users"}
	pad := strings.Repeat("x", max(eventBytes-400, 0)/2)
	step := time.Hour / time.Duration(n)
	batch := make([]ingest.Event, 0, perBatch)
	for i := 0; i < n; i++ {
		ts := start.Add(time.Duration(i) * step)
		svc := services[rng.IntN(len(services))]
		lvl := levels[rng.IntN(len(levels))]
		ep := endpoints[rng.IntN(len(endpoints))]
		status := 200 + 100*rng.IntN(4)
		dur := rng.IntN(5000)
		msg := fmt.Sprintf("%s %s %d in %dms request_id=%016x", "GET", ep, status, dur, rng.Uint64())
		batch = append(batch, ingest.Event{
			Timestamp: ts,
			Service:   svc,
			Level:     lvl,
			Message:   msg,
			Host:      fmt.Sprintf("dokku-%02d", rng.IntN(3)),
			Source:    "default",
			Attributes: map[string]any{
				"http":        map[string]any{"endpoint": ep, "status_code": status, "method": "GET"},
				"duration_ms": dur,
				"user_id":     rng.IntN(10000),
				"detail":      pad,
			},
			Rest: fmt.Sprintf(`{"timestamp":%q,"service":%q,"level":%q,"message":%q,"http":{"endpoint":%q,"status_code":%d},"duration_ms":%d,"detail":%q}`,
				ts.Format(time.RFC3339Nano), svc, lvl, msg, ep, status, dur, pad),
		})
		if len(batch) == perBatch || i == n-1 {
			rng.Shuffle(len(batch), func(a, b int) { batch[a], batch[b] = batch[b], batch[a] })
			if err := c.InsertBatch(ctx, batch); err != nil {
				t.Fatalf("insert: %v", err)
			}
			batch = batch[:0]
		}
	}
}

// parquetLayout reads back the file sealing wrote: how many rows are out
// of timestamp order in file order, the number of row groups, and the
// largest row group's uncompressed size.
func parquetLayout(t testing.TB, path string) (outOfOrder, rowGroups, maxGroupBytes int64) {
	t.Helper()
	ctx := context.Background()
	r, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer r.Close()
	q := fmt.Sprintf(`SELECT count(*) FILTER (WHERE "timestamp" < prev) FROM (
		SELECT "timestamp", lag("timestamp") OVER (ORDER BY file_row_number) AS prev
		FROM read_parquet('%s', file_row_number = true))`, path)
	if err := r.DB().QueryRowContext(ctx, q).Scan(&outOfOrder); err != nil {
		t.Fatalf("checking order: %v", err)
	}
	q = fmt.Sprintf(`SELECT count(*), max(b) FROM (
		SELECT row_group_id, sum(total_uncompressed_size) AS b
		FROM parquet_metadata('%s') GROUP BY row_group_id)`, path)
	if err := r.DB().QueryRowContext(ctx, q).Scan(&rowGroups, &maxGroupBytes); err != nil {
		t.Fatalf("reading row groups: %v", err)
	}
	return outOfOrder, rowGroups, maxGroupBytes
}

// peakDuckDBMemory samples duckdb_memory() on its own connection until
// stop is closed and returns the highest total it saw.
func peakDuckDBMemory(c *duckdb.Connection, stop <-chan struct{}) func() int64 {
	var mu sync.Mutex
	var peak int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx := context.Background()
		conn, err := c.DB().Conn(ctx)
		if err != nil {
			return
		}
		defer conn.Close()
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			var used sql.NullInt64
			_ = conn.QueryRowContext(ctx, "SELECT sum(memory_usage_bytes) FROM duckdb_memory()").Scan(&used)
			mu.Lock()
			peak = max(peak, used.Int64)
			mu.Unlock()
		}
	}()
	return func() int64 {
		<-done
		mu.Lock()
		defer mu.Unlock()
		return peak
	}
}

// TestExportParquet_SealsPastMemoryLimit seals a segment holding more
// event data than the memory limit, written out of order, under
// SealMemoryLimit as the manager does (#116). With DuckDB's default row
// groups (122,880 rows, here about 120MB) and one writer per core the
// COPY ran out of memory even at 128MB (#93).
func TestExportParquet_SealsPastMemoryLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("writes ~150MB of events")
	}
	ctx := context.Background()
	dir := t.TempDir()
	c, err := duckdb.Open(ctx, filepath.Join(dir, "seg.duckdb"), "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()

	const n = 150_000
	fillSegment(t, c, time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), n, 1000, 5000)

	out := filepath.Join(dir, "seg.parquet")
	promoted := []promote.Field{
		{Name: "attributes.http.status_code", Type: promote.TypeNumber},
		{Name: "attributes.http.endpoint", Type: promote.TypeString},
	}
	if err := c.SetMemoryLimit(ctx, duckdb.SealMemoryLimit); err != nil {
		t.Fatal(err)
	}
	if err := c.ExportParquet(ctx, out, promoted...); err != nil {
		t.Fatalf("export: %v", err)
	}

	outOfOrder, groups, maxGroup := parquetLayout(t, out)
	if outOfOrder != 0 {
		t.Errorf("%d rows out of timestamp order in the Parquet file", outOfOrder)
	}
	if groups < 2 {
		t.Errorf("row groups = %d, want several", groups)
	}
	// The cap is on the writer's estimate, so allow some slack over it.
	if maxGroup > 16<<20 {
		t.Errorf("largest row group is %d bytes uncompressed, want about %s", maxGroup, duckdb.SealRowGroupBytes)
	}

	r, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer r.Close()
	var rows int64
	if err := r.DB().QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM read_parquet('%s')", out)).Scan(&rows); err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != n {
		t.Errorf("rows = %d, want %d", rows, n)
	}
}

// TestExportParquet_HourWithinMemoryLimit seals one hour at the PRD
// target rate (-seal-events 3600000, about 500 bytes an event) under
// SealMemoryLimit, as the manager does, and logs how long it took and the peak memory
// DuckDB reported. Skipped unless -seal-events is set.
func TestExportParquet_HourWithinMemoryLimit(t *testing.T) {
	if *sealEvents <= 0 {
		t.Skip("set -seal-events (for example 3600000) to run")
	}
	ctx := context.Background()
	dir := t.TempDir()
	c, err := duckdb.Open(ctx, filepath.Join(dir, "seg.duckdb"), "128MB")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()

	fillStart := time.Now()
	fillSegment(t, c, time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), *sealEvents, 500, 1000)
	t.Logf("wrote %d events in %s", *sealEvents, time.Since(fillStart).Round(time.Millisecond))

	if err := c.SetMemoryLimit(ctx, duckdb.SealMemoryLimit); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	peak := peakDuckDBMemory(c, stop)
	out := filepath.Join(dir, "seg.parquet")
	sealStart := time.Now()
	err = c.ExportParquet(ctx, out)
	elapsed := time.Since(sealStart)
	close(stop)
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	outOfOrder, groups, maxGroup := parquetLayout(t, out)
	t.Logf("sealed in %s, DuckDB peak %dMiB, %d row groups, largest %dMiB uncompressed",
		elapsed.Round(time.Millisecond), peak()>>20, groups, maxGroup>>20)
	if outOfOrder != 0 {
		t.Errorf("%d rows out of timestamp order in the Parquet file", outOfOrder)
	}
}

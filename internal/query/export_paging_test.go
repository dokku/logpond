package query_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

var pagingBase = time.Date(2026, 5, 12, 14, 10, 0, 0, time.UTC)

func newPagingManager(t *testing.T, checkpointBytes int64) (*catalog.Catalog, *segments.Manager) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return now }, CheckpointBytes: checkpointBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return cat, mgr
}

// pagingEvents are n events with many ties: a handful of timestamps,
// services, levels and hosts, some of them empty (stored as NULL), and
// a unique message each.
func pagingEvents(from, n int, pad string) []ingest.Event {
	services := []string{"api", "web", "", "worker"}
	levels := []string{"info", "warn", "error"}
	hosts := []string{"h1", "", "h2"}
	out := make([]ingest.Event, n)
	for i := range out {
		k := from + i
		out[i] = ingest.Event{
			Timestamp:  pagingBase.Add(time.Duration(k%9) * time.Second),
			Source:     "default",
			Service:    services[k%len(services)],
			Level:      levels[k%len(levels)],
			Host:       hosts[k%len(hosts)],
			Message:    fmt.Sprintf("m%04d", k),
			Attributes: map[string]any{"pad": pad},
			Rest:       fmt.Sprintf("m%04d", k),
		}
	}
	return out
}

// referenceOrder is the messages of the active segment in the order one
// query gives for keys.
func referenceOrder(t *testing.T, mgr *segments.Manager, keys []query.SortKey) []string {
	t.Helper()
	order := make([]string, 0, len(keys)+2)
	for _, k := range keys {
		order = append(order, fmt.Sprintf("%q %s NULLS LAST", k.Field, strings.ToUpper(k.Order)))
	}
	// Ties go by file and rowid in the first key's direction (#232).
	tie := strings.ToUpper(keys[0].Order)
	order = append(order, duckdb.KeyFileColumn+" "+tie, duckdb.KeyRowColumn+" "+tie)
	rows, ok, err := mgr.QueryActive(context.Background(), mgr.CurrentSegmentID(),
		"SELECT message FROM "+duckdb.KeyedEventsView+" ORDER BY "+strings.Join(order, ", "))
	if err != nil || !ok {
		t.Fatalf("reference: %v %v", ok, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var m string
		if err := rows.Scan(&m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

// Export reads an active segment a page at a time and still gives the
// exact order one query would, ties and NULLs included, across both
// files, with the row cap kept and no row twice or missed while rows
// are written to the segment between pages (#204, PR review round 3).
func TestStream_PagesAnActiveSegmentInExactOrder(t *testing.T) {
	defer query.SetActiveExportPageForTest(7)()
	ctx := context.Background()
	cat, mgr := newPagingManager(t, 1<<20)
	pad := strings.Repeat("x", 2000)
	// The first batch passes the 1MB threshold, so the second goes to B.
	if err := mgr.Flush(ctx, pagingEvents(0, 600, pad)); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Flush(ctx, pagingEvents(600, 100, pad)); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, mgr, nil)
	req := query.Request{
		From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
		MaxTimeRange: 24 * time.Hour,
	}
	sorts := [][]query.SortKey{
		nil,
		{{Field: "timestamp", Order: "asc"}},
		{{Field: "level", Order: "asc"}},
		{{Field: "service", Order: "desc"}, {Field: "host", Order: "asc"}},
		{{Field: "host", Order: "desc"}, {Field: "timestamp", Order: "asc"}},
	}
	for _, keys := range sorts {
		effective := keys
		if len(effective) == 0 {
			effective = []query.SortKey{{Field: "timestamp", Order: "desc"}}
		}
		want := referenceOrder(t, mgr, effective)
		for _, limit := range []int{700, 333} {
			r := req
			r.Sort, r.Limit = keys, limit
			var got []string
			if _, err := exec.Stream(ctx, r, query.StreamAll, func(ev query.ResultEvent) error {
				got = append(got, ev.Message.String)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(got) != fmt.Sprint(want[:limit]) {
				t.Errorf("sort %v limit %d: export order differs from one query's", keys, limit)
			}
		}
	}

	// Rows written between pages: none of the first 700 twice or missed.
	want := referenceOrder(t, mgr, []query.SortKey{{Field: "timestamp", Order: "desc"}})
	r := req
	r.Limit = 10000
	seen := map[string]int{}
	var got []string
	next := 700
	if _, err := exec.Stream(ctx, r, query.StreamAll, func(ev query.ResultEvent) error {
		seen[ev.Message.String]++
		if ev.Message.String < fmt.Sprintf("m%04d", 700) {
			got = append(got, ev.Message.String)
		}
		if len(seen)%50 == 0 && next < 800 {
			if err := mgr.Flush(ctx, pagingEvents(next, 10, pad)); err != nil {
				return err
			}
			next += 10
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for m, n := range seen {
		if n > 1 {
			t.Errorf("%s exported %d times", m, n)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("with writes between pages, the first 700 rows came out of order or incomplete: %d rows", len(got))
	}
}

// randomText is n bytes of text DuckDB cannot compress.
func randomText(r *rand.Rand, n int) string {
	b := make([]byte, n*3/4+3)
	_, _ = r.Read(b)
	return base64.RawStdEncoding.EncodeToString(b)[:n]
}

// Exporting an active segment of incompressible events, at the default
// 128MB limit, neither runs DuckDB out of memory nor holds more than
// about a page of rows in Go memory (PR review rounds 3 and 4): sorting
// whole rows through the keyed view did run out, which compressible
// filler hid.
func TestStream_ActiveSegmentMemoryIsAPage(t *testing.T) {
	if testing.Short() {
		t.Skip("writes up to 400MB")
	}
	cases := []struct {
		name   string
		total  int
		size   int
		bound  int64
		export int
	}{
		// 1,200 rows are about 38MB of text; a page of 256 about 8MB.
		{"1200x32KB", 1200, 32 << 10, 20 << 20, 1200},
		// The export stops at the row cap, 10,001 rows of 200,000.
		{"200000x2KB", 200000, 2 << 10, 20 << 20, query.ExportMaxRows + 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cat, mgr := newPagingManager(t, 0)
			r := rand.New(rand.NewSource(1))
			const batch = 500
			for b := 0; b < tc.total; b += batch {
				evs := pagingEvents(b, min(batch, tc.total-b), "")
				for i := range evs {
					evs[i].Message = randomText(r, tc.size/2) + evs[i].Message
					evs[i].Rest = randomText(r, tc.size/2)
				}
				if err := mgr.Flush(ctx, evs); err != nil {
					t.Fatal(err)
				}
			}
			exec := query.NewExecutor(cat, mgr, nil)
			req := query.Request{
				From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
				MaxTimeRange: 24 * time.Hour, Limit: query.ExportMaxRows + 1,
			}
			heap := func() uint64 {
				runtime.GC()
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				return ms.HeapAlloc
			}
			base := heap()
			var peak uint64
			n := 0
			if _, err := exec.Stream(ctx, req, query.StreamAll, func(query.ResultEvent) error {
				n++
				if n%100 == 0 {
					if h := heap(); h > peak {
						peak = h
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if n != tc.export {
				t.Fatalf("exported %d rows, want %d", n, tc.export)
			}
			if grew := int64(peak) - int64(base); grew > tc.bound {
				t.Errorf("export held %dMB while it wrote rows, want under %dMB", grew>>20, tc.bound>>20)
			}
		})
	}
}

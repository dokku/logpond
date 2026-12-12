package query_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// interleaved writes k sealed hourly segments whose rows alternate in
// time across the whole range: the i-th event of hour h is at second
// i*k+h after 10:00, so segment h holds one row of every k (late events
// for the earlier hours). Each event's raw line is eventBytes long and
// names it.
func interleaved(t *testing.T, k, perHour, eventBytes int) *lateEnv {
	t.Helper()
	e := newLateEnv(t, hm(10, 0))
	span := time.Duration(perHour*k) * time.Second
	for h := 0; h < k; h++ {
		e.clock = hm(10+h, 0).Add(span + 3*time.Minute)
		evs := make([]ingest.Event, perHour)
		for i := range evs {
			ts := hm(10, 0).Add(time.Duration(i*k+h) * time.Second)
			name := fmt.Sprintf("e%06d-", i*k+h)
			evs[i] = rawEvent(ts, name+strings.Repeat("x", eventBytes-len(name)), "")
		}
		e.flush(evs...)
		e.seal(hm(11+h, 0).Add(span+2*time.Minute), fmt.Sprintf("20260512%02d00", 10+h))
	}
	return e
}

// #230: many segments that interleave row by row export in order, with
// a bounded number of fetches and a Go heap that does not grow with the
// number of segments.
func TestExport_InterleavedSegments(t *testing.T) {
	if testing.Short() {
		t.Skip("writes and seals many segments")
	}
	const perHour, eventBytes, limit = 200, 16 << 10, 2000
	// Collect often, so the heap peak follows what the export keeps
	// rather than garbage waiting for a collection.
	defer debug.SetGCPercent(debug.SetGCPercent(20))
	for _, k := range []int{4, 12} {
		t.Run(fmt.Sprintf("%d segments", k), func(t *testing.T) {
			e := interleaved(t, k, perHour, eventBytes)
			var keys, fetches atomic.Int64
			t.Cleanup(query.SetExportQueriesForTest(func(kind, _ string) {
				if kind == "keys" {
					keys.Add(1)
				} else {
					fetches.Add(1)
				}
			}))
			for _, order := range []string{"desc", "asc"} {
				keys.Store(0)
				fetches.Store(0)
				runtime.GC()
				var base runtime.MemStats
				runtime.ReadMemStats(&base)
				var peak atomic.Uint64
				stop := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					var ms runtime.MemStats
					for {
						select {
						case <-stop:
							return
						case <-time.After(5 * time.Millisecond):
						}
						runtime.ReadMemStats(&ms)
						if ms.HeapAlloc > peak.Load() {
							peak.Store(ms.HeapAlloc)
						}
					}
				}()
				start := time.Now()
				var got []string
				_, err := e.exec.Stream(context.Background(), query.Request{
					From: hm(10, 0), To: hm(10+k+1, 0), Limit: limit, MaxTimeRange: 24 * time.Hour,
					Sort: []query.SortKey{{Field: "timestamp", Order: order}},
				}, query.StreamAll, func(ev query.ResultEvent) error {
					name, _, _ := strings.Cut(ev.Raw, "-")
					got = append(got, name)
					return nil
				})
				close(stop)
				wg.Wait()
				if err != nil {
					t.Fatal(err)
				}
				var want []string
				for n := 0; n < perHour*k; n++ {
					want = append(want, fmt.Sprintf("e%06d", n))
				}
				if order == "desc" {
					slices.Reverse(want)
				}
				want = want[:min(limit, len(want))]
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("%s: rows out of order or missing (%d rows, first %v)", order, len(got), got[:min(5, len(got))])
				}
				// Each window reads each segment once; the first window of
				// a segment is sized at the default estimate, later ones
				// from the rows seen.
				rowsPerWindow := (16 << 20) / (eventBytes + 1024)
				budget := int64(k * (limit/rowsPerWindow + 2))
				if keys.Load() > int64(k) || fetches.Load() > budget {
					t.Errorf("%s: %d keys queries (max %d), %d fetches (max %d)", order, keys.Load(), k, fetches.Load(), budget)
				}
				growth := int64(peak.Load()) - int64(base.HeapAlloc)
				if growth > 40<<20 {
					t.Errorf("%s: Go heap grew %dMB, want under 40MB", order, growth>>20)
				}
				t.Logf("%d segments %s: %v, %d fetches, heap +%dMB", k, order, time.Since(start).Round(time.Millisecond), fetches.Load(), growth>>20)
			}
		})
	}
}

// A Parquet whose rows are not in timestamp order (an import, a
// sideload) still exports the right rows in order, filtered or not
// (#230).
func TestExport_UnsortedParquet(t *testing.T) {
	e := newLateEnv(t, hm(14, 0))
	var evs []ingest.Event
	for i := 0; i < 40; i++ {
		ev := rawEvent(hm(14, i), fmt.Sprintf("r%02d", i), "")
		if i%3 == 0 {
			ev.Service = "keep"
		}
		evs = append(evs, ev)
	}
	e.flush(evs...)
	e.seal(hm(15, 2), "202605121400")
	seg, err := e.cat.GetSegment(e.ctx, "202605121400")
	if err != nil {
		t.Fatal(err)
	}
	// Rewrite the Parquet in another order, as a foreign writer might.
	path := seg.LocalPath.String
	conn, err := duckdb.Open(e.ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	shuffled := path + ".shuffled"
	if _, err := conn.DB().ExecContext(e.ctx, fmt.Sprintf(
		`COPY (SELECT * FROM read_parquet('%s') ORDER BY hash(raw)) TO '%s' (FORMAT PARQUET)`, path, shuffled)); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if err := os.Rename(shuffled, path); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []struct {
		name string
		run  int
	}{{"streamed", 1}, {"windows", 1 << 20}} {
		restore := query.SetExportWindowForTest(mode.run, 16<<20)
		for _, order := range []string{"desc", "asc"} {
			for _, filtered := range []bool{false, true} {
				req := query.Request{
					From: hm(14, 0), To: hm(15, 0), Limit: 10, MaxTimeRange: 24 * time.Hour,
					Sort: []query.SortKey{{Field: "timestamp", Order: order}},
				}
				var want []string
				for i := 0; i < 40; i++ {
					if !filtered || i%3 == 0 {
						want = append(want, fmt.Sprintf("r%02d", i))
					}
				}
				if filtered {
					req.Filter = query.Leaf{Field: "service", Op: query.OpEq, Value: "keep", CaseSensitive: true}
				}
				if order == "desc" {
					slices.Reverse(want)
				}
				want = want[:10]
				var got []string
				if _, err := e.exec.Stream(e.ctx, req, query.StreamAll, func(ev query.ResultEvent) error {
					got = append(got, ev.Raw)
					return nil
				}); err != nil {
					t.Fatalf("%s %s filtered=%v: %v", mode.name, order, filtered, err)
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("%s %s filtered=%v: %v, want %v", mode.name, order, filtered, got, want)
				}
			}
		}
		restore()
	}
}

// Rows of a few hundred KB are read a few at a time: the row estimate
// corrects upward past its 64KB start, for streamed runs and buffered
// windows alike, so a query holds about a window's bytes (#230 review).
func TestExport_WideRowsKeepTheWindowBound(t *testing.T) {
	const rows, rowBytes = 40, 200 << 10
	e := newLateEnv(t, hm(14, 0))
	evs := make([]ingest.Event, rows)
	for i := range evs {
		name := fmt.Sprintf("w%02d-", i)
		evs[i] = rawEvent(hm(14, i), name+strings.Repeat("x", rowBytes-len(name)), "")
	}
	e.flush(evs...)
	e.seal(hm(15, 2), "202605121400")
	for _, mode := range []struct {
		name string
		run  int
	}{{"streamed", 1}, {"windows", 1 << 20}} {
		t.Run(mode.name, func(t *testing.T) {
			t.Cleanup(query.SetExportWindowForTest(mode.run, 1<<20))
			var fetches atomic.Int64
			t.Cleanup(query.SetExportQueriesForTest(func(kind, _ string) {
				if kind != "keys" {
					fetches.Add(1)
				}
			}))
			var got []string
			if _, err := e.exec.Stream(e.ctx, query.Request{
				From: hm(14, 0), To: hm(15, 0), Limit: rows, MaxTimeRange: 24 * time.Hour,
				Sort: []query.SortKey{{Field: "timestamp", Order: "asc"}},
			}, query.StreamAll, func(ev query.ResultEvent) error {
				name, _, _ := strings.Cut(ev.Raw, "-")
				got = append(got, name)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(got) != rows || got[0] != "w00" || got[rows-1] != fmt.Sprintf("w%02d", rows-1) || !slices.IsSorted(got) {
				t.Fatalf("rows = %v", got)
			}
			// The first query reads 1MB / 64KB = 16 rows, then 1MB /
			// 200KB = 5 a query for the other 24: 6 queries. A streamed
			// run buffers a quarter window, 256KB, under its grant
			// (#173): its first query would read 4 rows but stops after
			// the 2nd, whose actual bytes pass 256KB; then one row a
			// query for the other 38: 39 queries.
			want := int64(6)
			if mode.run == 1 {
				want = 39
			}
			if n := fetches.Load(); n != want {
				t.Errorf("%d fetch queries, want %d", n, want)
			}
		})
	}
}

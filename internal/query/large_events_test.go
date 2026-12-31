package query_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// largeTerm is in 1% of openTestSegment's events.
const largeTerm = "needle217"

// openTestSegment returns a manager with one open segment of 200,000
// events of incompressible text, 1,900 bytes of message and 2,100 of raw
// each, expected at 2KB on a host with cpus CPUs at the default 128MB
// limit. 1% of the messages hold largeTerm. waiting more events are
// written last, which leaves some of them not yet checkpointed, as under
// steady ingest.
func openTestSegment(t *testing.T, cpus, waiting int) (*catalog.Catalog, *segments.Manager) {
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
		Catalog: cat, Now: func() time.Time { return now },
		EventSize: 2048, MaxThreads: cpus,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	r := rand.New(rand.NewSource(1))
	const batch = 500
	for b := 0; b < 200000+waiting; b += batch {
		evs := pagingEvents(b, batch, "")
		for i := range evs {
			msg := randomText(r, 1900)
			if (b+i)%100 == 0 {
				msg = msg[:900] + " " + largeTerm + " " + msg[911:]
			}
			evs[i].Message = msg
			evs[i].Rest = randomText(r, 2100)
		}
		if err := mgr.Flush(ctx, evs); err != nil {
			t.Fatal(err)
		}
	}
	return cat, mgr
}

// Filtered queries on a large open segment of wide events stay inside
// the 128MB limit on a host with many cores (#217). Every DuckDB thread
// holds its own vectors of message and raw, so at one thread a core a
// search, its facets, a count and a histogram ran out of memory; the
// thread count now follows the limit. A filtered export also holds no
// more than about a page of rows in Go memory.
func TestActiveSegment_LargeEventsWithinMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 800MB")
	}
	for _, waiting := range []int{0, 20000} {
		t.Run(fmt.Sprintf("%d waiting", waiting), func(t *testing.T) {
			largeEventsWithinMemory(t, waiting)
		})
	}
}

func largeEventsWithinMemory(t *testing.T, waiting int) {
	ctx := context.Background()
	cat, mgr := openTestSegment(t, 16, waiting)
	matching := 2000 + waiting/100
	exec := query.NewExecutor(cat, mgr, nil)
	base := query.Request{
		From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
		MaxTimeRange: 24 * time.Hour, Limit: 100,
	}
	search := base
	search.Search = largeTerm
	facets := []query.FacetSpec{
		{Name: "service", Field: "service", CardinalityCap: 50},
		{Name: "level", Field: "level", CardinalityCap: 50},
		{Name: "host", Field: "host", CardinalityCap: 50},
	}

	t.Run("TestStream_ActiveSegmentMemoryIsAPage filtered", func(t *testing.T) {
		req := search
		req.Limit = query.ExportMaxRows + 1
		heap := func() uint64 {
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			return ms.HeapAlloc
		}
		start := heap()
		var peak uint64
		n := 0
		if _, err := exec.Stream(ctx, req, query.StreamAll, func(query.ResultEvent) error {
			n++
			if n%100 == 0 {
				peak = max(peak, heap())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if n != matching {
			t.Fatalf("exported %d rows, want %d", n, matching)
		}
		if grew := int64(peak) - int64(start); grew > 20<<20 {
			t.Errorf("export held %dMB while it wrote rows, want under 20MB", grew>>20)
		}
	})

	t.Run("TestRun_ActiveSegmentLargeEventsWithinMemory", func(t *testing.T) {
		resp, err := exec.Run(ctx, search)
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		if len(resp.Events) != 100 {
			t.Errorf("search returned %d rows, want 100", len(resp.Events))
		}
		forms := recordFacetForms(t)
		withFacets := search
		withFacets.Facets = facets
		// The term's rows are far under facet_scan's row bound: the
		// search and the facets are one statement, with nothing to fall
		// back from (#240, #269).
		if resp, err := exec.Run(ctx, withFacets); err != nil {
			t.Errorf("search with facets: %v", err)
		} else {
			allAvailable(t, "search with facets", resp.Facets)
		}
		if got := forms.take(); got != "fold" {
			t.Errorf("search with facets ran %s, want fold alone", got)
		}
		if n, _, _, _, err := exec.Count(ctx, search, 0); err != nil || n != int64(matching) {
			t.Errorf("count = %d, %v; want %d", n, err, matching)
		}
		if h, err := exec.Histogram(ctx, search); err != nil || h.Total != int64(matching) {
			t.Errorf("histogram total = %d, %v; want %d", h.Total, err, matching)
		}
		all := base
		all.Facets = facets
		// A filter on time alone runs the separate statements.
		if resp, err := exec.Run(ctx, all); err != nil {
			t.Errorf("unfiltered search with facets: %v", err)
		} else {
			allAvailable(t, "unfiltered search with facets", resp.Facets)
		}
		if got := forms.take(); strings.Contains(got, "facet_scan") || got == "" {
			t.Errorf("unfiltered search with facets ran %q, want the separate statements", got)
		}
	})
}

package query_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #332: a sealed segment whose matching rows are over facet_scan's bound
// B keeps them in the match cache from facet_positions (its bitmap form),
// so the histogram, the count and Load more of the same search read no
// bodies there either.

// cacheWants is a request's histogram, count and pages with the cache
// empty.
type cacheWants struct {
	hist  []int64
	count int64
	pages [][]string
}

func wantsOf(t *testing.T, e *sealedEnv, req query.Request) cacheWants {
	t.Helper()
	e.exec.Close() // no entries
	return cacheWants{hist: histogramOf(t, e.exec, e.ctx, req), count: countOf(t, e.exec, e.ctx, req), pages: pageWalk(t, e.exec, e.ctx, req)}
}

// sameAsWants checks the histogram, the count and the pages against want,
// and returns the forms of the sealed statements they ran.
func sameAsWants(t *testing.T, label string, e *sealedEnv, req query.Request, want cacheWants) (histCount string, pages []string) {
	t.Helper()
	rec := recordStmts(t)
	if got := histogramOf(t, e.exec, e.ctx, req); !reflect.DeepEqual(got, want.hist) {
		t.Errorf("%s: histogram %v, want %v", label, got, want.hist)
	}
	if got := countOf(t, e.exec, e.ctx, req); got != want.count {
		t.Errorf("%s: count %d, want %d", label, got, want.count)
	}
	histCount = formSeq(rec.take())
	if got := pageWalk(t, e.exec, e.ctx, req); !reflect.DeepEqual(got, want.pages) {
		t.Errorf("%s: pages differ:\n got %v\nwant %v", label, got, want.pages)
	}
	return histCount, forms(rec.take())
}

// Two sealed hours over B (B 5, and B 0: facet_positions alone), the fold
// on, a body clause: the search with facets keeps every sealed hour's
// matches, 512 bytes and 16 a row each; then the histogram and the count
// run no statement and a page only its keys over the matches and the
// fetch, sorted on time both ways, with today's results.
func TestMatchCacheOver_KeepsMatches(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedHour(11, 240)
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	for _, b := range []int64{5, 0} {
		restore := query.SetFacetScanRowsForTest(func(int64) int64 { return b })
		for _, order := range []string{"desc", "asc"} {
			label := fmt.Sprintf("B %d, %s", b, order)
			req := sealedReq(t, "needle", hm(10, 0), hm(12, 0))
			req.Sort, req.Limit = []query.SortKey{{Field: "timestamp", Order: order}}, 40
			want := wantsOf(t, e, req)
			if want.count != 360 {
				t.Fatalf("%s: count %d, want 360", label, want.count)
			}
			withFacets := req
			withFacets.Facets = foldFacets
			forms.take()
			if _, err := e.exec.Run(e.ctx, withFacets); err != nil {
				t.Fatal(err)
			}
			// The hour the search reads runs fold_positions (#331), the
			// other the facets' facet_positions.
			if c := forms.counts(); c["facet_positions"] != 1 || c["fold_positions"] != 1 {
				t.Errorf("%s: statements %v, want fold_positions on the hour the search read and facet_positions on the other", label, c)
			}
			if got, want := e.exec.SealedPoolHeldForTest(), int64(2*(512+8*180)); got != want {
				t.Errorf("%s: the cache holds %d bytes, want %d (two entries of 180 rows)", label, got, want)
			}
			hc, pages := sameAsWants(t, label, e, req, want)
			if hc != "" {
				t.Errorf("%s: the histogram and the count ran %s, want nothing", label, hc)
			}
			for _, f := range pages {
				if f != "match_keys" && f != "fetch" {
					t.Errorf("%s: a page ran %s, want its keys over the matches and the fetch", label, f)
				}
			}
		}
		restore()
	}
}

// #340: two sealed hours of 10,000 rows, every 33rd matching, so every
// chunk the passes read has a few matching rows (the case a cross join
// with the bitmap made slow): facet_positions on one hour and
// fold_positions on the other give the facets of the statements apart,
// keep both hours' matches, and the histogram, the count and the pages
// are today's.
func TestMatchCacheOver_SparseSpread(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 5 }))
	e := newSealedEnv(t)
	sparse := func(i int) ingest.Event {
		word := "plain"
		if i%33 == 0 {
			word = "needle"
		}
		return ingest.Event{
			Service: []string{"api", "web", "db"}[i%3], Level: []string{"info", "warn"}[i%2], Host: fmt.Sprintf("h%d", i%4),
			Source: "default", Message: fmt.Sprintf("m%05d %s", i, word),
			Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%6), "i": i},
		}
	}
	e.hour(10, 10_000, 0, sparse)
	e.hour(11, 10_000, 0, sparse)
	e.pool(256_000_000, 1)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(12, 0))
	req.Limit = 40
	want := wantsOf(t, e, req)
	if want.count != 2*304 {
		t.Fatalf("count %d, want %d", want.count, 2*304)
	}
	withFacets := req
	withFacets.Facets = foldFacets
	wantFacets := separately(t, e.exec, withFacets)
	e.exec.Close() // no entries
	forms.take()
	resp, err := e.exec.Run(e.ctx, withFacets)
	if err != nil {
		t.Fatal(err)
	}
	if c := forms.counts(); c["facet_positions"] != 1 || c["fold_positions"] != 1 {
		t.Errorf("statements %v, want fold_positions on the hour the search read and facet_positions on the other", c)
	}
	allAvailable(t, "sparse", resp.Facets)
	sameFacets(t, "sparse", resp.Facets, wantFacets)
	if hc, _ := sameAsWants(t, "sparse", e, req, want); hc != "" {
		t.Errorf("the histogram and the count ran %s, want nothing", hc)
	}
}

// A JSON clause whose facets read attributes takes facet_positions'
// clause form, which returns no matches: the hour is marked over, as
// before, and the histogram reads it, with today's results.
func TestMatchCacheOver_ClauseFormKeepsNone(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 5 }))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "@k:v1", hm(10, 0), hm(11, 0))
	want := wantsOf(t, e, req)
	withFacets := req
	withFacets.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, withFacets); err != nil {
		t.Fatal(err)
	}
	if got := e.exec.SealedPoolHeldForTest(); got != 0 {
		t.Errorf("the cache holds %d bytes, want none", got)
	}
	if hc, _ := sameAsWants(t, "clause form", e, req, want); hc != "histogram,count" {
		t.Errorf("the histogram and the count ran %q, want their statements", hc)
	}
}

// Nothing is kept when more rows match than the cache takes, when
// facet_positions runs out of memory after facet_scan, or when
// facet_scan over B is the only statement asked (its rows over B are
// thrown away): the histogram reads the hour, with today's results.
func TestMatchCacheOver_KeepsNone(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 5 }))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	for _, c := range []struct {
		name string
		set  func() func()
	}{
		{"over the cap", func() func() { return query.SetMatchRowsCapForTest(100) }},
		{"facet_positions out of memory", func() func() {
			forms.failWith(failForms("facet_positions", "fold_positions"))
			return func() { forms.failWith(nil) }
		}},
		{"facet_scan alone", func() func() { return query.SetFacetPositionsOffForTest(true) }},
	} {
		req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
		want := wantsOf(t, e, req)
		withFacets := req
		withFacets.Facets = foldFacets
		restore := c.set()
		forms.take()
		_, err := e.exec.Run(e.ctx, withFacets)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		// The fold over B runs fold_positions (#331) or, where it does
		// not, the facets' path runs facet_scan.
		if c2 := forms.counts(); c2["facet_scan"]+c2["fold_positions"] == 0 {
			t.Errorf("%s: statements %v, want facet_scan or fold_positions", c.name, c2)
		}
		if got := e.exec.SealedPoolHeldForTest(); got != 0 {
			t.Errorf("%s: the cache holds %d bytes, want none", c.name, got)
		}
		if hc, _ := sameAsWants(t, c.name, e, req, want); hc != "histogram,count" {
			t.Errorf("%s: the histogram and the count ran %q, want their statements", c.name, hc)
		}
	}
}

// With the open hour in range, the sealed hours over B keep their
// matches and the open one is read as before; after the open hour seals
// between the search and the histogram, the histogram, the count and the
// pages still equal the results with the cache empty.
func TestMatchCacheOver_OpenSegmentAndSeal(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 5 }))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedHour(11, 240)
	e.tiedOpen(120)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(13, 0))
	req.Limit = 40
	want := wantsOf(t, e, req)
	withFacets := req
	withFacets.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, withFacets); err != nil {
		t.Fatal(err)
	}
	if got, want := e.exec.SealedPoolHeldForTest(), int64(2*(512+8*180)); got != want {
		t.Errorf("the cache holds %d bytes, want %d (the sealed hours' entries)", got, want)
	}
	if hc, _ := sameAsWants(t, "open hour", e, req, want); hc != "" {
		t.Errorf("open hour: the histogram and the count ran %q on sealed hours, want nothing", hc)
	}

	if _, err := e.exec.Run(e.ctx, withFacets); err != nil {
		t.Fatal(err)
	}
	e.now = hm(13, 30)
	if _, err := e.mgr.SealOnce(e.ctx); err != nil {
		t.Fatal(err)
	}
	// The newly sealed hour has no entry: its histogram and count read
	// it, the others' entries still serve.
	hc, _ := sameAsWants(t, "after the seal", e, req, want)
	if hc != "histogram,count" {
		t.Errorf("after the seal: the histogram and the count ran %q, want a statement each on the new sealed hour", hc)
	}
}

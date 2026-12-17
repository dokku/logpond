package query_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #331: where the fold gives up (more rows than B, a sealed try that may
// not spill, B under 1), fold_positions counts the facets over the
// matching rows and returns the page's keys in one statement, in place
// of the search's statement and the facets' path.

// todayFallback walks req with fold_positions off: the search's
// statement and the facets' path where the fold gives up. It checks
// that the walk took that path: no fold_positions, and facet_scan or
// facet_positions on at least one segment.
func todayFallback(t *testing.T, e *sealedEnv, forms *facetForms, label string, req query.Request) walked {
	t.Helper()
	defer query.SetFoldPositionsOffForTest(true)()
	forms.take()
	w := walk(t, e.exec, e.ctx, req)
	seen := forms.counts()
	if seen["fold_positions"] != 0 || seen["facet_scan"]+seen["facet_positions"] == 0 {
		t.Errorf("%s: today's statements %v, want facet_scan or facet_positions and no fold_positions", label, seen)
	}
	return w
}

// positionsAlone checks one request's statements: no segment that ran
// fold_positions also ran facet_scan or facet_positions (segments the
// page does not reach still count their facets on the facets' own
// path). It is how many segments ran fold_positions.
func positionsAlone(t *testing.T, label string, bySeg map[string][]string) int {
	t.Helper()
	ran := 0
	for seg, fs := range bySeg {
		joined := "," + strings.Join(fs, ",") + ","
		if !strings.Contains(joined, ",fold_positions,") {
			continue
		}
		ran++
		if strings.Contains(joined, ",facet_scan,") || strings.Contains(joined, ",facet_positions,") {
			t.Errorf("%s: segment %s ran %v, want fold_positions without facet_scan or facet_positions", label, seg, fs)
		}
	}
	return ran
}

// Two sealed hours and the open one, over B (B 1 and B 0) and with
// spill off, for a body clause (the bitmap form), a plain column and a
// JSON clause on an attribute that a facet reads (the clause form),
// sorted on time both ways and on service (whose later segments read
// only the rows before the page's last): every page and its facets are
// those of the statements apart and of today's fallback, and
// fold_positions ran.
func TestFoldPositions_SameAsToday(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedHour(11, 240)
	e.tiedOpen(120)
	spill := atomic.Bool{}
	spill.Store(true)
	if err := e.exec.SetSealedReads(query.SealedReadOptions{
		Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000, TempDir: filepath.Join(e.dir, "query-tmp"),
		SpillAllowed: spill.Load,
	}); err != nil {
		t.Fatal(err)
	}
	forms := recordFacetForms(t)
	for _, c := range []struct {
		name string
		set  func() func()
	}{
		{"B 1", func() func() { return query.SetFacetScanRowsForTest(func(int64) int64 { return 1 }) }},
		{"B 0", func() func() { return query.SetFacetScanRowsForTest(func(int64) int64 { return 0 }) }},
		{"no spill", func() func() { spill.Store(false); return func() { spill.Store(true) } }},
	} {
		for _, q := range []string{"needle", "level:info", "@k:v1"} {
			for _, sort := range [][]query.SortKey{
				{{Field: "timestamp", Order: "desc"}},
				{{Field: "timestamp", Order: "asc"}},
				{{Field: "service", Order: "asc"}},
			} {
				label := fmt.Sprintf("%s %q %s %s", c.name, q, sort[0].Field, sort[0].Order)
				req := sealedReq(t, q, hm(10, 0), hm(13, 0))
				req.Facets, req.Sort, req.Limit = foldFacets, sort, 40
				want := apart(t, e.exec, e.ctx, req)
				restore := c.set()
				today := todayFallback(t, e, forms, label, req)
				forms.take()
				ran := 0
				got := walkEach(t, e.exec, e.ctx, req, func(page int) {
					ran += positionsAlone(t, fmt.Sprintf("%s page %d", label, page), forms.bySegment())
				})
				restore()
				sameWalk(t, label+" against apart", got, want)
				sameWalk(t, label+" against today", got, today)
				if ran == 0 {
					t.Errorf("%s: no fold_positions", label)
				}
			}
		}
	}
}

// One hour over B, read by the search, for a body clause (the bitmap
// form), a plain column and a JSON clause (the clause form):
// fold_positions is the one statement after the fold's, sealed and
// open, and the page's rows are fetched by position; with B under 1 it
// is the only one.
func TestFoldPositions_Statements(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedOpen(120)
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	rec := recordStmts(t)
	for _, c := range []struct {
		b     int64
		forms string
	}{{1, "fold,fold_positions"}, {0, "fold_positions"}} {
		restore := query.SetFacetScanRowsForTest(func(int64) int64 { return c.b })
		for _, q := range []string{"needle", "level:info", "@k:v1"} {
			for _, w := range [][2]time.Time{{hm(10, 0), hm(11, 0)}, {hm(12, 0), hm(13, 0)}} {
				label := fmt.Sprintf("B %d %q %s", c.b, q, w[0].Format("15:04"))
				req := sealedReq(t, q, w[0], w[1])
				req.Facets, req.Limit = foldFacets, 40
				e.exec.Close() // no cache entries
				forms.take()
				rec.take()
				resp, err := e.exec.Run(e.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				if got := forms.take(); got != c.forms {
					t.Errorf("%s: facet statements %s, want %s", label, got, c.forms)
				}
				if w[0].Hour() == 10 {
					if got := strings.Join(forms0(rec.take()), ","); got != "fold,fetch" {
						t.Errorf("%s: sealed statements %s, want the fold's grant and the fetch", label, got)
					}
				}
				want := 40
				if q == "@k:v1" && w[0].Hour() == 12 {
					want = 20 // the open hour's 120 rows, a sixth with k v1
				}
				if len(resp.Events) != want {
					t.Errorf("%s: %d events, want %d", label, len(resp.Events), want)
				}
			}
		}
		restore()
	}
}

// forms0 is the records' forms.
func forms0(recs []query.StmtRecord) []string {
	var out []string
	for _, r := range recs {
		out = append(out, r.Form)
	}
	return out
}

// Where fold_positions does not run, today's fallback does, with the
// same pages and facets: facet_positions off, a file over
// positionsMatchMaxRows, and fold_positions out of memory (the facets
// then run today's statements under a grant of their own, with no
// facet_scan or facet_positions). Over the cache's cap fold_positions
// still runs and keeps no matches. In every case the sealed hour is
// marked over in the cache, as today.
func TestFoldPositions_Today(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 1 }))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedOpen(120)
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	for _, c := range []struct {
		name string
		set  func() func()
		// positions: fold_positions runs; neither: no facet_scan nor
		// facet_positions after it; over: the sealed hour is marked over.
		positions, neither, over bool
	}{
		{"facet_positions off", func() func() { return query.SetFacetPositionsOffForTest(true) }, false, false, true},
		{"a file over the row bound", func() func() { return query.SetPositionsMatchMaxRowsForTest(239) }, false, false, true},
		{"out of memory", func() func() {
			forms.failWith(failForms("fold_positions"))
			return func() { forms.failWith(nil) }
		}, true, true, true},
		{"over the cache's cap", func() func() { return query.SetMatchRowsCapForTest(100) }, true, true, true},
	} {
		for _, w := range [][2]time.Time{{hm(10, 0), hm(11, 0)}, {hm(12, 0), hm(13, 0)}} {
			label := c.name + " " + w[0].Format("15:04")
			if c.name == "a file over the row bound" && w[0].Hour() == 12 {
				continue // the open segment has no row bound
			}
			req := sealedReq(t, "needle", w[0], w[1])
			req.Facets, req.Limit = foldFacets, 40
			want := apart(t, e.exec, e.ctx, req)
			e.exec.Close()
			restore := c.set()
			forms.take()
			got := walk(t, e.exec, e.ctx, req)
			seen := forms.take()
			held := e.exec.SealedPoolHeldForTest()
			over := e.exec.MatchOverForTest()
			restore()
			if want := c.over && w[0].Hour() == 10; (over > 0) != want {
				t.Errorf("%s: %d entries marked over, want the mark %v", label, over, want)
			}
			sameWalk(t, label, got, want)
			if has := strings.Contains(seen, "fold_positions"); has != c.positions {
				t.Errorf("%s: statements %s, fold_positions %v, want %v", label, seen, has, c.positions)
			}
			if c.neither && (strings.Contains(seen, "facet_scan") || strings.Contains(seen, "facet_positions")) {
				t.Errorf("%s: statements %s, want no facet_scan or facet_positions", label, seen)
			}
			if c.neither && held != 0 {
				t.Errorf("%s: the cache holds %d bytes, want none", label, held)
			}
		}
	}
}

// The segment's matches already cached: fold_positions leaves its keys
// out, and the search reads the page from the entry (its keys over the
// matches and the fetch), with the same page and facets.
func TestFoldPositions_WarmCache(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 1 }))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	rec := recordStmts(t)
	for _, order := range []string{"desc", "asc"} {
		req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
		req.Facets, req.Limit = foldFacets, 40
		req.Sort = []query.SortKey{{Field: "timestamp", Order: order}}
		want := apart(t, e.exec, e.ctx, req)
		e.exec.Close()
		cold := walk(t, e.exec, e.ctx, req) // builds the entry
		if e.exec.SealedPoolHeldForTest() == 0 {
			t.Fatalf("%s: no entry kept", order)
		}
		forms.take()
		rec.take()
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.take(); got != "fold,fold_positions" {
			t.Errorf("%s: facet statements %s, want the fold and fold_positions", order, got)
		}
		if got := strings.Join(forms0(rec.take()), ","); got != "fold,match_keys,fetch" {
			t.Errorf("%s: sealed statements %s, want the fold's grant, then the page from the entry", order, got)
		}
		sameWalk(t, order+" cold", cold, want)
		sameWalk(t, order+" warm", walk1(resp), walked{pages: want.pages[:1], facets: want.facets[:1]})
	}
}

// The open hour with many values tied in count, for an approximate
// facet whose cap cuts through them: fold_positions over the keyed view
// gives today's facets and pages.
func TestFoldPositions_OpenTies(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 1 }))
	e := newSealedEnv(t)
	e.now = hm(12, 30)
	evs := make([]ingest.Event, 240)
	for i := range evs {
		msg := fmt.Sprintf("t%04d needle", i)
		evs[i] = ingest.Event{
			Timestamp: hm(12, 0).Add(time.Duration(i/3) * time.Second),
			Service:   []string{"api", "web"}[i%2], Level: "info", Host: fmt.Sprintf("h%d", i%60),
			Source: "default", Message: msg, Raw: msg,
			Attributes: map[string]any{"t": fmt.Sprintf("v%02d", i%60)},
		}
	}
	if err := e.mgr.Flush(e.ctx, evs); err != nil {
		t.Fatal(err)
	}
	facets := []query.FacetSpec{
		{Name: "service", Field: "service", CardinalityCap: 10},
		{Name: "host", Field: "host", CardinalityCap: 5},
		{Name: "t", Field: "attributes.t", CardinalityCap: 5},
	}
	forms := recordFacetForms(t)
	for _, order := range []string{"desc", "asc"} {
		req := sealedReq(t, "needle", hm(12, 0), hm(13, 0))
		req.Facets, req.Limit = facets, 50
		req.Sort = []query.SortKey{{Field: "timestamp", Order: order}}
		today := todayFallback(t, e, forms, order, req)
		forms.take()
		got := walk(t, e.exec, e.ctx, req)
		if !strings.Contains(forms.take(), "fold_positions") {
			t.Errorf("%s: no fold_positions", order)
		}
		sameWalk(t, order, got, today)
	}
}

// A row of the open hour missing at the fetch after fold_positions runs
// today's statement, as after the fold.
func TestFoldPositions_OpenRowMissing(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 1 }))
	e := newSealedEnv(t)
	e.tiedOpen(120)
	req := sealedReq(t, "needle", hm(12, 0), hm(13, 0))
	req.Facets, req.Limit = foldFacets, 40
	want := apart(t, e.exec, e.ctx, req)
	calls := 0
	forms := recordFacetForms(t)
	restore := query.SetAfterActiveKeysForTest(func(_ string, keys [][]any) {
		if calls == 0 && len(keys) > 0 {
			keys[0][len(keys[0])-1] = int64(1 << 40)
		}
		calls++
	})
	resp, err := e.exec.Run(e.ctx, req)
	restore()
	if err != nil {
		t.Fatal(err)
	}
	if f := forms.take(); f != "fold,fold_positions" {
		t.Errorf("statements %s, want the fold and fold_positions", f)
	}
	sameWalk(t, "a row lost once", walk1(resp), walked{pages: want.pages[:1], facets: want.facets[:1]})
}

// A page whose cursor is past every row of a segment (sorted on
// service, the second page starts in "web", which hour 10 does not
// have): fold_positions returns no keys there, and the segment's facets
// still come from it, with today's pages and facets.
func TestFoldPositions_CursorPastSegment(t *testing.T) {
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 0 }))
	e := newSealedEnv(t)
	mk := func(services ...string) func(int) ingest.Event {
		return func(i int) ingest.Event {
			return ingest.Event{
				Service: services[i%len(services)], Level: "info", Source: "default",
				Message: fmt.Sprintf("m%05d needle", i), Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%6)},
			}
		}
	}
	e.hour(10, 40, 0, mk("api"))
	e.hour(11, 40, 0, mk("api", "web"))
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(12, 0))
	req.Facets, req.Limit = foldFacets, 70
	req.Sort = []query.SortKey{{Field: "service", Order: "asc"}}
	want := apart(t, e.exec, e.ctx, req)
	today := todayFallback(t, e, forms, "today", req)
	forms.take()
	var second []string
	got := walkEach(t, e.exec, e.ctx, req, func(page int) {
		bySeg := forms.bySegment()
		positionsAlone(t, fmt.Sprintf("page %d", page), bySeg)
		if page == 1 {
			second = bySeg["202605121000"]
		}
	})
	sameWalk(t, "against apart", got, want)
	sameWalk(t, "against today", got, today)
	if len(got.pages) != 2 || len(got.pages[1]) != 10 {
		t.Fatalf("pages %d, want 2 with 10 rows on the second", len(got.pages))
	}
	if strings.Join(second, ",") != "fold_positions" {
		t.Errorf("hour 10 on the second page ran %v, want fold_positions alone", second)
	}
}

package query_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #269: a search with facets reads a sample segment once, for its page
// and the facets' first pass (the fold).

// tiedEvents is n events of hour h whose timestamps come in runs of 5,
// so pages cut through equal timestamps (#232).
func tiedEvents(h, n int) []ingest.Event {
	evs := make([]ingest.Event, n)
	for i := range evs {
		msg := fmt.Sprintf("h%02d-%04d needle", h, i)
		if i%4 == 3 {
			msg = fmt.Sprintf("h%02d-%04d plain", h, i)
		}
		evs[i] = ingest.Event{
			Timestamp: hm(h, 0).Add(time.Duration(i/5) * time.Second),
			Service:   []string{"api", "web", "db"}[i%3], Level: []string{"info", "warn"}[i%2], Host: fmt.Sprintf("h%d", i%4),
			Source: "default", Message: msg, Rest: msg,
			Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%6)},
		}
	}
	return evs
}

// tiedHour seals hour h with tiedEvents.
func (e *sealedEnv) tiedHour(h, n int) {
	e.t.Helper()
	e.now = hm(h, 30)
	if err := e.mgr.Flush(e.ctx, tiedEvents(h, n)); err != nil {
		e.t.Fatal(err)
	}
	e.now = hm(h+1, 30)
	if _, err := e.mgr.SealOnce(e.ctx); err != nil {
		e.t.Fatal(err)
	}
}

// tiedOpen writes tiedEvents into hour 12, left open.
func (e *sealedEnv) tiedOpen(n int) {
	e.t.Helper()
	e.now = hm(12, 30)
	if err := e.mgr.Flush(e.ctx, tiedEvents(12, n)); err != nil {
		e.t.Fatal(err)
	}
}

var foldFacets = []query.FacetSpec{
	{Name: "service", Field: "service", CardinalityCap: 10},
	{Name: "level", Field: "level", CardinalityCap: 10},
	{Name: "host", Field: "host", CardinalityCap: 10},
	{Name: "k", Field: "attributes.k", CardinalityCap: 10},
}

// walked is every page of a search: its messages and facets.
type walked struct {
	pages  [][]string
	facets []map[string]query.FacetResult
}

// walk pages through req to its end.
func walk(t *testing.T, exec *query.Executor, ctx context.Context, req query.Request) walked {
	t.Helper()
	return walkEach(t, exec, ctx, req, nil)
}

// walkEach is walk, calling after (when set) once each page is read.
func walkEach(t *testing.T, exec *query.Executor, ctx context.Context, req query.Request, after func(page int)) walked {
	t.Helper()
	var w walked
	for n := 0; n < 100; n++ {
		resp, err := exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("page %d: %v", n, err)
		}
		if after != nil {
			after(n)
		}
		var msgs []string
		for _, ev := range resp.Events {
			msgs = append(msgs, ev.Message.String)
		}
		w.pages = append(w.pages, msgs)
		w.facets = append(w.facets, resp.Facets)
		if resp.NextCursor == "" {
			return w
		}
		req.Cursor = resp.NextCursor
	}
	t.Fatal("more than 100 pages")
	return w
}

// apart walks req with every statement on its own, as before #240.
func apart(t *testing.T, exec *query.Executor, ctx context.Context, req query.Request) walked {
	t.Helper()
	defer query.SetFacetScanOffForTest(true)()
	return walk(t, exec, ctx, req)
}

func sameWalk(t *testing.T, label string, got, want walked) {
	t.Helper()
	if !reflect.DeepEqual(got.pages, want.pages) {
		t.Errorf("%s: pages differ:\n got %v\nwant %v", label, got.pages, want.pages)
	}
	if !reflect.DeepEqual(got.facets, want.facets) {
		t.Errorf("%s: facets differ:\n got %+v\nwant %+v", label, got.facets, want.facets)
	}
}

// Two sealed hours and the open one, cut into pages through runs of
// equal timestamps, sorted on time both ways and on service (whose
// later segments read only the rows before the page's last): every
// page and its facets are as with the statements apart. The first page
// on time reads only the open hour, so the facets of the sealed hours
// come from facet_scan.
func TestFold_SameAsApart(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedHour(11, 240)
	e.tiedOpen(120)
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	for _, sort := range [][]query.SortKey{
		{{Field: "timestamp", Order: "desc"}},
		{{Field: "timestamp", Order: "asc"}},
		{{Field: "service", Order: "asc"}},
	} {
		label := sort[0].Field + " " + sort[0].Order
		req := sealedReq(t, "needle", hm(10, 0), hm(13, 0))
		req.Facets, req.Sort, req.Limit = foldFacets, sort, 40
		want := apart(t, e.exec, e.ctx, req)
		if len(want.pages) < 4 {
			t.Fatalf("%s: %d pages, want several", label, len(want.pages))
		}
		forms.take()
		got := walk(t, e.exec, e.ctx, req)
		sameWalk(t, label, got, want)
		if c := forms.counts(); c["fold"] == 0 {
			t.Errorf("%s: statements %v, want the fold", label, c)
		}
	}
	req := sealedReq(t, "needle", hm(10, 0), hm(13, 0))
	req.Facets, req.Limit = foldFacets, 40
	forms.take()
	if _, err := e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := forms.take(); got != "fold,facet_scan,facet_scan" {
		t.Errorf("first page: statements %s, want the fold on the open hour, then facet_scan on each sealed one", got)
	}
}

// On a sealed hour the fold is the one statement that reads the
// bodies: the page's rows are then fetched by position.
func TestFold_OneStatementSealed(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets, req.Limit = foldFacets, 40
	want := apart(t, e.exec, e.ctx, req)
	rec := recordStmts(t)
	forms := recordFacetForms(t)
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	rec.mu.Lock()
	for _, r := range rec.recs {
		got = append(got, r.Form)
	}
	rec.mu.Unlock()
	if strings.Join(got, ",") != "fold,fetch" {
		t.Errorf("sealed statements %v, want the fold and the fetch", got)
	}
	if f := forms.take(); f != "fold" {
		t.Errorf("facet statements %s, want the fold alone", f)
	}
	if resp.Stats.RowsScanned != 41 {
		t.Errorf("rows scanned %d, want the page's 41 keys", resp.Stats.RowsScanned)
	}
	sameWalk(t, "fold", walked{pages: want.pages[:1], facets: want.facets[:1]}, walk1(resp))
}

// walk1 is one response as a walk of one page.
func walk1(resp query.Response) walked {
	var msgs []string
	for _, ev := range resp.Events {
		msgs = append(msgs, ev.Message.String)
	}
	return walked{pages: [][]string{msgs}, facets: []map[string]query.FacetResult{resp.Facets}}
}

// Where the fold cannot run, or gives up, the search runs today's
// statement and the facets #240's path, with the same pages and facets:
// more rows than B, a sealed try that may not spill, the fold running
// out of memory, and insertion order failing to go off or back on.
func TestFold_FallsBack(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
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
		name  string
		set   func() func()
		first string // the first facet statement of each segment's read
	}{
		{"over B", func() func() { return query.SetFacetScanRowsForTest(func(int64) int64 { return 1 }) }, "fold"},
		{"no spill", func() func() { spill.Store(false); return func() { spill.Store(true) } }, ""},
		{"out of memory", func() func() { forms.failWith(failForms("fold")); return func() { forms.failWith(nil) } }, "fold"},
		{"set fails", func() func() { return query.SetFacetUnorderedSQLForTest("SELECT no_such_column_269", "") }, "fold"},
		{"reset fails", func() func() { return query.SetFacetUnorderedSQLForTest("", "RESET SESSION no_such_setting_269") }, "fold"},
	} {
		for _, w := range [][2]time.Time{{hm(10, 0), hm(11, 0)}, {hm(12, 0), hm(13, 0)}} {
			label := c.name + " " + w[0].Format("15:04")
			req := sealedReq(t, "needle", w[0], w[1])
			req.Facets, req.Limit = foldFacets, 40
			want := apart(t, e.exec, e.ctx, req)
			restore := c.set()
			forms.take()
			got := walk(t, e.exec, e.ctx, req)
			seen := forms.take()
			restore()
			sameWalk(t, label, got, want)
			if c.name == "no spill" && w[0].Hour() == 10 {
				// No fold's facet_scan: fold_positions in its place (#331).
				for _, f := range strings.Split(seen, ",") {
					if f != "fold_positions" {
						t.Errorf("%s: statements %s, want fold_positions alone", label, seen)
						break
					}
				}
			}
			if c.first != "" && !strings.HasPrefix(seen, c.first) {
				t.Errorf("%s: statements %s, want %s first", label, seen, c.first)
			}
		}
	}
}

// A row of the open hour missing at the fold's fetch runs today's
// statement, which reads the keys again; missing there twice more is
// today's error.
func TestFold_OpenRowMissing(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedOpen(120)
	req := sealedReq(t, "needle", hm(12, 0), hm(13, 0))
	req.Facets, req.Limit = foldFacets, 40
	want := apart(t, e.exec, e.ctx, req)
	lose := func(times int) func(string, [][]any) {
		calls := 0
		return func(_ string, keys [][]any) {
			if calls < times && len(keys) > 0 {
				keys[0][len(keys[0])-1] = int64(1 << 40)
			}
			calls++
		}
	}
	forms := recordFacetForms(t)
	restore := query.SetAfterActiveKeysForTest(lose(1))
	resp, err := e.exec.Run(e.ctx, req)
	restore()
	if err != nil {
		t.Fatal(err)
	}
	if f := forms.take(); f != "fold" {
		t.Errorf("statements %s, want the fold", f)
	}
	sameWalk(t, "a row lost once", walk1(resp), walked{pages: want.pages[:1], facets: want.facets[:1]})
	restore = query.SetAfterActiveKeysForTest(lose(3))
	_, err = e.exec.Run(e.ctx, req)
	restore()
	if err == nil || !strings.Contains(err.Error(), "went missing") {
		t.Errorf("a row lost three times: %v, want today's error", err)
	}
}

// A cancelled request's fold returns the context's error.
func TestFold_Cancelled(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 1)
	ctx, cancel := context.WithCancel(e.ctx)
	forms := recordFacetForms(t)
	forms.failWith(func(form string) error {
		if form == "fold" {
			cancel()
		}
		return nil
	})
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = foldFacets
	if _, err := e.exec.Run(ctx, req); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled fold: %v, want context.Canceled", err)
	}
}

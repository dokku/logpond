package query_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
)

// #173 review findings and the plan tests the first implementation left
// out.

// Finding 1: a panic in a sealed statement releases its grant and its
// segment hold.
func TestSealedReads_PanicReleases(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(256_000_000, 2)
	t.Cleanup(query.SetSealedStmtHookForTest(func(query.StmtRecord) error { panic("boom") }))
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Error("the statement's panic did not reach the caller")
			}
		}()
		_, _, _, _, _ = e.exec.Count(e.ctx, sealedReq(t, "", hm(10, 0), hm(11, 0)), 0)
	}()
	if got := e.exec.SealedPoolInUseForTest(); got != 0 {
		t.Errorf("pool in use after a panic: %d", got)
	}
	release, ok := e.exec.HoldForRemoval("202605121000")
	if !ok {
		t.Fatal("the segment is still held after a panic")
	}
	release()
}

// Finding 2: an export's fetch adds its filter when its rows are not
// contiguous, so with an unpromoted attribute filter the fetch reads
// attributes as JSON; the up-front check counts that, and refuses an
// export whose filtered fetch is over the pool though the plain fetch
// and the keys query fit.
func TestSealedReads_ExportFilterPrechecked(t *testing.T) {
	if testing.Short() {
		t.Skip("8KB attributes fixture")
	}
	e := newSealedEnv(t)
	// Large message and raw keep the plain fetch's need well over the
	// keys query's, so a pool fits the keys query and the plain fetch
	// and not the filtered fetch.
	body := strings.Repeat("b", 8000)
	pad := strings.Repeat("a", 3000)
	e.hour(10, 2100, 0, func(i int) ingest.Event {
		return ingest.Event{
			Service: "api", Level: "info", Source: "default",
			Message:    fmt.Sprintf("m%05d %s", i, body),
			Rest:       fmt.Sprintf("r%05d %s", i, body),
			Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%50), "pad": fmt.Sprintf("p%05d %s", i, pad)},
		}
	})
	seg, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	fetch, filtered, keys, err := e.exec.SegmentNeedsForTest(e.ctx, seg)
	if err != nil {
		t.Fatal(err)
	}
	limit := (max(fetch, 2*keys, 64_000_000) + filtered) / 2
	if max(fetch, 2*keys, 64_000_000) >= limit || filtered <= limit {
		t.Fatalf("fixture: fetch %d, keys %d, filtered fetch %d leave no pool between them", fetch, keys, filtered)
	}
	e.pool(limit, 2)
	from, to := hm(10, 0), hm(11, 0)
	ex := sealedReq(t, "", from, to)
	ex.Limit = 3000
	ex.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
	x, err := e.exec.PrepareExport(e.ctx, ex)
	if err != nil {
		t.Fatalf("unfiltered export: %v", err)
	}
	x.Close()
	ex.Filter = sealedReq(t, "@k:v3", from, to).Filter
	if x, err := e.exec.PrepareExport(e.ctx, ex); !errors.Is(err, query.ErrSegmentTooLarge) {
		if err == nil {
			x.Close()
		}
		t.Fatalf("attribute-filtered export: %v, want segment_too_large before the first byte", err)
	}
}

// Finding 4: a message repeated on every row is dictionary-encoded, so
// the footer under-counts what decoding it takes. A statement that runs
// out of memory is retried on one thread with the whole pool, and the
// search succeeds at the derived 32KB pool.
func TestSealedReads_DictionaryRetry(t *testing.T) {
	if testing.Short() {
		t.Skip("32KB fixture")
	}
	e := newSealedEnv(t)
	stack := "needle " + strings.Repeat("at com.example.Handler.run(Handler.java:42)\n", 32<<10/45)
	e.hour(10, 2100, 0, func(i int) ingest.Event {
		return ingest.Event{
			Service: "api", Level: "error", Source: "default", Message: stack, Rest: stack,
			Attributes: map[string]any{"i": i},
		}
	})
	limit := limits.DeriveSealedReads(32 << 10)
	e.pool(limit, 4)
	rec := recordStmts(t)
	from, to := hm(10, 0), hm(11, 0)
	resp, err := e.exec.Run(e.ctx, sealedReq(t, "needle", from, to))
	if err != nil || len(resp.Events) != 100 {
		t.Fatalf("search over repeated 32KB messages: %d events, %v", len(resp.Events), err)
	}
	for _, r := range rec.take() {
		if r.Attempt == 1 && (r.MemoryLimit != limit || r.Threads != 1) {
			t.Errorf("retry %+v: want the whole pool on one thread", r)
		}
	}

	// Forced: the first try runs out, the retry has the whole pool.
	var mu sync.Mutex
	var seen []query.StmtRecord
	query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		mu.Lock()
		seen = append(seen, r)
		mu.Unlock()
		if r.Attempt == 0 {
			return query.ForcedOOM
		}
		return nil
	})
	if _, err := e.exec.Run(e.ctx, sealedReq(t, "needle", from, to)); err != nil {
		t.Fatal(err)
	}
	retried := false
	for _, r := range seen {
		if r.Attempt == 1 {
			retried = true
			if r.MemoryLimit != limit || r.Threads != 1 {
				t.Errorf("retry %+v: want the whole pool (%d) on one thread", r, limit)
			}
		}
	}
	if !retried {
		t.Error("no retry recorded")
	}
}

// Test 4: a request's later statement waits on its context alone, even
// past the first statement's cap with more than a page queued.
func TestSealedReads_LaterStatementWaits(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.hour(13, 300, 1024, nil)
	if err := e.exec.SetSealedReads(query.SealedReadOptions{Limit: 64_000_000, MaxThreads: 1, Floor: 64_000_000, FirstWait: 50 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	keysIn, keysOut := make(chan struct{}), make(chan struct{})
	holdIn, holdOut := make(chan struct{}), make(chan struct{})
	var holding, first atomic.Bool
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		switch {
		case r.Segment == "202605121000" && first.CompareAndSwap(false, true):
			close(keysIn)
			<-keysOut
		case r.Segment == "202605121300" && holding.CompareAndSwap(false, true):
			close(holdIn)
			<-holdOut
		}
		return nil
	}))
	search := make(chan error, 1)
	go func() {
		// An attribute filter: a keys query, then a fetch.
		_, err := e.exec.Run(e.ctx, sealedReq(t, "@k:v3", hm(10, 0), hm(10, 59)))
		search <- err
	}()
	<-keysIn
	counts := make(chan error, 6)
	for i := 0; i < 6; i++ {
		go func() {
			_, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", hm(13, 0), hm(14, 0)), 0)
			counts <- err
		}()
	}
	for e.exec.SealedPoolWaitersForTest() < 6 {
		select {
		case err := <-counts:
			t.Fatalf("a count returned while the pool was held: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	close(keysOut) // the search's first statement ends; a count takes the pool
	<-holdIn
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-search:
		t.Fatalf("the search's fetch gave up while it waited: %v", err)
	default:
	}
	close(holdOut)
	if err := <-search; err != nil {
		t.Fatalf("search: %v", err)
	}
	for i := 0; i < 6; i++ {
		if err := <-counts; err != nil && !errors.Is(err, query.ErrSealedReadsBusy) {
			t.Error(err)
		}
	}
}

// Test 6: an export statement that runs out of memory after the export's
// first byte fails the export with query_out_of_memory, without a retry
// and without handing on a row twice.
func TestSealedReads_ExportOutOfMemoryPastFirstByte(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(256_000_000, 2)
	t.Cleanup(query.SetExportWindowForTest(1, 64<<10))
	var exports atomic.Int64
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if r.Form == "export" && exports.Add(1) >= 2 {
			return query.ForcedOOM
		}
		return nil
	}))
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Limit = 1000
	req.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
	seen := map[string]bool{}
	n, err := e.exec.Stream(e.ctx, req, query.StreamAll, func(ev query.ResultEvent) error {
		if seen[ev.Message.String] {
			t.Errorf("row %q handed on twice", ev.Message.String)
		}
		seen[ev.Message.String] = true
		return nil
	})
	if !errors.Is(err, query.ErrSealedReadOutOfMemory) {
		t.Fatalf("export: %v, want query_out_of_memory", err)
	}
	if n == 0 || n >= 300 {
		t.Errorf("%d rows before the failure, want some", n)
	}
	if got := exports.Load(); got != 2 {
		t.Errorf("%d export statements, want 2 (no retry after the first byte)", got)
	}
}

// Test 9: unique-per-row host and attributes.request_id at an explicit
// 64MB pool are approximate, their estimate within 10% of the segment's
// true distinct count, and the planted values that cover half the rows
// shown with their exact counts. An hour of the fixture holds 14,400
// rows, so the exact threshold is lowered to 1,000 distinct values for
// the approximate form to run.
func TestSealedFacet_HighCardinality(t *testing.T) {
	if testing.Short() {
		t.Skip("14,000-row fixture")
	}
	const rows, hitters = 14_000, 20
	t.Cleanup(query.SetFacetExactMaxForTest(1000))
	e := newSealedEnv(t)
	pad := strings.Repeat("w", 900)
	e.hour(10, rows, 0, func(i int) ingest.Event {
		v := fmt.Sprintf("u-%06d", i)
		if i%2 == 0 {
			v = fmt.Sprintf("hot-%02d", (i/2)%hitters)
		}
		return ingest.Event{
			Service: "api", Level: "info", Source: "default", Host: v,
			Message:    fmt.Sprintf("m%06d %s", i, pad),
			Attributes: map[string]any{"request_id": v},
		}
	})
	e.pool(64_000_000, 2)
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "host", Field: "host", CardinalityCap: 50}, {Name: "rid", Field: "attributes.request_id", CardinalityCap: 50}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	distinct := float64(rows/2 + hitters)
	for _, name := range []string{"host", "rid"} {
		fr := resp.Facets[name]
		if fr.Unavailable != "" || !fr.Approximate || !fr.Truncated {
			t.Fatalf("%s: %+v", name, fr)
		}
		if d := float64(fr.DistinctEstimate); d < 0.9*distinct || d > 1.1*distinct {
			t.Errorf("%s: estimate %d, want within 10%% of %d", name, fr.DistinctEstimate, int(distinct))
		}
		got := map[string]int64{}
		for _, v := range fr.Values {
			got[v.Value] = v.Count
		}
		for h := 0; h < hitters; h++ {
			if c := got[fmt.Sprintf("hot-%02d", h)]; c != rows/2/hitters {
				t.Errorf("%s: hot-%02d count %d, want %d", name, h, c, rows/2/hitters)
			}
		}
	}
}

// Test 20: 9,000 distinct 1KB values are counted exactly at 64MB (under
// facetExactMaxDistinct), and the approximate form's first pass at
// K = 1,001 over them runs at 64MB too.
func TestSealedFacets_LongValuesAt64MB(t *testing.T) {
	if testing.Short() {
		t.Skip("9,000 1KB values")
	}
	const rows = 9000
	e := newSealedEnv(t)
	long := strings.Repeat("v", 1000)
	e.hour(10, rows, 0, func(i int) ingest.Event {
		return ingest.Event{
			Service: "api", Level: "info", Source: "default", Message: fmt.Sprintf("m%05d", i),
			Attributes: map[string]any{"v": fmt.Sprintf("%05d-%s", i, long)},
		}
	})
	e.pool(64_000_000, 1)
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "v", Field: "attributes.v", CardinalityCap: 1000}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if fr := resp.Facets["v"]; fr.Unavailable != "" || fr.Approximate || len(fr.Values) != 1000 || fr.TruncatedCount != rows {
		t.Errorf("exact under the threshold: unavailable %q, approximate %v, %d values, of %d", fr.Unavailable, fr.Approximate, len(fr.Values), fr.TruncatedCount)
	}
	t.Cleanup(query.SetFacetExactMaxForTest(100))
	resp, err = e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if fr := resp.Facets["v"]; fr.Unavailable != "" || !fr.Approximate || len(fr.Values) != 1000 {
		t.Errorf("K = 1,001: unavailable %q, approximate %v, %d values", fr.Unavailable, fr.Approximate, len(fr.Values))
	}
}

// Test 20: a promoted attribute faceted over a segment sealed before
// the promotion (JSON), one sealed after it (a typed column) and the
// open segment gives one entry a value with the counts summed, exact and
// approximate alike.
func TestSealedFacets_PromotedMixedLayouts(t *testing.T) {
	fx := newPromotedFixture(t)
	if err := fx.exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000}); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{"200": 3, "404": 3, "500": 3, "503": 3, "1000": 3}
	for _, exactMax := range []int64{10_000, 0} {
		restore := query.SetFacetExactMaxForTest(exactMax)
		req := allWindows
		req.Facets = []query.FacetSpec{{Name: "s", Field: "attributes.status", CardinalityCap: 50}}
		resp, err := fx.exec.Run(t.Context(), req)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		fr := resp.Facets["s"]
		got := map[string]int64{}
		for _, v := range fr.Values {
			if _, dup := got[v.Value]; dup {
				t.Errorf("exact max %d: value %s listed twice", exactMax, v.Value)
			}
			got[v.Value] = v.Count
		}
		if fmt.Sprint(got) != fmt.Sprint(want) || fr.Approximate != (exactMax == 0) {
			t.Errorf("exact max %d: %v (approximate %v), want %v", exactMax, got, fr.Approximate, want)
		}
	}
}

// Test 22: a facet whose statement runs out of memory is retried on its
// own with the whole pool where that is more than the shared grant (two
// tries), and not where the shared grant already was the whole pool on
// one thread (one try); either way it is unavailable alone. An open
// segment's facet statement that runs out is not retried, and a value
// suggestion's facet reports out_of_memory too.
func TestSealedFacets_OutOfMemoryRetry(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	from, to := hm(10, 0), hm(11, 0)
	var mu sync.Mutex
	tries := map[string]int{}
	t.Cleanup(query.SetFacetStmtHookForTest(func(seg, form string) error {
		if form != "facet_approx" {
			return nil
		}
		mu.Lock()
		tries[seg]++
		mu.Unlock()
		return query.ForcedOOM
	}))
	run := func(name string) query.Response {
		t.Helper()
		req := sealedReq(t, "", from, to)
		req.Facets = []query.FacetSpec{{Name: name, Field: "attributes.k", CardinalityCap: 10}, {Name: "service", Field: "service", CardinalityCap: 10}}
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	for _, c := range []struct {
		limit int64
		tries int
	}{{256_000_000, 2}, {64_000_000, 1}} {
		e.pool(c.limit, 2)
		mu.Lock()
		clear(tries)
		mu.Unlock()
		resp := run("k")
		if resp.Facets["k"].Unavailable != query.FacetOutOfMemory || len(resp.Facets["service"].Values) != 2 || len(resp.Events) != 100 {
			t.Errorf("pool %d: facets %+v, %d events", c.limit, resp.Facets, len(resp.Events))
		}
		mu.Lock()
		if got := tries["202605121000"]; got != c.tries {
			t.Errorf("pool %d: %d tries, want %d", c.limit, got, c.tries)
		}
		mu.Unlock()
	}
	if fr := run("_suggest").Facets["_suggest"]; fr.Unavailable != query.FacetOutOfMemory {
		t.Errorf("suggestion facet %+v, want out_of_memory", fr)
	}

	// An open segment: one try.
	e.now = hm(12, 30)
	if err := e.mgr.Flush(e.ctx, []ingest.Event{{Timestamp: hm(12, 1), Service: "api", Level: "info", Source: "default", Message: "m", Rest: "m", Attributes: map[string]any{"k": "v1"}}}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	clear(tries)
	mu.Unlock()
	req := sealedReq(t, "", hm(12, 0), hm(13, 0))
	req.Facets = []query.FacetSpec{{Name: "k", Field: "attributes.k", CardinalityCap: 10}, {Name: "service", Field: "service", CardinalityCap: 10}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Facets["k"].Unavailable != query.FacetOutOfMemory || len(resp.Facets["service"].Values) != 1 {
		t.Errorf("open segment facets %+v", resp.Facets)
	}
	mu.Lock()
	if got := tries["202605121200"]; got != 1 {
		t.Errorf("open segment: %d tries, want 1", got)
	}
	mu.Unlock()
}

// Test 23: aggregations take the 64MB floor for their first thread and
// their footer need for each further one, so a 2-thread aggregation
// fits beside the floor where the floor twice would not; a keys query
// with an unpromoted attribute filter takes the floor and an unfiltered
// one its need; at a 64MB pool two requests' statements alternate.
func TestSealedReads_AggregationGrants(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.hour(11, 300, 1024, nil)
	const floor = 64_000_000
	e.pool(110_000_000, 2)
	rec := recordStmts(t)
	from, to := hm(10, 0), hm(12, 0)
	if _, err := e.exec.Histogram(e.ctx, sealedReq(t, "needle", from, to)); err != nil {
		t.Fatal(err)
	}
	for _, r := range rec.take() {
		// Each segment has 1 row group, so 1 thread: the floor.
		if r.Form != "histogram" || r.MemoryLimit != max(floor, r.Need)+footerAdd(r) {
			t.Errorf("histogram statement %+v: want max(floor, need) and the footer", r)
		}
	}
	for q, wantFloor := range map[string]bool{"@k:v3": true, "": false} {
		if _, err := e.exec.Run(e.ctx, sealedReq(t, q, from, to)); err != nil {
			t.Fatal(err)
		}
		for _, r := range rec.take() {
			if r.Form != "keys" {
				continue
			}
			if wantFloor && r.MemoryLimit < floor || !wantFloor && r.MemoryLimit != r.Need+footerAdd(r) {
				t.Errorf("keys query for %q: %+v", q, r)
			}
		}
	}

	// Two requests at a 64MB pool: their statements alternate.
	e.pool(floor, 2)
	var mu sync.Mutex
	var order []string
	gate := make(chan struct{})
	var first atomic.Bool
	query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if first.CompareAndSwap(false, true) {
			<-gate
		}
		mu.Lock()
		order = append(order, r.Segment)
		mu.Unlock()
		return nil
	})
	var wg sync.WaitGroup
	for _, h := range []int{10, 11} {
		wg.Add(1)
		go func(h int) {
			defer wg.Done()
			req := sealedReq(t, "", hm(h, 0), hm(h+1, 0))
			req.Facets = []query.FacetSpec{{Name: "service", Field: "service"}, {Name: "level", Field: "level"}}
			if _, err := e.exec.Run(e.ctx, req); err != nil {
				t.Error(err)
			}
		}(h)
	}
	for e.exec.SealedPoolWaitersForTest() < 1 {
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()
	// The first statement held the pool until both requests queued;
	// after it, neither request runs two statements in a row while the
	// other has one waiting.
	switches := 0
	for i := 1; i < len(order); i++ {
		if order[i] != order[i-1] {
			switches++
		}
	}
	if switches < 2 {
		t.Errorf("statement order %v: the requests did not alternate", order)
	}
}

// R2-3 (#173 review round 2): out-of-memory retries are counted in
// logpond_sealed_read_out_of_memory_total, retried="true" for each retry
// and retried="false" for each statement whose retry ran out too, so a
// soak can watch how often the whole-pool retry runs.
func TestSealedReads_OutOfMemoryCounted(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	m := metrics.New(metrics.Options{})
	if err := e.exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000, Observer: metrics.SealedReadObserver{M: m}}); err != nil {
		t.Fatal(err)
	}
	counted := func(retried string) float64 {
		mfs, err := m.Registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, mf := range mfs {
			if mf.GetName() != "logpond_sealed_read_out_of_memory_total" {
				continue
			}
			for _, mt := range mf.GetMetric() {
				for _, l := range mt.GetLabel() {
					if l.GetName() == "retried" && l.GetValue() == retried {
						return mt.GetCounter().GetValue()
					}
				}
			}
		}
		return 0
	}
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	// The first try runs out; the whole-pool retry reads.
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if r.Attempt == 0 {
			return query.ForcedOOM
		}
		return nil
	}))
	if _, err := e.exec.Histogram(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if counted("true") != 1 || counted("false") != 0 {
		t.Errorf("after a retry that read: retried=true %v, false %v; want 1 and 0", counted("true"), counted("false"))
	}
	// Both tries run out.
	query.SetSealedStmtHookForTest(func(query.StmtRecord) error { return query.ForcedOOM })
	if _, err := e.exec.Histogram(e.ctx, req); !errors.Is(err, query.ErrSealedReadOutOfMemory) {
		t.Fatalf("histogram: %v, want query_out_of_memory", err)
	}
	if counted("true") != 2 || counted("false") != 1 {
		t.Errorf("after a retry that ran out: retried=true %v, false %v; want 2 and 1", counted("true"), counted("false"))
	}
}

// R2-4 (#173 review round 2): when the exact set (service, level and
// source in one statement) runs out of memory even alone with the whole
// pool, each field is retried on its own, so only the one that runs out
// again is unavailable.
func TestSealedFacets_ExactSetSplits(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.pool(256_000_000, 2)
	var sets atomic.Int64
	t.Cleanup(query.SetFacetStmtHookForTest(func(seg, form string) error {
		// The set's statement and the first single-field one run out.
		if form == "facet" && sets.Add(1) <= 3 {
			return query.ForcedOOM
		}
		return nil
	}))
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "level", Field: "level", CardinalityCap: 10}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	// Shared try and whole-pool retry of the set, then service alone runs
	// out; level alone reads.
	if resp.Facets["service"].Unavailable != query.FacetOutOfMemory {
		t.Errorf("service: %+v, want out_of_memory", resp.Facets["service"])
	}
	if fr := resp.Facets["level"]; fr.Unavailable != "" || len(fr.Values) != 1 {
		t.Errorf("level: %+v, want its one value", fr)
	}
}

// R3-1 (#173 review round 3): with no sealed-read pool, a facet
// statement that runs out of memory makes its facets unavailable rather
// than retrying with a pool that is not there.
func TestSealedFacets_OutOfMemoryWithoutPool(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	t.Cleanup(query.SetFacetStmtHookForTest(func(seg, form string) error {
		if form == "facet" {
			return query.ForcedOOM
		}
		return nil
	}))
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "level", Field: "level", CardinalityCap: 10}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"service", "level"} {
		if resp.Facets[name].Unavailable != query.FacetOutOfMemory {
			t.Errorf("%s: %+v, want out_of_memory", name, resp.Facets[name])
		}
	}
}

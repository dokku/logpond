package query_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// #240: a search's first facet pass is one statement per segment,
// facet_scan, which evaluates the filter once. These tests keep the
// search apart from the facets (no fold, #269), so every sample segment
// takes facet_scan's path; fold_test.go covers the fold.

// facetForms records the facet statements a request runs.
type facetForms struct {
	mu   sync.Mutex
	seen []string
	// segs is each statement's segment, by seen's index.
	segs []string
	// fail, when set, gives a statement's error by form.
	fail func(form string) error
}

func recordFacetForms(t *testing.T) *facetForms {
	t.Helper()
	f := &facetForms{}
	t.Cleanup(query.SetFacetStmtHookForTest(func(seg, form string) error {
		f.mu.Lock()
		f.seen = append(f.seen, form)
		f.segs = append(f.segs, seg)
		fail := f.fail
		f.mu.Unlock()
		if fail != nil {
			return fail(form)
		}
		return nil
	}))
	return f
}

// take is the forms run since the last take, in order.
func (f *facetForms) take() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := strings.Join(f.seen, ",")
	f.seen, f.segs = nil, nil
	return s
}

// counts is how many statements of each form ran since the last take,
// which it is.
func (f *facetForms) counts() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int{}
	for _, s := range f.seen {
		out[s]++
	}
	f.seen, f.segs = nil, nil
	return out
}

// bySegment is the forms run since the last take, by segment, which it
// is.
func (f *facetForms) bySegment() map[string][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string][]string{}
	for i, s := range f.seen {
		out[f.segs[i]] = append(out[f.segs[i]], s)
	}
	f.seen, f.segs = nil, nil
	return out
}

func (f *facetForms) failWith(fn func(form string) error) {
	f.mu.Lock()
	f.fail = fn
	f.mu.Unlock()
}

// failForms makes the named forms run out of memory.
func failForms(forms ...string) func(string) error {
	return func(form string) error {
		for _, f := range forms {
			if f == form {
				return query.ForcedOOM
			}
		}
		return nil
	}
}

// allAvailable fails the test for any facet that is unavailable.
func allAvailable(t *testing.T, label string, facets map[string]query.FacetResult) {
	t.Helper()
	for name, fr := range facets {
		if fr.Unavailable != "" {
			t.Errorf("%s: facet %s unavailable (%s)", label, name, fr.Unavailable)
		}
	}
}

// sameFacets fails the test when got and want differ.
func sameFacets(t *testing.T, label string, got, want map[string]query.FacetResult) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %+v\nwant %+v", label, got, want)
	}
}

// separately runs req with today's separate statements alone.
func separately(t *testing.T, exec *query.Executor, req query.Request) map[string]query.FacetResult {
	t.Helper()
	defer query.SetFacetScanOffForTest(true)()
	resp, err := exec.Run(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp.Facets
}

// flushOpen writes events into hour 12, left open.
func (e *sealedEnv) flushOpen(evs []ingest.Event) {
	e.t.Helper()
	e.now = hm(12, 30)
	for i := range evs {
		evs[i].Timestamp = hm(12, 0).Add(time.Duration(i) * time.Second)
		if evs[i].RawLine() == "" {
			evs[i].Rest = evs[i].Message
		}
	}
	if err := e.mgr.Flush(e.ctx, evs); err != nil {
		e.t.Fatal(err)
	}
}

// openNeedles is n open events holding "needle", k one of kinds values.
func openNeedles(n, kinds int) []ingest.Event {
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{Service: "api", Level: "warn", Source: "default", Message: fmt.Sprintf("o%04d needle", i),
			Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%kinds)}}
	}
	return evs
}

// Two sealed hours and the open one, with a term: one facet_scan per
// segment and nothing else, the same facets as today's statements, with
// every value counted (exact by estimate) and over the threshold (each
// segment's own top list holds every candidate).
func TestFacetScan_SameAsSeparateStatements(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.hour(11, 300, 256, nil)
	e.flushOpen(openNeedles(60, 3))
	e.pool(256_000_000, 1)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(13, 0))
	req.Facets = []query.FacetSpec{
		{Name: "service", Field: "service", CardinalityCap: 10},
		{Name: "level", Field: "level", CardinalityCap: 10},
		{Name: "host", Field: "host", CardinalityCap: 10},
		{Name: "k", Field: "attributes.k", CardinalityCap: 10},
	}
	for _, exactMax := range []int64{10_000, 20} {
		restore := query.SetFacetExactMaxForTest(exactMax)
		want := separately(t, e.exec, req)
		forms.take()
		resp, err := e.exec.Run(e.ctx, req)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.take(); got != "facet_scan,facet_scan,facet_scan" {
			t.Errorf("exact max %d: statements %s, want one facet_scan a segment", exactMax, got)
		}
		allAvailable(t, fmt.Sprintf("exact max %d", exactMax), resp.Facets)
		sameFacets(t, fmt.Sprintf("exact max %d", exactMax), resp.Facets, want)
		if k := resp.Facets["k"]; k.Approximate != (exactMax == 20) || len(k.Values) != 10 {
			t.Errorf("exact max %d: k %+v", exactMax, k)
		}
	}
}

// countsHour seals hour h with values v<off>..v<off+n-1> of attributes.k,
// v<off+j> on 10(j+1) rows, every message holding "needle".
func (e *sealedEnv) countsHour(h, off, n int) {
	var ks []string
	for j := 0; j < n; j++ {
		for r := 0; r < 10*(j+1); r++ {
			ks = append(ks, fmt.Sprintf("v%d", off+j))
		}
	}
	e.hour(h, len(ks), 0, func(i int) ingest.Event {
		return ingest.Event{Service: "api", Level: "info", Source: "default", Message: fmt.Sprintf("m%05d needle", i),
			Attributes: map[string]any{"k": ks[i], "i": i}}
	})
}

// Over the threshold on several segments whose top lists differ, a
// segment whose own top list misses a candidate gets today's candidate
// statement; the open segment, under the threshold, gives the
// candidates by lookup. One segment alone needs facet_scan only. Every
// count has a gap, K is 5 and the pool one thread, so approx_top_k's
// lists do not vary between runs.
func TestFacetScan_CandidateStatements(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	t.Cleanup(query.SetFacetTopKForTest(5))
	t.Cleanup(query.SetFacetExactMaxForTest(5))
	e := newSealedEnv(t)
	e.countsHour(10, 0, 8)
	e.countsHour(11, 3, 8)
	var open []ingest.Event
	for j := 0; j < 4; j++ {
		for r := 0; r < 5*(j+1); r++ {
			open = append(open, ingest.Event{Service: "api", Level: "info", Source: "default", Message: "o needle",
				Attributes: map[string]any{"k": fmt.Sprintf("v%d", j)}})
		}
	}
	e.flushOpen(open)
	e.pool(256_000_000, 1)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(13, 0))
	req.Facets = []query.FacetSpec{{Name: "k", Field: "attributes.k", CardinalityCap: 3}}
	want := separately(t, e.exec, req)
	forms.take()
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got := forms.counts(); !reflect.DeepEqual(got, map[string]int{"facet_scan": 3, "facet_candidates": 2}) {
		t.Errorf("statements %v, want 3 facet_scan and the candidates on both sealed hours", got)
	}
	sameFacets(t, "three segments", resp.Facets, want)
	if k := resp.Facets["k"]; !k.Approximate || k.SampleSegments != 3 || len(k.Values) != 3 {
		t.Errorf("k %+v", k)
	}

	req.To = hm(10, 30)
	want = separately(t, e.exec, req)
	forms.take()
	resp, err = e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got := forms.take(); got != "facet_scan" {
		t.Errorf("one segment: statements %s, want facet_scan alone", got)
	}
	sameFacets(t, "one segment", resp.Facets, want)
}

// A filter that matches more rows than facet_scan's bound B: one
// facet_scan, whose rows are thrown away, then facet_positions (#329),
// on a sealed and an open segment, with today's results; with
// facet_positions off, today's statements.
func TestFacetScan_RowBound(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.flushOpen(openNeedles(60, 3))
	e.pool(256_000_000, 1)
	forms := recordFacetForms(t)
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 5 }))
	for _, w := range [][2]time.Time{{hm(10, 0), hm(11, 0)}, {hm(12, 0), hm(13, 0)}} {
		req := sealedReq(t, "needle", w[0], w[1])
		req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 10}}
		want := separately(t, e.exec, req)
		forms.take()
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.take(); got != "facet_scan,facet_positions" {
			t.Errorf("%s: statements %s, want facet_scan then facet_positions", w[0].Format("15:04"), got)
		}
		allAvailable(t, w[0].Format("15:04"), resp.Facets)
		sameFacets(t, w[0].Format("15:04"), resp.Facets, want)

		restore := query.SetFacetPositionsOffForTest(true)
		resp, err = e.exec.Run(e.ctx, req)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.take(); got != "facet_scan,facet,facet_approx,facet" {
			t.Errorf("%s, facet_positions off: statements %s, want facet_scan then today's", w[0].Format("15:04"), got)
		}
		sameFacets(t, w[0].Format("15:04")+", facet_positions off", resp.Facets, want)
	}
}

// A sealed try that may not spill runs facet_positions in the same
// grant (#329), never facet_scan, with the same results as one that
// may, a clause matching no row included.
func TestFacetScan_NoSpill(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	spill := atomic.Bool{}
	if err := e.exec.SetSealedReads(query.SealedReadOptions{
		Limit: 256_000_000, MaxThreads: 1, Floor: 64_000_000, TempDir: filepath.Join(e.dir, "query-tmp"),
		SpillAllowed: spill.Load,
	}); err != nil {
		t.Fatal(err)
	}
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 10}}
	var got [2]map[string]query.FacetResult
	for i, allowed := range []bool{false, true} {
		spill.Store(allowed)
		forms.take()
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		want := "facet_positions"
		if allowed {
			want = "facet_scan"
		}
		if s := forms.take(); s != want {
			t.Errorf("spill allowed %v: statements %s, want %s", allowed, s, want)
		}
		allAvailable(t, fmt.Sprint("spill allowed ", allowed), resp.Facets)
		got[i] = resp.Facets
	}
	sameFacets(t, "no spill against spill", got[0], got[1])

	spill.Store(false)
	req = sealedReq(t, "nosuchword", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 10}}
	want := separately(t, e.exec, req)
	forms.take()
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if s := forms.take(); s != "facet_positions" {
		t.Errorf("no match: statements %s, want facet_positions", s)
	}
	sameFacets(t, "no match", resp.Facets, want)
}

// oomCounter is the out-of-memory counter of m by its retried label.
func oomCounter(t *testing.T, m *metrics.Metrics, retried string) float64 {
	t.Helper()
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

// A facet_scan that runs out of memory is not retried with the whole
// pool: today's statements run, with today's retries, and only a facet
// whose own statement runs out is unavailable. The fallback is not
// counted as a sealed read out of memory.
func TestFacetScan_OutOfMemoryFallsBack(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	forms := recordFacetForms(t)
	facets := []query.FacetSpec{{Name: "k", Field: "attributes.k", CardinalityCap: 10}, {Name: "service", Field: "service", CardinalityCap: 10}}
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = facets
	m := metrics.New(metrics.Options{})
	if err := e.exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000, Observer: metrics.SealedReadObserver{M: m}}); err != nil {
		t.Fatal(err)
	}
	want := separately(t, e.exec, req)

	// facet_scan alone runs out: today's first pass and k's second pass.
	forms.failWith(failForms("facet_scan"))
	forms.take()
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got := forms.counts(); !reflect.DeepEqual(got, map[string]int{"facet_scan": 1, "facet": 2, "facet_approx": 1}) {
		t.Errorf("facet_scan out of memory: statements %v", got)
	}
	allAvailable(t, "facet_scan out of memory", resp.Facets)
	sameFacets(t, "facet_scan out of memory", resp.Facets, want)
	if oomCounter(t, m, "true") != 0 || oomCounter(t, m, "false") != 0 {
		t.Errorf("the fallback was counted: retried=true %v, false %v", oomCounter(t, m, "true"), oomCounter(t, m, "false"))
	}

	// k's first pass runs out too: retried with the whole pool where
	// that is larger than the shared grant.
	forms.failWith(failForms("facet_scan", "facet_approx"))
	for _, c := range []struct {
		limit  int64
		approx int
	}{{256_000_000, 2}, {64_000_000, 1}} {
		e.pool(c.limit, 2)
		forms.take()
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.counts(); !reflect.DeepEqual(got, map[string]int{"facet_scan": 1, "facet": 1, "facet_approx": c.approx}) {
			t.Errorf("pool %d: statements %v", c.limit, got)
		}
		if resp.Facets["k"].Unavailable != query.FacetOutOfMemory || len(resp.Facets["service"].Values) != 2 {
			t.Errorf("pool %d: facets %+v", c.limit, resp.Facets)
		}
	}

	// The open segment: no retry.
	e.flushOpen(openNeedles(1, 1))
	req = sealedReq(t, "needle", hm(12, 0), hm(13, 0))
	req.Facets = facets
	forms.failWith(nil)
	want = separately(t, e.exec, req)
	forms.failWith(failForms("facet_scan"))
	forms.take()
	if resp, err = e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := forms.counts(); !reflect.DeepEqual(got, map[string]int{"facet_scan": 1, "facet": 2, "facet_approx": 1}) {
		t.Errorf("open segment, facet_scan out of memory: statements %v", got)
	}
	sameFacets(t, "open segment, facet_scan out of memory", resp.Facets, want)
	forms.failWith(failForms("facet_scan", "facet_approx"))
	if resp, err = e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := forms.counts(); !reflect.DeepEqual(got, map[string]int{"facet_scan": 1, "facet": 1, "facet_approx": 1}) {
		t.Errorf("open segment: statements %v", got)
	}
	if resp.Facets["k"].Unavailable != query.FacetOutOfMemory || len(resp.Facets["service"].Values) != 1 {
		t.Errorf("open segment facets %+v", resp.Facets)
	}
}

// After a facet_scan that runs out of memory, today's exact set still
// splits field by field when it runs out with the whole pool too.
func TestFacetScan_ExactSetSplits(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	var sets atomic.Int64
	forms.failWith(func(form string) error {
		if form == "facet_scan" || form == "facet" && sets.Add(1) <= 3 {
			return query.ForcedOOM
		}
		return nil
	})
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "level", Field: "level", CardinalityCap: 10}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got := forms.take(); got != "facet_scan,facet,facet,facet,facet" {
		t.Errorf("statements %s, want facet_scan then today's set, its retry and each field", got)
	}
	if resp.Facets["service"].Unavailable != query.FacetOutOfMemory {
		t.Errorf("service: %+v, want out_of_memory", resp.Facets["service"])
	}
	if fr := resp.Facets["level"]; fr.Unavailable != "" || len(fr.Values) != 1 {
		t.Errorf("level: %+v, want its one value", fr)
	}
}

// Without a pool, a facet_scan that runs out of memory runs today's
// statements, which behave as today without one.
func TestFacetScan_OutOfMemoryWithoutPool(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "level", Field: "level", CardinalityCap: 10}}
	want := separately(t, e.exec, req)
	forms.take()
	forms.failWith(failForms("facet_scan"))
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got := forms.take(); got != "facet_scan,facet" {
		t.Errorf("statements %s", got)
	}
	sameFacets(t, "facet_scan out of memory", resp.Facets, want)
	forms.failWith(failForms("facet_scan", "facet"))
	if resp, err = e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := forms.take(); got != "facet_scan,facet" {
		t.Errorf("statements %s", got)
	}
	for _, name := range []string{"service", "level"} {
		if resp.Facets[name].Unavailable != query.FacetOutOfMemory {
			t.Errorf("%s: %+v, want out_of_memory", name, resp.Facets[name])
		}
	}
}

// A facets grant whose every try runs out (only a test hook can do
// this): facet_scan gets runSealed's own whole-pool retry, then today's
// statements get theirs, and every facet is unavailable, as today. Both
// grants count.
func TestFacetScan_GrantOutOfMemory(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	m := metrics.New(metrics.Options{})
	if err := e.exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000, Observer: metrics.SealedReadObserver{M: m}}); err != nil {
		t.Fatal(err)
	}
	var facetsTries atomic.Int64
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if r.Form == "facets" {
			facetsTries.Add(1)
			return query.ForcedOOM
		}
		return nil
	}))
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 10}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got := facetsTries.Load(); got != 4 {
		t.Errorf("%d facets tries, want 4 (facet_scan's two, then today's two)", got)
	}
	for name, fr := range resp.Facets {
		if fr.Unavailable != query.FacetOutOfMemory {
			t.Errorf("%s: %+v, want out_of_memory", name, fr)
		}
	}
	if oomCounter(t, m, "true") != 2 || oomCounter(t, m, "false") != 2 {
		t.Errorf("retried=true %v, false %v; want 2 and 2", oomCounter(t, m, "true"), oomCounter(t, m, "false"))
	}
}

// readDirs is the folders in dir.
func readDirs(dir string) []string {
	ents, _ := os.ReadDir(dir)
	var out []string
	for _, e := range ents {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

// A failed reset of insertion order after a facet_scan that would have
// read closes the request's sealed instance and throws the rows away:
// today's statements run on a new instance, in the request's spill
// folder, which stays until the request ends (#304), and the facets are
// counted once. A failed SET does the same.
func TestFacetScan_ResetFailure(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.pool(256_000_000, 2)
	tmp := filepath.Join(e.dir, "query-tmp")
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 10}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	want := resp.Facets
	if got := forms.take(); got != "facet_scan" {
		t.Fatalf("statements %s, want facet_scan", got)
	}
	var mu sync.Mutex
	var dirs [][]string
	var orders, closes []string
	t.Cleanup(query.SetFooterCloseHookForTest(func(reason string) {
		mu.Lock()
		closes = append(closes, reason)
		mu.Unlock()
	}))
	t.Cleanup(query.SetFacetConnHookForTest(func(conn *sql.Conn) {
		var v string
		if err := conn.QueryRowContext(e.ctx, "SELECT current_setting('preserve_insertion_order')::VARCHAR").Scan(&v); err != nil {
			v = err.Error()
		}
		mu.Lock()
		orders = append(orders, v)
		mu.Unlock()
	}))
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if r.Form == "facets" {
			mu.Lock()
			dirs = append(dirs, readDirs(tmp))
			mu.Unlock()
		}
		return nil
	}))
	for _, c := range []struct{ name, off, reset string }{
		{"reset", "", "RESET SESSION no_such_setting_240"},
		{"set", "SELECT no_such_column_240", ""},
	} {
		mu.Lock()
		dirs = nil
		orders = nil
		closes = nil
		mu.Unlock()
		restore := query.SetFacetUnorderedSQLForTest(c.off, c.reset)
		resp, err := e.exec.Run(e.ctx, req)
		restore()
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := forms.take(); got != "facet_scan,facet,facet_approx,facet" {
			t.Errorf("%s: statements %s, want facet_scan then today's", c.name, got)
		}
		sameFacets(t, c.name, resp.Facets, want)
		mu.Lock()
		// facet_scan's grant, today's first pass, k's second pass.
		if len(dirs) != 3 || len(dirs[0]) != 1 || !reflect.DeepEqual(dirs[0], dirs[1]) || !reflect.DeepEqual(dirs[1], dirs[2]) {
			t.Errorf("%s: spill folders at each facets grant %v, want the request's one each time", c.name, dirs)
		}
		if !reflect.DeepEqual(closes, []string{"facet_reset"}) {
			t.Errorf("%s: instance closes %v, want one facet reset", c.name, closes)
		}
		// Today's statements run with insertion order on.
		if !reflect.DeepEqual(orders, []string{"true", "true", "true"}) {
			t.Errorf("%s: preserve_insertion_order at today's statements %v, want true each time", c.name, orders)
		}
		mu.Unlock()
	}
}

// twiceSource runs every unordered open-segment read twice, as a read
// that a failed checkpoint tears is read again.
type twiceSource struct {
	*segments.Manager
	scans atomic.Int64
}

func (s *twiceSource) QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error) {
	counted := func(rows *sql.Rows) error {
		s.scans.Add(1)
		return scan(rows)
	}
	if open, err := s.Manager.QueryActiveUnordered(ctx, id, counted, sqlText, args...); err != nil || !open {
		return open, err
	}
	return s.Manager.QueryActiveUnordered(ctx, id, counted, sqlText, args...)
}

// An open-segment facet_scan whose scan runs again keeps the second
// run's rows alone: the counts are not doubled.
func TestFacetScan_RetriedScanReplaces(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.flushOpen(openNeedles(200, 7))
	src := &twiceSource{Manager: e.mgr}
	exec := query.NewExecutor(e.cat, src, nil)
	t.Cleanup(exec.Close)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(12, 0), hm(13, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 10}}
	want := separately(t, e.exec, req)
	forms.take()
	resp, err := exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got := forms.take(); got != "facet_scan" {
		t.Errorf("statements %s, want facet_scan", got)
	}
	if got := src.scans.Load(); got != 2 {
		t.Errorf("scan ran %d times, want 2", got)
	}
	sameFacets(t, "scan run twice", resp.Facets, want)
	if fr := resp.Facets["service"]; len(fr.Values) != 1 || fr.Values[0].Count != 200 {
		t.Errorf("service %+v, want api 200", fr)
	}
}

// The memory twins of the unfiltered facet tests, with a term in every
// message so m holds every row: facet_scan alone at each share of the
// limit the calibration allows (1/4, 1/6, 1/8), every facet available.
var shares = []int64{4, 6, 8}

// 6,000 distinct 1KB values at a 64MB pool, exact and approximate.
func TestFacetScan_LongValuesTwin(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	if testing.Short() {
		t.Skip("6,000 1KB values")
	}
	const rows = 6000
	e := newSealedEnv(t)
	long := strings.Repeat("v", 1000)
	e.hour(10, rows, 0, func(i int) ingest.Event {
		return ingest.Event{
			Service: "api", Level: "info", Source: "default", Message: fmt.Sprintf("m%05d needle", i),
			Attributes: map[string]any{"v": fmt.Sprintf("%05d-%s", i, long)},
		}
	})
	e.pool(64_000_000, 1)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "v", Field: "attributes.v", CardinalityCap: 1000}}
	for _, share := range shares {
		restore := query.SetFacetScanShareForTest(share)
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.take(); got != "facet_scan" {
			t.Errorf("1/%d: statements %s, want facet_scan alone: the fixture no longer fits under B", share, got)
		}
		if fr := resp.Facets["v"]; fr.Unavailable != "" || fr.Approximate || len(fr.Values) != 1000 || fr.TruncatedCount != rows {
			t.Errorf("1/%d exact: unavailable %q, approximate %v, %d values, of %d", share, fr.Unavailable, fr.Approximate, len(fr.Values), fr.TruncatedCount)
		}
		exact := query.SetFacetExactMaxForTest(100)
		resp, err = e.exec.Run(e.ctx, req)
		exact()
		restore()
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.take(); got != "facet_scan" {
			t.Errorf("1/%d K = 1,001: statements %s, want facet_scan alone", share, got)
		}
		if fr := resp.Facets["v"]; fr.Unavailable != "" || !fr.Approximate || len(fr.Values) != 1000 {
			t.Errorf("1/%d K = 1,001: unavailable %q, approximate %v, %d values", share, fr.Unavailable, fr.Approximate, len(fr.Values))
		}
	}
}

// A unique host and request id at 64MB: the planted values' exact
// counts from the segment's own top list.
func TestFacetScan_HighCardinalityTwin(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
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
			Message:    fmt.Sprintf("m%06d needle %s", i, pad),
			Attributes: map[string]any{"request_id": v},
		}
	})
	e.pool(64_000_000, 2)
	forms := recordFacetForms(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "host", Field: "host", CardinalityCap: 50}, {Name: "rid", Field: "attributes.request_id", CardinalityCap: 50}}
	for _, share := range shares {
		restore := query.SetFacetScanShareForTest(share)
		resp, err := e.exec.Run(e.ctx, req)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.take(); got != "facet_scan" {
			t.Errorf("1/%d: statements %s, want facet_scan alone: the fixture no longer fits under B", share, got)
		}
		for _, name := range []string{"host", "rid"} {
			fr := resp.Facets[name]
			if fr.Unavailable != "" || !fr.Approximate {
				t.Fatalf("1/%d %s: %+v", share, name, fr)
			}
			got := map[string]int64{}
			for _, v := range fr.Values {
				got[v.Value] = v.Count
			}
			for h := 0; h < hitters; h++ {
				if c := got[fmt.Sprintf("hot-%02d", h)]; c != rows/2/hitters {
					t.Errorf("1/%d %s: hot-%02d count %d, want %d", share, name, h, c, rows/2/hitters)
				}
			}
		}
	}
}

// A promoted attribute over a segment sealed before the promotion, one
// sealed after it and the open segment: one facet_scan a segment, the
// counts summed, exact and approximate.
func TestFacetScan_PromotedMixedLayoutsTwin(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	fx := newPromotedFixture(t)
	if err := fx.exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000}); err != nil {
		t.Fatal(err)
	}
	forms := recordFacetForms(t)
	want := map[string]int64{"200": 3, "404": 3, "500": 3, "503": 3, "1000": 3}
	for _, share := range shares {
		for _, exactMax := range []int64{10_000, 0} {
			restoreShare := query.SetFacetScanShareForTest(share)
			restore := query.SetFacetExactMaxForTest(exactMax)
			req := allWindows
			req.Search = "row"
			req.Facets = []query.FacetSpec{{Name: "s", Field: "attributes.status", CardinalityCap: 50}}
			resp, err := fx.exec.Run(t.Context(), req)
			restore()
			restoreShare()
			if err != nil {
				t.Fatal(err)
			}
			if got := forms.take(); got != "facet_scan,facet_scan,facet_scan" {
				t.Errorf("1/%d exact max %d: statements %s, want one facet_scan a segment", share, exactMax, got)
			}
			fr := resp.Facets["s"]
			got := map[string]int64{}
			for _, v := range fr.Values {
				got[v.Value] = v.Count
			}
			if fmt.Sprint(got) != fmt.Sprint(want) || fr.Approximate != (exactMax == 0) {
				t.Errorf("1/%d exact max %d: %v (approximate %v), want %v", share, exactMax, got, fr.Approximate, want)
			}
		}
	}
}

// A cancelled request's facet_scan returns the context's error.
func TestFacetScan_Cancelled(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.pool(256_000_000, 1)
	ctx, cancel := context.WithCancel(e.ctx)
	forms := recordFacetForms(t)
	forms.failWith(func(form string) error {
		if form == "facet_scan" {
			cancel()
		}
		return nil
	})
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}}
	if _, err := e.exec.Run(ctx, req); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled facets: %v, want context.Canceled", err)
	}
}

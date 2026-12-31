package query_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/segments"
)

// #173: every read of a sealed segment takes its memory from one pool.

type sealedEnv struct {
	t    *testing.T
	ctx  context.Context
	dir  string
	cat  *catalog.Catalog
	mgr  *segments.Manager
	exec *query.Executor
	now  time.Time
}

func newSealedEnv(t *testing.T) *sealedEnv {
	t.Helper()
	e := &sealedEnv{t: t, ctx: context.Background(), dir: t.TempDir()}
	var err error
	e.cat, err = catalog.Open(e.ctx, filepath.Join(e.dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.cat.Close() })
	e.mgr, err = segments.New(segments.Options{
		DataDir: e.dir, Window: time.Hour, SealGrace: time.Second, Catalog: e.cat, MemoryLimit: "2GB",
		Now: func() time.Time { return e.now },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.mgr.Close() })
	e.exec = query.NewExecutor(e.cat, e.mgr, nil)
	t.Cleanup(e.exec.Close)
	return e
}

// pool gives the executor a sealed-read pool of limit bytes.
func (e *sealedEnv) pool(limit int64, threads int) {
	e.t.Helper()
	if err := e.exec.SetSealedReads(query.SealedReadOptions{
		Limit: limit, MaxThreads: threads, Floor: 64_000_000, TempDir: filepath.Join(e.dir, "query-tmp"),
	}); err != nil {
		e.t.Fatal(err)
	}
}

// hour stores n events of about size bytes (message and an attribute
// each) in hour h, then seals it.
func (e *sealedEnv) hour(h, n, size int, mk func(i int) ingest.Event) {
	e.t.Helper()
	e.now = hm(h, 30)
	pad := strings.Repeat("x", size/2)
	evs := make([]ingest.Event, 0, n)
	for i := 0; i < n; i++ {
		var ev ingest.Event
		if mk != nil {
			ev = mk(i)
		} else {
			ev = ingest.Event{
				Service: []string{"api", "web"}[i%2], Level: "info", Source: "default",
				Message: fmt.Sprintf("m%05d needle %s", i, pad),
				// "i" keeps every attributes value distinct: a column
				// of few distinct values is dictionary-encoded, and its
				// footer size is far under what reading it takes.
				Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%50), "i": i, "pad": pad},
			}
		}
		ev.Timestamp = time.Date(2026, 5, 12, h, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Second / 4)
		if ev.RawLine() == "" {
			ev.Rest = ev.Message
		}
		evs = append(evs, ev)
	}
	for start := 0; start < len(evs); start += 500 {
		if err := e.mgr.Flush(e.ctx, evs[start:min(start+500, len(evs))]); err != nil {
			e.t.Fatal(err)
		}
	}
	e.now = hm(h+1, 30)
	if _, err := e.mgr.SealOnce(e.ctx); err != nil {
		e.t.Fatal(err)
	}
}

func sealedReq(t *testing.T, q string, from, to time.Time) query.Request {
	t.Helper()
	res, err := parser.Parse(q)
	if err != nil {
		t.Fatal(err)
	}
	return query.Request{From: from, To: to, Filter: res.Filter, Search: res.Search, Limit: 100, MaxTimeRange: 48 * time.Hour, FacetSampleSize: 48}
}

// stmts records every sealed statement for the test.
type stmts struct {
	mu   sync.Mutex
	recs []query.StmtRecord
}

func recordStmts(t *testing.T) *stmts {
	s := &stmts{}
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		s.mu.Lock()
		s.recs = append(s.recs, r)
		s.mu.Unlock()
		return nil
	}))
	return s
}

func (s *stmts) take() []query.StmtRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.recs
	s.recs = nil
	return out
}

func forms(recs []query.StmtRecord) []string {
	var out []string
	for _, r := range recs {
		if !slices.Contains(out, r.Form) {
			out = append(out, r.Form)
		}
	}
	slices.Sort(out)
	return out
}

// Test 1: 32KB events read within the derived 32KB pool on a 16-CPU
// host; every statement's memory_limit is its threads times its need
// (or the aggregation floor) and within the pool.
func TestSealedReads_LargeEventsWithinLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("32KB fixture")
	}
	e := newSealedEnv(t)
	e.hour(10, 2100, 32<<10, nil)
	const limit = 1_073_741_824
	e.pool(limit, 16)
	rec := recordStmts(t)
	from, to := hm(10, 0), hm(11, 0)

	for _, q := range []string{"needle", "", "@k:v3"} {
		resp, err := e.exec.Run(e.ctx, sealedReq(t, q, from, to))
		if err != nil || len(resp.Events) == 0 || len(resp.TooLarge) != 0 {
			t.Fatalf("search %q: %d events, too large %v, %v", q, len(resp.Events), resp.TooLarge, err)
		}
	}
	req := sealedReq(t, "needle", from, to)
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 100}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil || len(resp.Facets["service"].Values) != 2 || len(resp.Facets["k"].Values) != 50 {
		t.Fatalf("facets: %+v, %v", resp.Facets, err)
	}
	h, err := e.exec.Histogram(e.ctx, req)
	if err != nil || h.Total != 2100 {
		t.Fatalf("histogram %d, %v", h.Total, err)
	}
	n, _, _, _, err := e.exec.Count(e.ctx, req, 0)
	if err != nil || n != 2100 {
		t.Fatalf("count %d, %v", n, err)
	}
	for _, cols := range []query.StreamColumns{query.StreamAll, query.StreamAttributes} {
		req := sealedReq(t, "", from, to)
		req.Limit = 3000
		req.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
		got, err := e.exec.Stream(e.ctx, req, cols, func(query.ResultEvent) error { return nil })
		if err != nil || got != 2100 {
			t.Fatalf("export %v: %d rows, %v", cols, got, err)
		}
	}
	s, err := e.exec.SamplePromoteFit(e.ctx, "attributes.k", 2000, 24)
	if err != nil || s.Partial || s.Sampled == 0 {
		var samples []query.StmtRecord
		for _, r := range rec.take() {
			if r.Form == "sample" {
				samples = append(samples, r)
			}
		}
		t.Fatalf("sample %+v, %v; statements %+v", s, err, samples)
	}

	recs := rec.take()
	if len(recs) == 0 {
		t.Fatal("no statements recorded")
	}
	for _, r := range recs {
		if r.MemoryLimit <= 0 || r.MemoryLimit > limit || r.Threads < 1 || r.MemoryLimit < r.Need {
			t.Errorf("statement %+v outside its grant or the pool", r)
		}
		if r.MemoryLimit%int64(r.Threads) != 0 {
			t.Errorf("statement %+v: memory_limit is not threads × a per-thread grant", r)
		}
	}
	// The match cache's holds stay granted (#269); nothing else does.
	if got, held := e.exec.SealedPoolInUseForTest(), e.exec.SealedPoolHeldForTest(); got != held {
		t.Errorf("pool in use after every read: %d, of which the match cache holds %d", got, held)
	}
}

// #359: a term's count on a file of 32KB events, whose chunks are tens
// of MB, is granted its row-group boundary peak on its first try, not
// its need; in a pool between the two the first try takes the whole
// pool on one thread, with its string vectors' room under it where that
// still leaves its need (not on this file, whose vectors are more than
// the gap between the need and the peak).
func TestSealedReads_BoundaryPeak(t *testing.T) {
	if testing.Short() {
		t.Skip("32KB fixture")
	}
	e := newSealedEnv(t)
	e.hour(10, 2100, 32<<10, nil)
	e.pool(1_073_741_824, 4)
	rec := recordStmts(t)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	if n, _, _, _, err := e.exec.Count(e.ctx, req, 0); err != nil || n != 2100 {
		t.Fatalf("count %d, %v", n, err)
	}
	var count query.StmtRecord
	for _, r := range rec.take() {
		if r.Form == "count" {
			count = r
		}
	}
	if count.Peak <= count.Need+count.Footer || count.MemoryLimit < count.Peak || count.Attempt != 0 {
		t.Fatalf("count %+v: want a first try granted its peak, over its need", count)
	}

	// A pool between the need and the peak: the first try gets it all.
	L := (count.Need + count.Footer + count.Peak) / 2
	e.pool(L, 4)
	if n, _, _, _, err := e.exec.Count(e.ctx, req, 0); err != nil || n != 2100 {
		t.Fatalf("count in a %d-byte pool: %d, %v", L, n, err)
	}
	for _, r := range rec.take() {
		if r.Form != "count" {
			continue
		}
		if r.Attempt != 0 || r.Threads != 1 || r.MemoryLimit != L || r.Limit > L || r.Limit < r.Need+r.Footer {
			t.Errorf("count in a %d-byte pool: %+v; want one first try on the whole pool, memory_limit between its need and the pool", L, r)
		}
	}
}

// #359: a statement whose file changes after its grant to one with a
// larger boundary peak waits again and runs on the new file's peak.
func TestSealedReads_BoundaryPeakRefooter(t *testing.T) {
	if testing.Short() {
		t.Skip("32KB fixture")
	}
	e := newSealedEnv(t)
	e.hour(10, 2100, 32<<10, nil)
	e.hour(11, 300, 1024, nil)
	e.pool(1_073_741_824, 4)
	const big, small = "202605121000", "202605121100"
	seg, err := e.cat.GetSegment(e.ctx, big)
	if err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(e.dir, "other.parquet")
	copyFile(t, seg.LocalPath.String, other)
	swapped := false
	defer query.SetGrantedHookForTest(func(id string) {
		if id != small || swapped {
			return
		}
		swapped = true
		if err := e.cat.MarkSegmentRehydrated(e.ctx, id, catalog.RehydrateUpdate{LocalPath: other, ParquetSHA256: "another"}); err != nil {
			t.Error(err)
		}
	})()
	rec := recordStmts(t)
	if _, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "needle", hm(10, 0), hm(12, 0)), 0); err != nil {
		t.Fatal(err)
	}
	if !swapped {
		t.Fatal("no statement was granted on hour 11")
	}
	ran := false
	for _, r := range rec.take() {
		if r.Segment != small || r.Form != "count" {
			continue
		}
		ran = true
		if r.Peak <= r.Need+r.Footer || r.MemoryLimit < r.Peak || r.Attempt != 0 {
			t.Errorf("count on the swapped file %+v: want its peak granted on the first try", r)
		}
	}
	if !ran {
		t.Error("no count ran on hour 11")
	}
	if inUse, held := e.exec.SealedPoolInUseForTest(), e.exec.SealedPoolHeldForTest(); inUse != held {
		t.Errorf("pool in use after the reads: %d, of which the match cache holds %d", inUse, held)
	}
}

// Test 5: a 32KB segment at a 128MB pool is skipped and named for
// search, histogram and count, fails before its first byte for an
// export (sorted by time and the legacy path), and leaves a partial
// sample.
func TestSealedReads_TooLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("32KB fixture")
	}
	e := newSealedEnv(t)
	e.hour(10, 2100, 32<<10, nil)
	e.pool(128_000_000, 4)
	from, to := hm(10, 0), hm(11, 0)

	resp, err := e.exec.Run(e.ctx, sealedReq(t, "needle", from, to))
	if err != nil || len(resp.Events) != 0 || len(resp.TooLarge) != 1 || resp.TooLarge[0].ID != "202605121000" {
		t.Fatalf("search: %d events, too large %+v, %v", len(resp.Events), resp.TooLarge, err)
	}
	if msg := query.TooLargeMessage(resp.TooLarge, 128_000_000); !strings.Contains(msg, "202605121000") || !strings.Contains(msg, "memory_limits.sealed_reads") {
		t.Errorf("message %q", msg)
	}
	h, err := e.exec.Histogram(e.ctx, sealedReq(t, "", from, to))
	if err != nil {
		t.Fatal(err)
	}
	// Aggregations need only the timestamp: they still run.
	if h.Total != 2100 || len(h.TooLarge) != 0 {
		t.Errorf("histogram total %d, too large %v", h.Total, h.TooLarge)
	}
	ctx, coll := query.WithUnavailable(e.ctx)
	n, _, _, _, err := e.exec.Count(ctx, sealedReq(t, "needle", from, to), 0)
	if err != nil || n != 0 || len(coll.TooLarge()) != 1 {
		t.Errorf("count with a term: %d, too large %v, %v", n, coll.TooLarge(), err)
	}
	for _, sort := range []string{"timestamp", "service"} {
		req := sealedReq(t, "", from, to)
		req.Sort = []query.SortKey{{Field: sort, Order: "desc"}}
		x, err := e.exec.PrepareExport(e.ctx, req)
		if err == nil {
			x.Close()
		}
		if !errors.Is(err, query.ErrSegmentTooLarge) {
			t.Errorf("export sorted by %s: %v, want segment_too_large", sort, err)
		}
	}
	s, err := e.exec.SamplePromoteFit(e.ctx, "attributes.k", 2000, 24)
	if err != nil || !s.Partial || s.Sampled != 0 {
		t.Errorf("sample %+v, %v", s, err)
	}
}

// Tests 19 and 23: unfiltered and attribute-only searches read keys
// first and fetch the page; a term or a message filter reads full rows.
// Aggregations take at least the 64MB floor a thread; fetches their
// need.
func TestSealedReads_StatementForms(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.hour(11, 300, 1024, nil)
	from, to := hm(10, 0), hm(12, 0)
	cases := []struct {
		q    string
		want []string
	}{
		{"", []string{"fetch", "keys"}},
		{"@k:v3", []string{"fetch", "keys"}},
		{"needle", []string{"full_row"}},
		{"message:m00001*", []string{"full_row"}},
	}
	want := map[string][]string{}
	for _, tc := range cases {
		resp, err := e.exec.Run(e.ctx, sealedReq(t, tc.q, from, to))
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range resp.Events {
			want[tc.q] = append(want[tc.q], ev.Message.String)
		}
	}
	e.pool(256_000_000, 2)
	rec := recordStmts(t)
	for _, tc := range cases {
		resp, err := e.exec.Run(e.ctx, sealedReq(t, tc.q, from, to))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, ev := range resp.Events {
			got = append(got, ev.Message.String)
		}
		if !slices.Equal(got, want[tc.q]) {
			t.Errorf("%q: pool results differ from unbounded ones", tc.q)
		}
		recs := rec.take()
		if f := forms(recs); !slices.Equal(f, tc.want) {
			t.Errorf("%q: forms %v, want %v", tc.q, f, tc.want)
		}
		for _, r := range recs {
			if r.Form == "fetch" && r.MemoryLimit != int64(r.Threads)*r.Need+footerAdd(r) {
				t.Errorf("%q: fetch grant %+v is not threads × need and the footer", tc.q, r)
			}
		}
	}
	if _, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", from, to), 0); err != nil {
		t.Fatal(err)
	}
	for _, r := range rec.take() {
		if r.Form != "count" || r.Threads != 1 || r.MemoryLimit < 64_000_000 {
			t.Errorf("count statement %+v: want one thread at the 64MB floor or more", r)
		}
	}
}

// Test 6: a statement that runs out of memory is retried once on one
// thread, with no double count; a second failure is query_out_of_memory.
func TestSealedReads_OutOfMemory(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(256_000_000, 2)
	from, to := hm(10, 0), hm(11, 0)

	var mu sync.Mutex
	var seen []query.StmtRecord
	restore := query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		mu.Lock()
		seen = append(seen, r)
		mu.Unlock()
		if r.Attempt == 0 {
			return query.ForcedOOM
		}
		return nil
	})
	// The done hook sees each statement that ran: the retries, on one
	// thread at the whole pool (#359).
	var done []query.StmtDone
	restoreDone := query.SetSealedStmtDoneHookForTest(func(d query.StmtDone) {
		mu.Lock()
		done = append(done, d)
		mu.Unlock()
	})
	defer restoreDone()
	h, err := e.exec.Histogram(e.ctx, sealedReq(t, "", from, to))
	if err != nil || h.Total != 300 {
		t.Fatalf("histogram after a retry: %d, %v", h.Total, err)
	}
	n, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", from, to), 0)
	if err != nil || n != 300 {
		t.Fatalf("count after a retry: %d, %v", n, err)
	}
	resp, err := e.exec.Run(e.ctx, sealedReq(t, "needle", from, to))
	if err != nil || len(resp.Events) != 100 {
		t.Fatalf("search after a retry: %d, %v", len(resp.Events), err)
	}
	mu.Lock()
	for _, r := range seen {
		if r.Attempt == 1 && r.Threads != 1 {
			t.Errorf("retry %+v not on one thread", r)
		}
	}
	if len(done) == 0 {
		t.Error("the done hook saw no statement")
	}
	for _, d := range done {
		if d.Attempt != 1 || d.Threads != 1 || d.Limit == 0 || d.Err != nil || d.Form == "" {
			t.Errorf("done %+v: want a retry on one thread with its limit, without an error", d)
		}
	}
	mu.Unlock()
	restore()
	restoreDone()

	// Both warnings carry the first line of DuckDB's error, without its
	// list of possible solutions (#359).
	var logs syncBuffer
	e.exec = query.NewExecutor(e.cat, e.mgr, slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(e.exec.Close)
	e.pool(256_000_000, 2)
	// A forced error shaped like DuckDB's: a first line, then its list
	// of possible solutions.
	multi := errors.New("Out of Memory Error: forced by a test\n\nPossible solutions:\n* Reducing the number of threads (SET threads=X)")
	t.Cleanup(query.SetSealedStmtHookForTest(func(query.StmtRecord) error { return multi }))
	if _, err := e.exec.Run(e.ctx, sealedReq(t, "needle", from, to)); !errors.Is(err, query.ErrSealedReadOutOfMemory) {
		t.Fatalf("second failure: %v, want query_out_of_memory", err)
	}
	out := logs.String()
	for _, msg := range []string{"sealed read ran out of memory; retrying on one thread with the whole pool", "sealed read ran out of memory\""} {
		i := strings.Index(out, msg)
		if i < 0 {
			t.Fatalf("no %q warning in %s", msg, out)
		}
		line, _, _ := strings.Cut(out[i:], "\n")
		if !strings.Contains(line, `error="Out of Memory Error: forced by a test"`) || strings.Contains(line, "Possible solutions") {
			t.Errorf("warning without the first line of DuckDB's error alone: %s", line)
		}
	}
}

// syncBuffer is a bytes.Buffer safe for a logger's concurrent writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Test 4: a request's first statement that waits past its cap keeps
// waiting while a page's worth of requests (up to four others) is queued,
// and gets ErrSealedReadsBusy when more are (the user's decision after
// the droplet runs).
func TestSealedReads_Busy(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	if err := e.exec.SetSealedReads(query.SealedReadOptions{Limit: 64_000_000, MaxThreads: 1, Floor: 64_000_000, FirstWait: 50 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	from, to := hm(10, 0), hm(11, 0)
	var block atomic.Bool
	entered, leave := make(chan struct{}, 1), make(chan struct{})
	t.Cleanup(query.SetSealedStmtHookForTest(func(query.StmtRecord) error {
		if block.CompareAndSwap(true, false) {
			entered <- struct{}{}
			<-leave
		}
		return nil
	}))
	count := func(out chan<- error) {
		_, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", from, to), 0)
		out <- err
	}
	for _, c := range []struct {
		name    string
		waiters int
		busy    bool
	}{{"a page alone", 4, false}, {"two pages", 6, true}} {
		block.Store(true)
		leave = make(chan struct{})
		holder := make(chan error, 1)
		go count(holder)
		<-entered
		out := make(chan error, c.waiters)
		for i := 0; i < c.waiters; i++ {
			go count(out)
		}
		deadline := time.Now().Add(5 * time.Second)
		for e.exec.SealedPoolWaitersForTest() < c.waiters && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		// Well past the 50ms cap.
		time.Sleep(300 * time.Millisecond)
		busy := 0
	drain:
		for {
			select {
			case err := <-out:
				if !errors.Is(err, query.ErrSealedReadsBusy) {
					t.Errorf("%s: a waiter returned %v while the pool was held", c.name, err)
				}
				busy++
			default:
				break drain
			}
		}
		close(leave)
		if err := <-holder; err != nil {
			t.Fatal(err)
		}
		for i := busy; i < c.waiters; i++ {
			if err := <-out; err != nil {
				if !errors.Is(err, query.ErrSealedReadsBusy) {
					t.Errorf("%s: %v", c.name, err)
				}
				busy++
			}
		}
		if c.busy != (busy > 0) {
			t.Errorf("%s: %d of %d waiters busy", c.name, busy, c.waiters)
		}
	}
}

// Tests 20-22: service is counted exactly; an attribute with 50 values
// runs the first pass then the exact count; over the threshold it is
// approximate and truncated; message is not faceted; a facet that runs
// out of memory is unavailable alone.
func TestSealedFacets_Forms(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.pool(256_000_000, 1)
	from, to := hm(10, 0), hm(11, 0)
	var mu sync.Mutex
	var seen []string
	t.Cleanup(query.SetFacetStmtHookForTest(func(_, form string) error {
		mu.Lock()
		seen = append(seen, form)
		mu.Unlock()
		return nil
	}))
	run := func(field string) query.FacetResult {
		t.Helper()
		mu.Lock()
		seen = nil
		mu.Unlock()
		req := sealedReq(t, "", from, to)
		req.Facets = []query.FacetSpec{{Name: "f", Field: field, CardinalityCap: 10}}
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp.Facets["f"]
	}
	got := func() string {
		mu.Lock()
		defer mu.Unlock()
		return strings.Join(slices.Compact(slices.Clone(seen)), ",")
	}
	if fr := run("service"); fr.Approximate || len(fr.Values) != 2 || got() != "facet" {
		t.Errorf("service: %+v, statements %s", fr, got())
	}
	if fr := run("attributes.k"); fr.Approximate || len(fr.Values) != 10 || !fr.Truncated || got() != "facet_approx,facet" {
		t.Errorf("50 values: %+v, statements %s", fr, got())
	}
	restore := query.SetFacetExactMaxForTest(20)
	fr := run("attributes.k")
	restore()
	if !fr.Approximate || !fr.Truncated || fr.DistinctEstimate < 45 || len(fr.Values) != 10 || got() != "facet_approx,facet_candidates" {
		t.Errorf("over the threshold: %+v, statements %s", fr, got())
	}
	for _, v := range fr.Values {
		if v.Count != 6 {
			t.Errorf("approximate value %+v: want its exact count 6", v)
		}
	}
	if fr := run("message"); fr.Unavailable != query.FacetNotSupported || len(fr.Values) != 0 || got() != "" {
		t.Errorf("message: %+v, statements %s", fr, got())
	}

	// One facet out of memory: unavailable alone.
	query.SetFacetStmtHookForTest(func(_, form string) error {
		if form == "facet_approx" {
			return query.ForcedOOM
		}
		return nil
	})
	req := sealedReq(t, "", from, to)
	req.Facets = []query.FacetSpec{{Name: "k", Field: "attributes.k", CardinalityCap: 10}, {Name: "service", Field: "service", CardinalityCap: 10}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil || len(resp.Events) != 100 {
		t.Fatalf("search with a facet out of memory: %d events, %v", len(resp.Events), err)
	}
	if resp.Facets["k"].Unavailable != query.FacetOutOfMemory || len(resp.Facets["service"].Values) != 2 {
		t.Errorf("facets %+v", resp.Facets)
	}
}

// Test 20's cut: 24 segments with K = 200, each with 180 local values
// and the 20 planted hitters, so approx_top_k lists every value. In big
// segment s hitter i has the distinct count 41 - (i+s) mod 20, so it
// ranks 180 + (i+s) mod 20, under every local (42 each). The small
// segment has 621 rows: hitters at 2, 140 locals at 3, 39 at 4 and one
// at 5. The test relies on 621 < 21/200 × 8,190, the score of a big
// segment's lowest local (860): every small-segment local, its rank-0
// value included, scores under every big-segment local. The union is
// 23 × 180 + 180 + 20 = 4,340, so the cut drops 244: the small
// segment's 180 locals and 64 big-segment locals (which ones depends on
// approx_top_k's order among equal counts and is not asserted). The
// hitters score about 23 × 8,190 × 10.5/200, far over any local, and
// keep their exact counts.
func TestSealedFacets_Cut(t *testing.T) {
	if testing.Short() {
		t.Skip("24 segments")
	}
	e := newSealedEnv(t)
	const big = 23
	hitterTotal := map[string]int64{}
	for s := 0; s < big+1; s++ {
		var vals []string
		if s < big {
			for l := 0; l < 180; l++ {
				for c := 0; c < 42; c++ {
					vals = append(vals, fmt.Sprintf("s%02d-l%03d", s, l))
				}
			}
			for i := 0; i < 20; i++ {
				n := 41 - (i+s)%20
				for c := 0; c < n; c++ {
					vals = append(vals, fmt.Sprintf("hit%02d", i))
				}
				hitterTotal[fmt.Sprintf("hit%02d", i)] += int64(n)
			}
		} else {
			for l := 0; l < 180; l++ {
				n := 3
				switch {
				case l == 0:
					n = 5
				case l <= 39:
					n = 4
				}
				for c := 0; c < n; c++ {
					vals = append(vals, fmt.Sprintf("small-l%03d", l))
				}
			}
			for i := 0; i < 20; i++ {
				vals = append(vals, fmt.Sprintf("hit%02d", i), fmt.Sprintf("hit%02d", i))
				hitterTotal[fmt.Sprintf("hit%02d", i)] += 2
			}
		}
		if s < big && len(vals) != 8190 || s == big && len(vals) != 621 {
			t.Fatalf("segment %d has %d rows", s, len(vals))
		}
		e.hour(s%24, len(vals), 0, func(i int) ingest.Event {
			return ingest.Event{Service: "api", Level: "info", Source: "default", Message: "m", Attributes: map[string]any{"v": vals[i]}}
		})
	}
	e.pool(64_000_000, 1)
	t.Cleanup(query.SetFacetExactMaxForTest(100))
	var union, kept []string
	t.Cleanup(query.SetFacetCutHookForTest(func(u, k []string) { union, kept = u, k }))
	req := sealedReq(t, "", hm(0, 0), hm(23, 59))
	req.To = time.Date(2026, 5, 13, 0, 0, 0, 0, time.UTC)
	req.Facets = []query.FacetSpec{{Name: "v", Field: "attributes.v", CardinalityCap: 20}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(union) != 4340 || len(union)-len(kept) != 244 {
		t.Fatalf("union %d, dropped %d; want 4340 and 244", len(union), len(union)-len(kept))
	}
	for _, v := range kept {
		if strings.HasPrefix(v, "small-") {
			t.Errorf("small-segment local %s survived the cut", v)
		}
	}
	fr := resp.Facets["v"]
	if !fr.Approximate || len(fr.Values) != 20 {
		t.Fatalf("facet %+v", fr)
	}
	for _, v := range fr.Values {
		if want, ok := hitterTotal[v.Value]; !ok || v.Count != want {
			t.Errorf("value %+v: want a hitter with count %d", v, want)
		}
	}
}

// footerAdd is what a statement's grant adds for its file's footer
// (#304): the footer on disk, which DuckDB reads under memory_limit.
func footerAdd(r query.StmtRecord) int64 { return r.Footer }

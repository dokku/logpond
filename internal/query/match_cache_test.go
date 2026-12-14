package query_test

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// #269: the match cache. A search with facets keeps a sealed segment's
// matching rows, and the histogram, the count and Load more on the same
// range read them instead of the bodies.

// formSeq is the forms of recs in order, joined.
func formSeq(recs []query.StmtRecord) string {
	var out []string
	for _, r := range recs {
		out = append(out, r.Form)
	}
	return strings.Join(out, ",")
}

// pageWalk pages through req without facets: every page's messages.
func pageWalk(t *testing.T, exec *query.Executor, ctx context.Context, req query.Request) [][]string {
	t.Helper()
	req.Facets = nil
	return walk(t, exec, ctx, req).pages
}

// histogramOf is the histogram's counts.
func histogramOf(t *testing.T, exec *query.Executor, ctx context.Context, req query.Request) []int64 {
	t.Helper()
	h, err := exec.Histogram(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	var out []int64
	for _, b := range h.Buckets {
		out = append(out, b.Count)
	}
	return out
}

func countOf(t *testing.T, exec *query.Executor, ctx context.Context, req query.Request) int64 {
	t.Helper()
	n, _, _, _, err := exec.Count(ctx, req, 0)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// After a search with facets on two sealed hours, its histogram, its
// count and every later page are what they were before, sorted on time
// both ways, and none of them runs a statement over the bodies: the
// histogram and the count none at all, a page its keys over the
// entry's rows and the fetch.
func TestMatchCache_PageReadsBodiesOnce(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedHour(11, 240)
	e.pool(256_000_000, 2)
	for _, order := range []string{"desc", "asc"} {
		req := sealedReq(t, "needle", hm(10, 0), hm(12, 0))
		req.Sort, req.Limit = []query.SortKey{{Field: "timestamp", Order: order}}, 40
		e.exec.Close() // no entries yet
		wantPages := pageWalk(t, e.exec, e.ctx, req)
		wantHist := histogramOf(t, e.exec, e.ctx, req)
		wantCount := countOf(t, e.exec, e.ctx, req)
		if len(wantPages) < 4 || wantCount != 360 {
			t.Fatalf("%s: %d pages, count %d; want several pages of 360 rows", order, len(wantPages), wantCount)
		}

		withFacets := req
		withFacets.Facets = foldFacets
		if _, err := e.exec.Run(e.ctx, withFacets); err != nil {
			t.Fatal(err)
		}
		if e.exec.SealedPoolHeldForTest() <= 0 {
			t.Fatalf("%s: the search with facets kept no matches", order)
		}
		rec := recordStmts(t)
		if got := histogramOf(t, e.exec, e.ctx, req); !reflect.DeepEqual(got, wantHist) {
			t.Errorf("%s: histogram %v, want %v", order, got, wantHist)
		}
		if got := countOf(t, e.exec, e.ctx, req); got != wantCount {
			t.Errorf("%s: count %d, want %d", order, got, wantCount)
		}
		if f := formSeq(rec.take()); f != "" {
			t.Errorf("%s: the histogram and the count ran %s, want nothing", order, f)
		}
		if got := pageWalk(t, e.exec, e.ctx, req); !reflect.DeepEqual(got, wantPages) {
			t.Errorf("%s: pages differ:\n got %v\nwant %v", order, got, wantPages)
		}
		for _, r := range rec.take() {
			if r.Form != "match_keys" && r.Form != "fetch" {
				t.Errorf("%s: a page ran %s, want its keys over the matches and the fetch", order, r.Form)
			}
		}
	}
	// Every grant is back but the holds, which go with the cache.
	if got, held := e.exec.SealedPoolInUseForTest(), e.exec.SealedPoolHeldForTest(); got != held {
		t.Errorf("pool in use %d, the cache holds %d", got, held)
	}
	e.exec.Close()
	if got := e.exec.SealedPoolInUseForTest(); got != 0 {
		t.Errorf("pool in use %d once the cache is empty, want 0", got)
	}
}

// Another range, filter or term misses: the histogram reads the bodies.
func TestMatchCache_OnlyTheSameClause(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	rec := recordStmts(t)
	for _, other := range []query.Request{
		sealedReq(t, "needle", hm(10, 0), hm(11, 1)),
		sealedReq(t, "plain", hm(10, 0), hm(11, 0)),
		sealedReq(t, "needle service:api", hm(10, 0), hm(11, 0)),
	} {
		_ = histogramOf(t, e.exec, e.ctx, other)
		if f := formSeq(rec.take()); f != "histogram" {
			t.Errorf("histogram of another clause ran %q, want its own statement", f)
		}
	}
}

// A segment's removal drops its matches; the next histogram reads the
// file again.
func TestMatchCache_RemovalDropsMatches(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if e.exec.SealedPoolHeldForTest() <= 0 {
		t.Fatal("no matches kept")
	}
	release, ok := e.exec.HoldForRemoval("202605121000")
	if !ok {
		t.Fatal("segment busy")
	}
	if got := e.exec.SealedPoolHeldForTest(); got != 0 {
		t.Errorf("held %d once the segment is held for removal, want 0", got)
	}
	release()
	if got := e.exec.SealedPoolInUseForTest(); got != 0 {
		t.Errorf("pool in use %d, want 0", got)
	}
	rec := recordStmts(t)
	_ = histogramOf(t, e.exec, e.ctx, req)
	if f := formSeq(rec.take()); f != "histogram" {
		t.Errorf("histogram ran %q, want its own statement", f)
	}
}

// An entry unused for the TTL goes, and its bytes with it.
func TestMatchCache_Expires(t *testing.T) {
	t.Cleanup(query.SetMatchTTLForTest(50 * time.Millisecond))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for e.exec.SealedPoolInUseForTest() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("pool in use %d after the TTL, want 0", e.exec.SealedPoolInUseForTest())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// More matching rows than a statement returns for the cache: nothing is
// kept, and the histogram reads the bodies without waiting.
func TestMatchCache_OverTheCap(t *testing.T) {
	t.Cleanup(query.SetMatchRowsCapForTest(10))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := e.exec.SealedPoolInUseForTest(); got != 0 {
		t.Errorf("pool in use %d, want nothing kept", got)
	}
	rec := recordStmts(t)
	_ = histogramOf(t, e.exec, e.ctx, req)
	if f := formSeq(rec.take()); f != "histogram" {
		t.Errorf("histogram ran %q, want its own statement", f)
	}
}

// A statement that needs the pool's whole limit takes the cache's bytes
// back: it is granted as if the cache held nothing, and the entry is a
// miss from then on.
func TestMatchCache_PoolTakesTheBytesBack(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	req.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if e.exec.SealedPoolHeldForTest() <= 0 {
		t.Fatal("no matches kept")
	}
	// The forced out-of-memory retry takes the whole pool.
	first := true
	rec := &stmts{}
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		rec.mu.Lock()
		rec.recs = append(rec.recs, r)
		rec.mu.Unlock()
		if first && r.Form == "histogram" {
			first = false
			return query.ForcedOOM
		}
		return nil
	}))
	other := sealedReq(t, "plain", hm(10, 0), hm(11, 0))
	_ = histogramOf(t, e.exec, e.ctx, other)
	recs := rec.take()
	if len(recs) != 2 || recs[1].MemoryLimit != 256_000_000 || recs[1].Threads != 1 {
		t.Fatalf("statements %+v, want the histogram and its retry with the whole pool", recs)
	}
	if got := e.exec.SealedPoolInUseForTest(); got != 0 {
		t.Errorf("pool in use %d after the retry took the holds back, want 0", got)
	}
	_ = histogramOf(t, e.exec, e.ctx, req)
	if f := formSeq(rec.take()); f != "histogram" {
		t.Errorf("histogram ran %q after its entry was taken back, want its own statement", f)
	}
}

// A histogram that comes while the search with facets is building the
// entry waits for it rather than read the bodies too.
func TestMatchCache_WaitsForTheBuild(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
	want := histogramOf(t, e.exec, e.ctx, req)
	e.exec.Close()

	started, unblock := make(chan struct{}), make(chan struct{})
	rec := &stmts{}
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		rec.mu.Lock()
		rec.recs = append(rec.recs, r)
		rec.mu.Unlock()
		if r.Form == "fold" {
			close(started)
			<-unblock
		}
		return nil
	}))
	withFacets := req
	withFacets.Facets = foldFacets
	done := make(chan error, 1)
	go func() {
		_, err := e.exec.Run(e.ctx, withFacets)
		done <- err
	}()
	<-started
	got := make(chan []int64, 1)
	go func() { got <- histogramOf(t, e.exec, e.ctx, req) }()
	deadline := time.Now().Add(5 * time.Second)
	for e.exec.MatchWaitingForTest() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("the histogram is not waiting for the build")
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(unblock)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if h := <-got; !reflect.DeepEqual(h, want) {
		t.Errorf("histogram %v, want %v", h, want)
	}
	if f := formSeq(rec.take()); f != "fold,fetch" {
		t.Errorf("statements %s, want the fold and its fetch alone", f)
	}
}

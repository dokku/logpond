package query_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #269: the match cache's edges - a segment's row changing under a
// kept entry, a builder cancelled while a request waits on it, a
// promotion, more matches than the cap, and pages that split a
// millisecond.

// copyFile copies src to dst.
func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

// The use-time check: the histogram and the count use a kept entry only
// while the segment's row still names the entry's file. Here the hour
// read second has its row changed after the request listed it - its local file gone,
// or another file under the ID - and the consumer drops the entry and
// runs its own statement, with the result a fresh request gets.
func TestMatchCache_UseTimeCheck(t *testing.T) {
	// The histogram and the count read the later hour first.
	const first, second = "202605121100", "202605121000"
	for _, form := range []string{"histogram", "count"} {
		for _, change := range []string{"no local file", "another file"} {
			label := form + ", " + change
			e := newSealedEnv(t)
			e.tiedHour(10, 240)
			e.tiedHour(11, 240)
			e.pool(256_000_000, 2)
			req := sealedReq(t, "needle", hm(10, 0), hm(12, 0))
			withFacets := req
			withFacets.Facets = foldFacets
			if _, err := e.exec.Run(e.ctx, withFacets); err != nil {
				t.Fatal(err)
			}
			// The first hour runs its own statement, which changes the
			// second's row before the second's entry is used.
			release, ok := e.exec.HoldForRemoval(first)
			if !ok {
				t.Fatal("segment busy")
			}
			release()
			row, err := e.cat.GetSegment(e.ctx, second)
			if err != nil {
				t.Fatal(err)
			}
			rec := &stmts{}
			changed := false
			t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
				rec.mu.Lock()
				rec.recs = append(rec.recs, r)
				rec.mu.Unlock()
				if changed || r.Segment != first {
					return nil
				}
				changed = true
				if change == "no local file" {
					return e.cat.ClearLocalFile(e.ctx, second, catalog.StateArchived)
				}
				other := filepath.Join(e.dir, "other.parquet")
				copyFile(t, row.LocalPath.String, other)
				return e.cat.MarkSegmentRehydrated(e.ctx, second, catalog.RehydrateUpdate{LocalPath: other, ParquetSHA256: "another"})
			}))
			var got, want any
			if form == "histogram" {
				got = histogramOf(t, e.exec, e.ctx, req)
			} else {
				got = countOf(t, e.exec, e.ctx, req)
			}
			recs := rec.take()
			if !changed {
				t.Fatalf("%s: the first hour ran no statement: %v", label, formSeq(recs))
			}
			if e.exec.SealedPoolHeldForTest() != 0 {
				t.Errorf("%s: the second hour's entry is still kept", label)
			}
			ran := false
			for _, r := range recs {
				ran = ran || (r.Segment == second && r.Form == form)
			}
			if (change == "another file") != ran {
				t.Errorf("%s: the second hour ran %v; want its own statement only on another file", label, formSeq(recs))
			}
			e.exec.Close()
			if form == "histogram" {
				want = histogramOf(t, e.exec, e.ctx, req)
			} else {
				want = countOf(t, e.exec, e.ctx, req)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %v, want %v", label, got, want)
			}
		}
	}
}

// A builder cancelled while the histogram waits on it: the histogram
// goes on with its own statement, nothing is stored, and no grant or
// hold is left.
func TestMatchCache_CancelledBuilderWithAWaiter(t *testing.T) {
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
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	withFacets := req
	withFacets.Facets = foldFacets
	done := make(chan error, 1)
	go func() {
		_, err := e.exec.Run(ctx, withFacets)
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
	cancel()
	close(unblock)
	if err := <-done; err == nil {
		t.Error("the cancelled search succeeded")
	}
	if h := <-got; !reflect.DeepEqual(h, want) {
		t.Errorf("histogram %v, want %v", h, want)
	}
	if f := formSeq(rec.take()); f != "fold,histogram" {
		t.Errorf("statements %s, want the fold and the histogram's own", f)
	}
	if n := e.exec.MatchWaitingForTest(); n != 0 {
		t.Errorf("%d still waiting", n)
	}
	if got := e.exec.SealedPoolInUseForTest(); got != 0 {
		t.Errorf("pool in use %d, want 0", got)
	}
}

// A promotion changes the compiled clause, so an entry kept before it
// is another key: once the fields are unpromoted both sealed hours read
// their files again (the hour sealed before the promotion too, whose
// clause compiles the promoted field's JSON another way), with the
// result a fresh request gets.
func TestMatchCache_PromotionIsAnotherKey(t *testing.T) {
	fx := newPromotedFixture(t)
	if err := fx.exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fx.exec.Close)
	req := allWindows
	req.Search = "row"
	req.Filter = parseFilter(t, "@status:>100")
	want := histogramOf(t, fx.exec, t.Context(), req)
	withFacets := req
	withFacets.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}}
	if _, err := fx.exec.Run(t.Context(), withFacets); err != nil {
		t.Fatal(err)
	}
	rec := recordStmts(t)
	if got := histogramOf(t, fx.exec, t.Context(), req); !reflect.DeepEqual(got, want) {
		t.Errorf("histogram from the entries %v, want %v", got, want)
	}
	if f := formSeq(rec.take()); f != "" {
		t.Fatalf("histogram ran %s, want both sealed hours from their entries", f)
	}
	fx.set.Store(nil)
	got := histogramOf(t, fx.exec, t.Context(), req)
	if f := formSeq(rec.take()); f != "histogram,histogram" {
		t.Errorf("after the promotion went: %s, want both sealed hours to read their files", f)
	}
	fx.exec.Close()
	if want := histogramOf(t, fx.exec, t.Context(), req); !reflect.DeepEqual(got, want) {
		t.Errorf("histogram after the promotion went %v, want %v", got, want)
	}
}

// More matches than the cap: the search with facets and every later
// page are what they are with the statements apart, and nothing is
// kept.
func TestMatchCache_OverTheCapSameResults(t *testing.T) {
	t.Cleanup(query.SetMatchRowsCapForTest(10))
	e := newSealedEnv(t)
	e.tiedHour(10, 240)
	e.tiedHour(11, 240)
	e.pool(256_000_000, 2)
	req := sealedReq(t, "needle", hm(10, 0), hm(12, 0))
	req.Sort, req.Limit = []query.SortKey{{Field: "timestamp", Order: "desc"}}, 40
	req.Facets = foldFacets
	want := apart(t, e.exec, e.ctx, req)
	e.exec.Close()
	sameWalk(t, "over the cap", walk(t, e.exec, e.ctx, req), want)
	if got := e.exec.SealedPoolInUseForTest(); got != 0 {
		t.Errorf("pool in use %d, want nothing kept", got)
	}
	if got := pageWalk(t, e.exec, e.ctx, req); !reflect.DeepEqual(got, want.pages) {
		t.Errorf("pages without facets differ:\n got %v\nwant %v", got, want.pages)
	}
}

// Pages that split a millisecond: six rows a millisecond 137µs apart,
// pages of 7, sorted both ways, are the same from the entry as from the
// file.
func TestMatchCache_PagesSplitAMillisecond(t *testing.T) {
	e := newSealedEnv(t)
	e.now = hm(10, 30)
	evs := make([]ingest.Event, 0, 300)
	for i := 0; i < 300; i++ {
		msg := fmt.Sprintf("m%03d needle", i)
		if i%5 == 0 {
			msg = fmt.Sprintf("m%03d plain", i)
		}
		evs = append(evs, ingest.Event{
			Timestamp: hm(10, 0).Add(time.Duration(i/6)*time.Millisecond + time.Duration(i%6)*137*time.Microsecond),
			Service:   "api", Level: "info", Source: "default", Message: msg, Rest: msg,
			Attributes: map[string]any{"k": "v"},
		})
	}
	if err := e.mgr.Flush(e.ctx, evs); err != nil {
		t.Fatal(err)
	}
	e.now = hm(11, 30)
	if _, err := e.mgr.SealOnce(e.ctx); err != nil {
		t.Fatal(err)
	}
	e.pool(256_000_000, 2)
	for _, order := range []string{"desc", "asc"} {
		req := sealedReq(t, "needle", hm(10, 0), hm(11, 0))
		req.Sort, req.Limit = []query.SortKey{{Field: "timestamp", Order: order}}, 7
		e.exec.Close()
		want := pageWalk(t, e.exec, e.ctx, req)
		withFacets := req
		withFacets.Facets = foldFacets
		if _, err := e.exec.Run(e.ctx, withFacets); err != nil {
			t.Fatal(err)
		}
		rec := recordStmts(t)
		if got := pageWalk(t, e.exec, e.ctx, req); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: pages differ:\n got %v\nwant %v", order, got, want)
		}
		used := false
		for _, r := range rec.take() {
			used = used || r.Form == "match_keys"
		}
		if !used {
			t.Errorf("%s: no page used the entry", order)
		}
	}
}

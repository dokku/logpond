package query_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #329: a segment whose matching rows are over facet_scan's bound B
// counts its facets with facet_positions, one statement, instead of
// today's separate ones.

// Two sealed hours whose top lists differ and the open segment, every
// segment over B, for body, plain, JSON and body-and-JSON clauses: one
// facet_scan and one facet_positions a segment, then the second pass
// where a segment's top list misses a candidate, with today's facets;
// with every value counted and with the top lists alone.
func TestFacetPositions_SameAsSeparateStatements(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	t.Cleanup(query.SetFacetTopKForTest(5))
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 5 }))
	e := newSealedEnv(t)
	e.countsHour(10, 0, 8)
	e.countsHour(11, 3, 8)
	var open []ingest.Event
	for j := 0; j < 4; j++ {
		for r := 0; r < 5*(j+1); r++ {
			open = append(open, ingest.Event{Service: "api", Level: "info", Source: "default", Message: "o needle",
				Attributes: map[string]any{"k": fmt.Sprintf("v%d", j), "i": r}})
		}
	}
	e.flushOpen(open)
	e.pool(256_000_000, 1)
	forms := recordFacetForms(t)
	facets := []query.FacetSpec{
		{Name: "service", Field: "service", CardinalityCap: 10},
		{Name: "level", Field: "level", CardinalityCap: 10},
		{Name: "host", Field: "host", CardinalityCap: 10},
		{Name: "k", Field: "attributes.k", CardinalityCap: 3},
	}
	for _, exactMax := range []int64{10_000, 5} {
		restore := query.SetFacetExactMaxForTest(exactMax)
		for _, q := range []string{"needle", "level:info", "-m00001", "service:api (needle OR plain)", "@k:v3", "needle -@k:v3"} {
			label := fmt.Sprintf("exact max %d, %q", exactMax, q)
			req := sealedReq(t, q, hm(10, 0), hm(13, 0))
			req.Facets = facets
			want := separately(t, e.exec, req)
			forms.take()
			resp, err := e.exec.Run(e.ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			got := forms.counts()
			if got["facet_scan"] != 3 || got["facet_positions"] != 3 || got["facet"] != 0 || got["facet_approx"] != 0 {
				t.Errorf("%s: statements %v, want one facet_scan and one facet_positions a segment", label, got)
			}
			allAvailable(t, label, resp.Facets)
			sameFacets(t, label, resp.Facets, want)
		}
		restore()
	}
}

// Exact-only and approximate-only requests, over B (and with B under 1,
// facet_positions alone) on a sealed and the open segment.
func TestFacetPositions_ExactOrApproximateOnly(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.flushOpen(openNeedles(60, 3))
	e.pool(256_000_000, 1)
	forms := recordFacetForms(t)
	for _, c := range []struct {
		b     int64
		first string
	}{{5, "facet_scan,facet_positions"}, {0, "facet_positions"}} {
		restoreRows := query.SetFacetScanRowsForTest(func(int64) int64 { return c.b })
		for _, set := range []struct {
			name   string
			facets []query.FacetSpec
		}{
			{"exact only", []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "level", Field: "level", CardinalityCap: 10}}},
			{"approximate only", []query.FacetSpec{{Name: "k", Field: "attributes.k", CardinalityCap: 10}, {Name: "host", Field: "host", CardinalityCap: 10}}},
		} {
			for _, q := range []string{"needle", "service:api", "-m00001"} {
				label := fmt.Sprintf("B %d, %s, %q", c.b, set.name, q)
				req := sealedReq(t, q, hm(10, 0), hm(13, 0))
				req.Facets = set.facets
				want := separately(t, e.exec, req)
				forms.take()
				resp, err := e.exec.Run(e.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				if got := forms.take(); got != c.first+","+c.first {
					t.Errorf("%s: statements %s, want %s a segment", label, got, c.first)
				}
				sameFacets(t, label, resp.Facets, want)
			}
		}
		restoreRows()
	}
}

// A promoted number and bool facet over a segment sealed before the
// promotion, one sealed after it and the open segment, each over B.
func TestFacetPositions_Promoted(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 2 }))
	fx := newPromotedFixture(t)
	if err := fx.exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 1, Floor: 64_000_000}); err != nil {
		t.Fatal(err)
	}
	forms := recordFacetForms(t)
	for _, exactMax := range []int64{10_000, 0} {
		restore := query.SetFacetExactMaxForTest(exactMax)
		req := allWindows
		req.Search = "row"
		req.Facets = []query.FacetSpec{
			{Name: "s", Field: "attributes.status", CardinalityCap: 50},
			{Name: "ok", Field: "attributes.ok", CardinalityCap: 50},
			{Name: "service", Field: "service", CardinalityCap: 50},
		}
		want := separately(t, fx.exec, req)
		forms.take()
		resp, err := fx.exec.Run(t.Context(), req)
		restore()
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.counts(); got["facet_positions"] != 3 || got["facet"] != 0 || got["facet_approx"] != 0 {
			t.Errorf("exact max %d: statements %v, want facet_positions on each segment", exactMax, got)
		}
		sameFacets(t, fmt.Sprint("exact max ", exactMax), resp.Facets, want)
		if s := resp.Facets["s"]; len(s.Values) != 5 {
			t.Errorf("exact max %d: status %+v", exactMax, s)
		}
		if ok := resp.Facets["ok"]; len(ok.Values) == 0 {
			t.Errorf("exact max %d: ok %+v", exactMax, ok)
		}
	}
}

// A facet_positions that runs out of memory gives today's statements,
// on a sealed segment under a grant of their own, and on the open one.
func TestFacetPositions_OutOfMemoryFallsBack(t *testing.T) {
	t.Cleanup(query.SetFoldOffForTest(true))
	t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 5 }))
	e := newSealedEnv(t)
	e.hour(10, 300, 256, nil)
	e.flushOpen(openNeedles(60, 3))
	e.pool(256_000_000, 2)
	forms := recordFacetForms(t)
	for _, w := range []int{10, 12} {
		label := fmt.Sprintf("%d:00", w)
		req := sealedReq(t, "needle", hm(w, 0), hm(w+1, 0))
		req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 10}}
		want := separately(t, e.exec, req)
		forms.failWith(failForms("facet_positions"))
		forms.take()
		resp, err := e.exec.Run(e.ctx, req)
		forms.failWith(nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := forms.counts(); !reflect.DeepEqual(got, map[string]int{"facet_scan": 1, "facet_positions": 1, "facet": 2, "facet_approx": 1}) {
			t.Errorf("%s: statements %v", label, got)
		}
		allAvailable(t, label, resp.Facets)
		sameFacets(t, label, resp.Facets, want)
	}
}

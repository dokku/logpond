package ui

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query"
)

// #173: a busy pool shows a plain retry sentence with a 200, which htmx
// swaps in, and the API's Retry-After; the facet sidebar shows an
// approximate facet's estimate and an unavailable facet's sentence; the
// too-large banner names the hours.
func TestUI173_BusyFacetsAndBanner(t *testing.T) {
	s, err := New(Options{MaxTimeRange: 86400})
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	s.renderQueryError(rr, fmt.Errorf("segment x: %w", query.ErrSealedReadsBusy))
	if rr.Code != http.StatusOK || rr.Header().Get("Retry-After") != "1" || !strings.Contains(rr.Body.String(), "Searches are busy. Try again in a few seconds.") {
		t.Errorf("busy: %d %q %s", rr.Code, rr.Header().Get("Retry-After"), rr.Body)
	}

	approx := facetView{Name: "host", Label: "Host", Field: "host", Approximate: true, DistinctEstimate: 3_600_000, Truncated: true,
		Values: []facetValueView{{Value: "h1", Count: 3}}}
	body, err := s.tmpl.render("fragments/facet.html", approx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "at least about") || !strings.Contains(string(body), "(approximate)") {
		t.Errorf("approximate facet:\n%s", body)
	}
	gone := facetView{Name: "msg", Label: "Message", Field: "message", Unavailable: query.FacetNotSupported, UnavailableText: "Message and raw can't be used as facets."}
	body, err = s.tmpl.render("fragments/facet.html", gone)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "can&#39;t be used as facets") && !strings.Contains(string(body), "can't be used as facets") {
		t.Errorf("unavailable facet:\n%s", body)
	}
	body, err = s.tmpl.render("slots/results-above-list/173-too-large-banner.html", resultsView{TooLarge: []string{"202605121000"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "202605121000") || !strings.Contains(string(body), "memory_limits.sealed_reads") {
		t.Errorf("banner:\n%s", body)
	}
}

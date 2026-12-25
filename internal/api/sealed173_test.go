package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query"
)

// #173: busy is 503 sealed_reads_busy with Retry-After 1, a statement
// out of memory after its retry 500 query_out_of_memory, and an
// export's too-large segment 422 segment_too_large.
func TestQueryErrors173(t *testing.T) {
	s := New(Options{})
	tooLarge := &query.TooLargeError{Segments: []query.TooLargeSegment{{ID: "202605121000", Need: 700 << 20, EventBytes: 32 << 10}}, Limit: 128_000_000}
	for _, tc := range []struct {
		err        error
		status     int
		code       string
		retryAfter string
	}{
		{fmt.Errorf("segment x: %w", query.ErrSealedReadsBusy), http.StatusServiceUnavailable, "sealed_reads_busy", "1"},
		{query.ErrTimestampCheck, http.StatusServiceUnavailable, "timestamp_check_busy", "1"}, // #406
		{&query.OutOfMemoryError{Segment: "202605121000", Limit: 64_000_000}, http.StatusInternalServerError, "query_out_of_memory", ""},
		{tooLarge, http.StatusUnprocessableEntity, "segment_too_large", ""},
	} {
		rr := httptest.NewRecorder()
		s.writeQueryError(rr, tc.err)
		var body errorEnvelope
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if rr.Code != tc.status || body.Error.Code != tc.code || rr.Header().Get("Retry-After") != tc.retryAfter {
			t.Errorf("%v: %d %s Retry-After %q", tc.err, rr.Code, body.Error.Code, rr.Header().Get("Retry-After"))
		}
	}
}

func TestWarningsAndFacets173(t *testing.T) {
	s := New(Options{})
	w := s.segmentWarnings([]string{"202605121300"}, nil, []query.TooLargeSegment{{ID: "202605121000", Need: 700 << 20, EventBytes: 32 << 10}})
	if len(w) != 2 || w[0].Code != "segment_unavailable" || w[1].Code != "segment_too_large" || !slices.Equal(w[1].Segments, []string{"202605121000"}) ||
		!strings.Contains(w[1].Message, "memory_limits.sealed_reads") {
		t.Errorf("warnings %+v", w)
	}
	// A segment skipped for its columns does not blame the disk (#411).
	w = s.segmentWarnings([]string{"202605121300", "one"}, map[string]string{"one": `column "host" is missing`}, nil)
	if len(w) != 2 || !slices.Equal(w[0].Segments, []string{"202605121300"}) || w[1].Code != "segment_unavailable" || !slices.Equal(w[1].Segments, []string{"one"}) ||
		!strings.Contains(w[1].Message, `segment one cannot be searched: column "host" is missing`) || strings.Contains(w[1].Message, "disk") {
		t.Errorf("warnings %+v", w)
	}
	facets := map[string]query.FacetResult{
		"host": {Approximate: true, DistinctEstimate: 3_600_000, Truncated: true, TruncatedCount: 7, Values: []query.FacetValue{{Value: "h1", Count: 3}}},
		"msg":  {Unavailable: query.FacetNotSupported, Values: []query.FacetValue{}},
		"k":    {Unavailable: query.FacetOutOfMemory, Values: []query.FacetValue{}},
	}
	fw := facetWarnings(facets)
	if len(fw) != 1 || fw[0].Code != "facet_unavailable" || !slices.Equal(fw[0].Facets, []string{"k", "msg"}) {
		t.Errorf("facet warnings %+v", fw)
	}
	host := toFacetDTO(facets["host"])
	if !host.Approximate || host.DistinctEstimate != 3_600_000 || !host.Truncated || host.TruncatedCount != 0 || host.Unavailable != nil {
		t.Errorf("approximate DTO %+v", host)
	}
	msg := toFacetDTO(facets["msg"])
	if msg.Unavailable == nil || msg.Unavailable.Code != "not_supported" || msg.Unavailable.Message != "Message and raw can't be used as facets." || msg.Values == nil {
		t.Errorf("not supported DTO %+v", msg)
	}
	if got := s.valueSuggestions(t.Context(), "message", "", nil, 5); len(got) != 0 {
		t.Errorf("message suggestions %v", got)
	}
}

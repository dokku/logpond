package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func histogramPost(srv *Server, path, body string) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

const histogramRange = `"time_range":{"from":"2026-05-12T14:00:00Z","to":"2026-05-12T15:00:00Z"}`

func TestHistogram_ReturnsBuckets(t *testing.T) {
	srv := newQueryServerWithData(t)
	rr := histogramPost(srv, "/api/query/histogram", `{`+histogramRange+`}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp histogramResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.IntervalMs != 60000 || len(resp.Buckets) != 60 || resp.Total != 3 {
		t.Fatalf("interval_ms = %d, buckets = %d, total = %d; want 60000, 60, 3", resp.IntervalMs, len(resp.Buckets), resp.Total)
	}
	want := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	for _, b := range resp.Buckets {
		n := int64(0)
		if b.Start.Equal(want) {
			n = 3
		}
		if b.Count != n {
			t.Errorf("bucket %s count = %d, want %d", b.Start, b.Count, n)
		}
	}
	// The wire shape: RFC 3339 times and every field present.
	var raw map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &raw)
	for _, k := range []string{"time_range", "interval_ms", "buckets", "total", "duration_ms"} {
		if _, ok := raw[k]; !ok {
			t.Errorf("response is missing %q: %s", k, rr.Body.String())
		}
	}
	first := raw["buckets"].([]any)[0].(map[string]any)
	if first["start"] != "2026-05-12T14:00:00Z" || first["end"] != "2026-05-12T14:01:00Z" {
		t.Errorf("first bucket = %v", first)
	}
}

// The histogram total matches /api/query/count for each request form.
func TestHistogram_FilterParityWithCount(t *testing.T) {
	srv := newQueryServerWithData(t)
	for _, filter := range []string{
		``,
		`,"q":"service:api"`,
		`,"q":"level:error"`,
		`,"filter":{"field":"service","op":"eq","value":"worker"}`,
		`,"filters":[{"field":"service","op":"eq","value":"api"},{"field":"level","op":"eq","value":"info"}]`,
		`,"q":"service:nope"`,
	} {
		body := `{` + histogramRange + filter + `}`
		hr := histogramPost(srv, "/api/query/histogram", body)
		cr := histogramPost(srv, "/api/query/count", body)
		if hr.Code != http.StatusOK || cr.Code != http.StatusOK {
			t.Fatalf("%s: histogram %d, count %d", filter, hr.Code, cr.Code)
		}
		var h histogramResponse
		var c countResponse
		_ = json.Unmarshal(hr.Body.Bytes(), &h)
		_ = json.Unmarshal(cr.Body.Bytes(), &c)
		var sum int64
		for _, b := range h.Buckets {
			sum += b.Count
		}
		if h.Total != c.Count || sum != c.Count {
			t.Errorf("%s: histogram total = %d (sum %d), count = %d", filter, h.Total, sum, c.Count)
		}
	}
}

func TestHistogram_ErrorEnvelope(t *testing.T) {
	srv := newQueryServerWithData(t)
	cases := []struct {
		name, body string
		status     int
		code       string
	}{
		{"bad json", `{`, http.StatusBadRequest, "bad_request"},
		{"no range", `{"q":"service:api"}`, http.StatusBadRequest, "invalid_time_range"},
		{"reversed range", `{"time_range":{"from":"2026-05-12T15:00:00Z","to":"2026-05-12T14:00:00Z"}}`, http.StatusBadRequest, "invalid_time_range"},
		{"too long", `{"time_range":{"from":"2026-05-10T00:00:00Z","to":"2026-05-12T14:00:00Z"}}`, http.StatusBadRequest, "time_range_too_large"},
		{"syntax", `{` + histogramRange + `,"q":"service:"}`, http.StatusBadRequest, "invalid_query_syntax"},
		{"two forms", `{` + histogramRange + `,"q":"service:api","filter":{"field":"level","op":"eq","value":"error"}}`, http.StatusBadRequest, "bad_request"},
		{"bad filter", `{` + histogramRange + `,"filter":{"field":"level","op":"fuzzy","value":"x"}}`, http.StatusBadRequest, "invalid_filter"},
		{"bad filters", `{` + histogramRange + `,"filters":[{"op":"eq"}]}`, http.StatusBadRequest, "invalid_filter"},
		// #321: a raw search or search leaf that can't run.
		{"long wildcard", `{` + histogramRange + `,"search":"` + strings.Repeat("?", 400) + `"}`, http.StatusBadRequest, "invalid_query_syntax"},
		{"long wildcard leaf", `{` + histogramRange + `,"filter":{"op":"or","children":[{"op":"search","value":"` + strings.Repeat("?", 400) + `"}]}}`, http.StatusBadRequest, "invalid_query_syntax"},
		{"long wildcard in q", `{` + histogramRange + `,"q":"` + strings.Repeat("?", 400) + `"}`, http.StatusBadRequest, "invalid_query_syntax"},
		{"search leaf with a field", `{` + histogramRange + `,"filter":{"field":"message","op":"search","value":"x"}}`, http.StatusBadRequest, "invalid_filter"},
	}
	for _, c := range cases {
		rr := histogramPost(srv, "/api/query/histogram", c.body)
		var env errorEnvelope
		_ = json.Unmarshal(rr.Body.Bytes(), &env)
		if rr.Code != c.status || env.Error.Code != c.code {
			t.Errorf("%s: status = %d code = %q, want %d %q (%s)", c.name, rr.Code, env.Error.Code, c.status, c.code, rr.Body.String())
		}
		if c.code == "invalid_query_syntax" && strings.Contains(c.body, `"q":`) {
			if _, ok := env.Error.Details["column"]; !ok {
				t.Errorf("%s: details.column missing", c.name)
			}
		}
	}
}

func TestHistogram_WithoutExecutor_Returns503(t *testing.T) {
	srv, _ := newTestServer(t, 1<<20)
	rr := histogramPost(srv, "/api/query/histogram", `{`+histogramRange+`}`)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rr.Code)
	}
}

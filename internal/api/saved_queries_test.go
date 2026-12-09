package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
)

func newSavedQueryServer(t *testing.T) *Server {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	buf := ingest.NewBuffer(1 << 20)
	return New(Options{
		Buffer:     buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{},
		Catalog:    cat,
	})
}

func doSavedQuery(t *testing.T, srv *Server, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	rr := httptest.NewRecorder()
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, path, nil)
	} else {
		req = httptest.NewRequest(method, path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
	}
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

type savedQueryList struct {
	SavedQueries []struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		Query struct {
			TimeRange savedTimeRange `json:"time_range"`
			Q         string         `json:"q"`
		} `json:"query"`
		CreatedAt string `json:"created_at"`
	} `json:"saved_queries"`
}

func listSavedQueries(t *testing.T, srv *Server) savedQueryList {
	t.Helper()
	rr := doSavedQuery(t, srv, http.MethodGet, "/api/saved-queries", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("list status %d body=%s", rr.Code, rr.Body)
	}
	var out savedQueryList
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	return out
}

func errorCode(t *testing.T, rr *httptest.ResponseRecorder) string {
	t.Helper()
	var env errorEnvelope
	if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope: %v (body=%s)", err, rr.Body)
	}
	return env.Error.Code
}

func TestSavedQueries_ListEmpty(t *testing.T) {
	srv := newSavedQueryServer(t)
	rr := doSavedQuery(t, srv, http.MethodGet, "/api/saved-queries", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	if got := strings.TrimSpace(rr.Body.String()); got != `{"saved_queries":[]}` {
		t.Errorf("body = %s, want an empty list", got)
	}
}

func TestSavedQueries_CreateAndList(t *testing.T) {
	srv := newSavedQueryServer(t)
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries",
		`{"name":"api errors last 24h","freeze_times":false,"query":{"time_range":{"from":"now-24h","to":"now"},"q":"service:api level:error"}}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	var created map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode: %v", err)
	}
	id, _ := created["id"].(string)
	if !strings.HasPrefix(id, "sq-") || created["name"] != "api errors last 24h" {
		t.Errorf("created = %v, want an sq- id and the name", created)
	}
	if _, err := time.Parse(time.RFC3339, created["created_at"].(string)); err != nil {
		t.Errorf("created_at %v: %v", created["created_at"], err)
	}
	if _, ok := created["query"]; ok {
		t.Errorf("create response has query; §13.13 returns id, name and created_at only")
	}

	list := listSavedQueries(t, srv)
	if len(list.SavedQueries) != 1 {
		t.Fatalf("list = %+v, want one entry", list)
	}
	got := list.SavedQueries[0]
	if got.ID != id || got.Name != "api errors last 24h" || got.Query.Q != "service:api level:error" {
		t.Errorf("entry = %+v", got)
	}
	if got.Query.TimeRange != (savedTimeRange{From: "now-24h", To: "now"}) {
		t.Errorf("time_range = %+v, want the relative range kept as-is", got.Query.TimeRange)
	}
}

func TestSavedQueries_FreezeTimes(t *testing.T) {
	srv := newSavedQueryServer(t)
	before := time.Now().UTC().Truncate(time.Second)
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries",
		`{"name":"frozen","freeze_times":true,"query":{"time_range":{"from":"now-24h","to":"now"},"q":"level:error"}}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	after := time.Now().UTC()
	tr := listSavedQueries(t, srv).SavedQueries[0].Query.TimeRange
	from, ferr := time.Parse(time.RFC3339, tr.From)
	to, terr := time.Parse(time.RFC3339, tr.To)
	if ferr != nil || terr != nil {
		t.Fatalf("time_range = %+v, want absolute RFC 3339 times", tr)
	}
	if to.Before(before) || to.After(after) {
		t.Errorf("to = %s, want the save time (%s..%s)", to, before, after)
	}
	if got := to.Sub(from); got != 24*time.Hour {
		t.Errorf("to - from = %s, want 24h", got)
	}
}

func TestSavedQueries_AbsoluteRangeKept(t *testing.T) {
	srv := newSavedQueryServer(t)
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries",
		`{"name":"window","freeze_times":true,"query":{"time_range":{"from":"2026-04-01T00:00:00Z","to":"2026-04-02T00:00:00Z"},"q":""}}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	tr := listSavedQueries(t, srv).SavedQueries[0].Query.TimeRange
	if tr != (savedTimeRange{From: "2026-04-01T00:00:00Z", To: "2026-04-02T00:00:00Z"}) {
		t.Errorf("time_range = %+v", tr)
	}
}

func TestSavedQueries_NameCollision(t *testing.T) {
	srv := newSavedQueryServer(t)
	body := `{"name":"API errors","query":{"time_range":{"from":"now-1h","to":"now"},"q":"level:error"}}`
	if rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", body); rr.Code != http.StatusCreated {
		t.Fatalf("first save: status %d body=%s", rr.Code, rr.Body)
	}
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", body)
	if rr.Code != http.StatusConflict {
		t.Fatalf("second save: status %d body=%s, want 409", rr.Code, rr.Body)
	}
	if code := errorCode(t, rr); code != "saved_query_conflict" {
		t.Errorf("code = %q, want saved_query_conflict", code)
	}
	if n := len(listSavedQueries(t, srv).SavedQueries); n != 1 {
		t.Errorf("list has %d entries after a collision, want 1", n)
	}
}

func TestSavedQueries_CreateValidation(t *testing.T) {
	srv := newSavedQueryServer(t)
	cases := []struct {
		name, body, code string
	}{
		{"bad json", `{`, "bad_request"},
		{"missing name", `{"name":"  ","query":{"time_range":{"from":"now-1h","to":"now"}}}`, "bad_request"},
		{"missing query", `{"name":"x"}`, "bad_request"},
		{"query not an object", `{"name":"x","query":"level:error"}`, "bad_request"},
		{"missing time range", `{"name":"x","query":{"q":"level:error"}}`, "invalid_time_range"},
		{"bad relative", `{"name":"x","query":{"time_range":{"from":"now-banana","to":"now"}}}`, "invalid_time_range"},
		{"bad absolute", `{"name":"x","query":{"time_range":{"from":"yesterday","to":"now"}}}`, "invalid_time_range"},
		{"from after to", `{"name":"x","query":{"time_range":{"from":"now","to":"now-1h"}}}`, "invalid_time_range"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", tc.body)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status %d body=%s, want 400", rr.Code, rr.Body)
			}
			if code := errorCode(t, rr); code != tc.code {
				t.Errorf("code = %q, want %q", code, tc.code)
			}
		})
	}
}

func TestSavedQueries_Delete(t *testing.T) {
	srv := newSavedQueryServer(t)
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries",
		`{"name":"gone soon","query":{"time_range":{"from":"now-15m","to":"now"},"q":""}}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	var created struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &created)

	rr = doSavedQuery(t, srv, http.MethodDelete, "/api/saved-queries/"+created.ID, "")
	if rr.Code != http.StatusNoContent {
		t.Fatalf("delete status %d body=%s, want 204", rr.Code, rr.Body)
	}
	if n := len(listSavedQueries(t, srv).SavedQueries); n != 0 {
		t.Errorf("list has %d entries after delete, want 0", n)
	}

	rr = doSavedQuery(t, srv, http.MethodDelete, "/api/saved-queries/"+created.ID, "")
	if rr.Code != http.StatusNotFound {
		t.Fatalf("second delete status %d, want 404", rr.Code)
	}
	if code := errorCode(t, rr); code != "not_found" {
		t.Errorf("code = %q, want not_found", code)
	}
}

func TestSavedQueries_NoCatalog(t *testing.T) {
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}), Extractors: map[string]*ingest.Extractor{}})
	rr := doSavedQuery(t, srv, http.MethodGet, "/api/saved-queries", "")
	if rr.Code != http.StatusServiceUnavailable {
		t.Errorf("status %d, want 503", rr.Code)
	}
}

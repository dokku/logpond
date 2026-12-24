package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/segments"
)

// #224: keys holding dots through the API.

// encodePathSegment escapes s the way the UI's encodeURIComponent does.
func encodePathSegment(s string) string {
	return strings.NewReplacer("+", "%20", "%27", "'", "%28", "(", "%29", ")", "%21", "!", "%2A", "*").Replace(url.QueryEscape(s))
}

// The promoted card's Edit and Stop buttons send the field
// percent-encoded; chi hands a path holding %2F or %2B over still
// escaped, so the handlers decode it.
func TestPromotedAttributes224_EncodedFieldPaths(t *testing.T) {
	srv, reg, _, rec := promote154NewServer(t, nil)
	base := "/api/admin/promoted-attributes"
	for _, field := range []string{`attributes.label."com.dokku.process-type"`, `attributes.label."app.kubernetes.io/name"`, "attributes.a+b", `attributes."50%"`, `attributes."x%41"`, `attributes."a/%41"`} {
		body, _ := json.Marshal(map[string]string{"field": field, "type": "string"})
		if rr := promote154Do(t, srv, http.MethodPost, base, string(body)); rr.Code != http.StatusCreated {
			t.Fatalf("create %s: %d %s", field, rr.Code, rr.Body)
		}
		path := base + "/" + encodePathSegment(field)
		if rr := promote154Do(t, srv, http.MethodPatch, path, `{"type":"number"}`); rr.Code != http.StatusOK {
			t.Fatalf("PATCH %s: %d %s", path, rr.Code, rr.Body)
		}
		if c := rec.calls[len(rec.calls)-1]; c.field != field {
			t.Errorf("PATCH audit target = %q, want %q", c.field, field)
		}
		if rr := promote154Do(t, srv, http.MethodDelete, path, ""); rr.Code != http.StatusNoContent {
			t.Fatalf("DELETE %s: %d %s", path, rr.Code, rr.Body)
		}
		if c := rec.calls[len(rec.calls)-1]; c.field != field {
			t.Errorf("DELETE audit target = %q, want %q", c.field, field)
		}
	}
	// attributes."x%41" must not be read as attributes.xA: with both
	// promoted, deleting the first leaves the second.
	for _, field := range []string{`attributes."x%41"`, "attributes.xA"} {
		body, _ := json.Marshal(map[string]string{"field": field, "type": "string"})
		if rr := promote154Do(t, srv, http.MethodPost, base, string(body)); rr.Code != http.StatusCreated {
			t.Fatalf("create %s: %d %s", field, rr.Code, rr.Body)
		}
	}
	if rr := promote154Do(t, srv, http.MethodDelete, base+"/"+encodePathSegment(`attributes."x%41"`), ""); rr.Code != http.StatusNoContent {
		t.Fatalf("DELETE x%%41: %d %s", rr.Code, rr.Body)
	}
	if !reg.Known("attributes.xA") || reg.Known(`attributes."x%41"`) {
		t.Errorf("DELETE of attributes.\"x%%41\" removed the wrong field: xA known %v", reg.Known("attributes.xA"))
	}
	// A name quoted where it didn't need to be finds the stored field,
	// and create stores the canonical form.
	if rr := promote154Do(t, srv, http.MethodPost, base, `{"field":"attributes.\"label\".com","type":"string"}`); rr.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rr.Code, rr.Body)
	}
	if !reg.Known("attributes.label.com") {
		t.Error("create did not store the canonical name")
	}
	if rr := promote154Do(t, srv, http.MethodDelete, base+"/"+encodePathSegment(`attributes.label."com"`), ""); rr.Code != http.StatusNoContent {
		t.Fatalf("DELETE over-quoted: %d %s", rr.Code, rr.Body)
	}
}

func TestFacets224_CreateValidatesField(t *testing.T) {
	srv := newFacetServer(t)
	post := func(body string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/facets", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		srv.Handler().ServeHTTP(rr, req)
		return rr
	}
	rr := post(`{"name":"proc","field":"attributes.\"label\".\"com.dokku.process-type\""}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	var def facetDef
	if err := json.Unmarshal(rr.Body.Bytes(), &def); err != nil {
		t.Fatal(err)
	}
	if def.Field != `attributes.label."com.dokku.process-type"` {
		t.Errorf("field = %q, want the canonical path", def.Field)
	}
	for _, bad := range []string{`attributes.a.*`, `attributes.a..b`, `attributes.items[0].name`, `status`, `@user.id`} {
		body, _ := json.Marshal(map[string]string{"name": "bad", "field": bad})
		rr := post(string(body))
		if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), `"field":"field"`) {
			t.Errorf("create with field %s: %d %s; want 400 naming field", bad, rr.Code, rr.Body)
		}
	}
	// message and raw keep their own refusal.
	rr = post(`{"name":"m","field":"message"}`)
	if !strings.Contains(rr.Body.String(), "message and raw can't be used as facets") {
		t.Errorf("message facet: %s", rr.Body)
	}
}

// newDottedSuggestServer has events whose label keys hold dots, in an
// active 13:00 segment, and a custom facet on an invalid field.
func newDottedSuggestServer(t *testing.T) *Server {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB", Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	ev := func(ts, proc, name string) ingest.Event {
		e := mkAPIEvent(t, ts, "api", "info", "m")
		e.Attributes = map[string]any{"label": map[string]any{"com.dokku.process-type": proc, "app.kubernetes.io/name": name}}
		return e
	}
	if err := mgr.Flush(ctx, []ingest.Event{ev("2026-05-12T13:30:00Z", "web", "api"), ev("2026-05-12T13:30:01Z", "worker", "api"), ev("2026-05-12T13:30:02Z", "web", "db")}); err != nil {
		t.Fatal(err)
	}
	if err := cat.InsertCustomFacet(ctx, catalog.CustomFacet{Name: "broken", Field: "attributes.a.*", ValueType: "string", Source: catalog.CustomFacetSourceUI}); err != nil {
		t.Fatal(err)
	}
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(ctx, config.Defaults()); err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	m := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	exec := query.NewExecutor(cat, mgr, nil)
	if err := exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000, MaxThreads: 2, Floor: 64_000_000, Observer: metrics.SealedReadObserver{M: m}}); err != nil {
		t.Fatal(err)
	}
	return New(Options{
		Buffer:       buf,
		Metrics:      m,
		Extractors:   map[string]*ingest.Extractor{},
		Catalog:      cat,
		Executor:     exec,
		Facets:       reg,
		Promoted:     promote.NewSet(nil),
		MaxTimeRange: 24 * time.Hour,
	})
}

func TestSearchSuggest224_ValuesAfterQuotedPath(t *testing.T) {
	srv := newDottedSuggestServer(t)
	tr := `"time_range":{"from":"2026-05-12T13:00:00Z","to":"2026-05-12T14:00:00Z"}`
	for q, want := range map[string]map[string]int64{
		`@label."com.dokku.process-type":`:  {"web": 2, "worker": 1},
		`@label."app.kubernetes.io/name":a`: {"api": 2},
	} {
		body, _ := json.Marshal(map[string]any{"q": q, "cursor_pos": len(q)})
		resp := postSuggest(t, srv, strings.TrimSuffix(string(body), "}")+","+tr+"}")
		got := map[string]int64{}
		for _, s := range resp.Suggestions {
			got[s.Text] = s.Count
		}
		if len(got) != len(want) {
			t.Errorf("%s: suggestions = %v, want %v", q, got, want)
			continue
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: suggestions = %v, want %v", q, got, want)
			}
		}
	}
	// A facet whose field can't be searched is not offered as a field.
	resp := postSuggest(t, srv, `{"q":"@a","cursor_pos":2}`)
	for _, s := range resp.Suggestions {
		if strings.HasPrefix(s.Text, "@a.*") {
			t.Errorf("invalid facet field offered: %+v", s)
		}
	}
}

// Fields a facet can't read get no value lookup at all: the executor
// here has no catalog or segments, so running a search would panic.
func TestSearchSuggest224_UnfacetableFieldsSkipTheExecutor(t *testing.T) {
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer:       buf,
		Metrics:      metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors:   map[string]*ingest.Extractor{},
		Executor:     query.NewExecutor(nil, nil, nil),
		MaxTimeRange: 24 * time.Hour,
	})
	for _, q := range []string{"status:", "@a.*:", "@a..b:", "@items[0]:"} {
		body, _ := json.Marshal(map[string]any{"q": q, "cursor_pos": len(q)})
		resp := postSuggest(t, srv, string(body))
		if len(resp.Suggestions) != 0 {
			t.Errorf("%s: suggestions = %+v, want none", q, resp.Suggestions)
		}
	}
}

func TestClassifyContext224_QuotedPaths(t *testing.T) {
	cases := map[string]string{
		`@label."com.dokku.process-type":`:     `attributes.label."com.dokku.process-type"`,
		`@label."com.dokku.process-type":we`:   `attributes.label."com.dokku.process-type"`,
		`service:api @"label"."app.k8s/name":`: `attributes.label."app.k8s/name"`,
	}
	for q, want := range cases {
		got := classifyContext(q, len(q))
		if got.kind != ctxValue || got.field != want {
			t.Errorf("classifyContext(%s) = %s %q; want value %q", q, got.kind, got.field, want)
		}
	}
}

func TestQuery224_FilterTreeWithQuotedField(t *testing.T) {
	srv := newDottedSuggestServer(t)
	post := func(body string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/query", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		srv.Handler().ServeHTTP(rr, req)
		return rr
	}
	tr := `"time_range":{"from":"2026-05-12T13:00:00Z","to":"2026-05-12T14:00:00Z"}`
	rr := post(`{` + tr + `,"filter":{"field":"attributes.label.\"com.dokku.process-type\"","op":"eq","value":"web"}}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	var resp struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Events) != 2 {
		t.Errorf("matched %d events, want 2", len(resp.Events))
	}
	rr = post(`{` + tr + `,"q":"@label.\"app.kubernetes.io/name\":db"}`)
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); rr.Code != http.StatusOK || err != nil || len(resp.Events) != 1 {
		t.Errorf("query text: %d %s", rr.Code, rr.Body)
	}
	rr = post(`{` + tr + `,"filter":{"field":"attributes.items[0].id","op":"exists"}}`)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("array-index filter: %d %s; want 400", rr.Code, rr.Body)
	}
}

// A facet whose field can't be searched comes back unavailable with
// its message, names itself in a facet_unavailable warning and counts
// under reason invalid_field; the search and the other facets are
// complete.
func TestQuery224_InvalidFieldFacet(t *testing.T) {
	srv := newDottedSuggestServer(t)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/query", bytes.NewBufferString(
		`{"time_range":{"from":"2026-05-12T13:00:00Z","to":"2026-05-12T14:00:00Z"},"q":"@label.\"com.dokku.process-type\":web","facets":["broken","service"]}`))
	req.Header.Set("Content-Type", "application/json")
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	var resp queryResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Events) != 2 {
		t.Errorf("events = %d, want 2", len(resp.Events))
	}
	broken := resp.Facets["broken"]
	if broken.Unavailable == nil || broken.Unavailable.Code != "invalid_field" || broken.Unavailable.Message != FacetInvalidFieldText || broken.Values == nil || len(broken.Values) != 0 {
		t.Errorf("broken facet = %+v", broken)
	}
	if svc := resp.Facets["service"]; svc.Unavailable != nil || len(svc.Values) != 1 || svc.Values[0].Count != 2 {
		t.Errorf("service facet = %+v", svc)
	}
	var warned bool
	for _, w := range resp.Warnings {
		if w.Code == "facet_unavailable" && len(w.Facets) == 1 && w.Facets[0] == "broken" {
			warned = true
		}
	}
	if !warned {
		t.Errorf("warnings = %+v, want facet_unavailable naming broken", resp.Warnings)
	}
	mr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(mr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(mr.Body.String(), `logpond_facet_unavailable_total{reason="invalid_field"} 1`) {
		t.Errorf("metric missing:\n%s", mr.Body)
	}
}

// A saved query on a quoted path is kept as written and runs: its q
// parses to the canonical field, and its filter tree is accepted.
func TestSavedQueries224_QuotedPath(t *testing.T) {
	srv := newDottedSuggestServer(t)
	for _, q := range []string{
		`{"time_range":{"from":"now-1h","to":"now"},"q":"@label.\"com.dokku.process-type\":web"}`,
		`{"time_range":{"from":"now-1h","to":"now"},"filter":{"field":"attributes.label.\"app.kubernetes.io/name\"","op":"eq","value":"api"}}`,
	} {
		body := `{"name":"` + strings.Repeat("x", len(q)%7+1) + `","query":` + q + `}`
		if rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", body); rr.Code != http.StatusCreated {
			t.Fatalf("create %s: %d %s", q, rr.Code, rr.Body)
		}
	}
	list := listSavedQueries(t, srv)
	if len(list.SavedQueries) != 2 {
		t.Fatalf("list = %+v", list)
	}
	var found bool
	for _, sq := range list.SavedQueries {
		if sq.Query.Q == `@label."com.dokku.process-type":web` {
			found = true
			res, err := parser.ParseStored(sq.Query.Q)
			if err != nil {
				t.Fatal(err)
			}
			leaf, ok := res.Filter.(query.Leaf)
			if g, isGroup := res.Filter.(query.Group); isGroup && len(g.Children) == 1 {
				leaf, ok = g.Children[0].(query.Leaf)
			}
			if !ok || leaf.Field != `attributes.label."com.dokku.process-type"` {
				t.Errorf("stored q parses to %+v", res.Filter)
			}
		}
	}
	if !found {
		t.Errorf("saved q not kept as written: %+v", list)
	}
	// Running the saved filter tree through /api/query finds its events.
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/query", bytes.NewBufferString(
		`{"time_range":{"from":"2026-05-12T13:00:00Z","to":"2026-05-12T14:00:00Z"},"filter":{"field":"attributes.label.\"app.kubernetes.io/name\"","op":"eq","value":"api"}}`))
	req.Header.Set("Content-Type", "application/json")
	srv.Handler().ServeHTTP(rr, req)
	var resp queryResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); rr.Code != http.StatusOK || err != nil || len(resp.Events) != 2 {
		t.Errorf("saved filter: %d %s", rr.Code, rr.Body)
	}
}

// suggest-type answers with the field in its canonical form.
func TestSuggestType224_Canonical(t *testing.T) {
	srv := newDottedSuggestServer(t)
	rr := promote154Do(t, srv, http.MethodGet, "/api/admin/promoted-attributes/suggest-type?field="+url.QueryEscape(`attributes."label"."com.dokku.process-type"`), "")
	var out suggestPromotedTypeResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &out); rr.Code != http.StatusOK || err != nil {
		t.Fatalf("%d %s", rr.Code, rr.Body)
	}
	if out.Field != `attributes.label."com.dokku.process-type"` || out.Sampled != 3 {
		t.Errorf("suggest-type = %+v", out)
	}
}

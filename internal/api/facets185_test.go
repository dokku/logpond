package api

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
)

// #185: a custom facet's cap takes 1-1000 (0 resets it to the default),
// the same range as a built-in cap, so the API and the Facets tab agree.
func TestFacets185_CustomCapRange(t *testing.T) {
	srv, _ := facet155Server(t)
	if rr := promote154Do(t, srv, http.MethodPost, "/api/facets", `{"name":"rid","field":"attributes.rid","cardinality_cap":25}`); rr.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rr.Code, rr.Body.String())
	}
	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodPatch, "/api/facets/rid", `{"cardinality_cap":1001}`},
		{http.MethodPatch, "/api/facets/rid", `{"cardinality_cap":-1}`},
		{http.MethodPost, "/api/facets", `{"name":"big","field":"attributes.big","cardinality_cap":1001}`},
		{http.MethodPost, "/api/facets", `{"name":"neg","field":"attributes.neg","cardinality_cap":-1}`},
	} {
		rr := promote154Do(t, srv, tc.method, tc.path, tc.body)
		var body facet155Err
		_ = json.Unmarshal(rr.Body.Bytes(), &body)
		if rr.Code != http.StatusBadRequest || body.Error.Code != "bad_request" || body.Error.Details["field"] != "cardinality_cap" {
			t.Errorf("%s %s %s: %d %s, want 400 bad_request with details.field cardinality_cap", tc.method, tc.path, tc.body, rr.Code, rr.Body.String())
		}
	}
	if f := facet155Get(t, srv, "rid"); f["cardinality_cap"] != float64(25) {
		t.Errorf("rid cap changed: %v", f)
	}
	for _, ok := range []string{`{"cardinality_cap":1000}`, `{"cardinality_cap":0}`} {
		if rr := promote154Do(t, srv, http.MethodPatch, "/api/facets/rid", ok); rr.Code != http.StatusOK {
			t.Errorf("patch %s: %d %s", ok, rr.Code, rr.Body.String())
		}
	}
	// A cap that isn't a number names the field on create too.
	rr := promote154Do(t, srv, http.MethodPost, "/api/facets", `{"name":"s","field":"attributes.s","cardinality_cap":"x"}`)
	var body facet155Err
	_ = json.Unmarshal(rr.Body.Bytes(), &body)
	if rr.Code != http.StatusBadRequest || body.Error.Details["field"] != "cardinality_cap" {
		t.Errorf("create with a string cap: %d %s", rr.Code, rr.Body.String())
	}
}

// facet185Server is facet155Server with a UI facet "rid" (number, cap 9)
// stored first and then hidden by a config facet of the same name.
func facet185Server(t *testing.T) (*Server, *audittest.Rec, *facets.Registry) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(context.Background(), config.Defaults()); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.CreateUI(context.Background(), facets.CreateInput{Name: "rid", Field: "attributes.rid", DisplayLabel: "Request", CardinalityCap: 9, ValueType: "number"}); err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Facets.Custom = []config.CustomFacet{{Name: "rid", Field: "attributes.request_id"}}
	if err := reg.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	rec := audittest.NewWithCatalog(t, cat)
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer:     buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{},
		Catalog:    cat,
		Facets:     reg,
		Audit:      rec.Recorder,
	})
	return srv, rec, reg
}

func TestFacets185_HiddenUIFacetListedAndDeleted(t *testing.T) {
	srv, rec, _ := facet185Server(t)
	rid := facet155Get(t, srv, "rid")
	hidden, ok := rid["hidden_ui_facet"].(map[string]any)
	if !ok || rid["source"] != "config" || hidden["field"] != "attributes.rid" || hidden["display_label"] != "Request" || hidden["cardinality_cap"] != float64(9) {
		t.Fatalf("rid = %v", rid)
	}
	if _, ok := facet155Get(t, srv, "service")["hidden_ui_facet"]; ok {
		t.Error("service has hidden_ui_facet")
	}

	if rr := promote154Do(t, srv, http.MethodDelete, "/api/facets/rid", ""); rr.Code != http.StatusNoContent {
		t.Fatalf("delete: %d %s", rr.Code, rr.Body.String())
	}
	rid = facet155Get(t, srv, "rid")
	if _, ok := rid["hidden_ui_facet"]; ok || rid["source"] != "config" || rid["field"] != "attributes.request_id" {
		t.Errorf("after delete rid = %v", rid)
	}
	// Nothing hidden now: the config facet can't be deleted.
	if rr := promote154Do(t, srv, http.MethodDelete, "/api/facets/rid", ""); rr.Code != http.StatusConflict {
		t.Errorf("second delete: %d %s", rr.Code, rr.Body.String())
	}

	rec.Flush()
	var del []string
	for _, r := range rec.Rows() {
		if r.Action == "facet.delete" && r.Outcome == "success" {
			del = append(del, r.DetailsJSON)
		}
	}
	if len(del) != 1 || !strings.Contains(del[0], `"field":"attributes.rid"`) || !strings.Contains(del[0], `"value_type":"number"`) || strings.Contains(del[0], "attributes.request_id") {
		t.Errorf("delete audit = %v", del)
	}
}

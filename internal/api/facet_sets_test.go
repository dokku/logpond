package api

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
)

func newFacetSetServer(t *testing.T) (*Server, *facets.Registry) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(context.Background(), config.Defaults()); err != nil {
		t.Fatalf("load registry: %v", err)
	}
	buf := ingest.NewBuffer(1 << 20)
	return New(Options{
		Buffer:     buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{},
		Catalog:    cat,
		Facets:     reg,
	}), reg
}

func decodeFacetSet(t *testing.T, body []byte) facetSetDTO {
	t.Helper()
	var out facetSetDTO
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return out
}

func listFacetSets(t *testing.T, srv *Server) []facetSetDTO {
	t.Helper()
	rr := doSavedQuery(t, srv, http.MethodGet, "/api/facet-sets", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("list status %d body=%s", rr.Code, rr.Body)
	}
	var out struct {
		FacetSets []facetSetDTO `json:"facet_sets"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	return out.FacetSets
}

func TestFacetSets_ListEmpty(t *testing.T) {
	srv, _ := newFacetSetServer(t)
	rr := doSavedQuery(t, srv, http.MethodGet, "/api/facet-sets", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	if got := strings.TrimSpace(rr.Body.String()); got != `{"facet_sets":[]}` {
		t.Errorf("body = %s, want an empty list", got)
	}
}

func TestFacetSets_CreateUpdateDelete(t *testing.T) {
	srv, _ := newFacetSetServer(t)
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/facet-sets",
		`{"name":"  Incidents ","facets":[{"name":"level","expanded":true},{"name":"service"}]}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("create status %d body=%s", rr.Code, rr.Body)
	}
	created := decodeFacetSet(t, rr.Body.Bytes())
	if !strings.HasPrefix(created.ID, "fs-") || created.Name != "Incidents" {
		t.Errorf("created = %+v, want an fs- id and the trimmed name", created)
	}
	want := []facetSetEntry{{Name: "level", Expanded: true}, {Name: "service"}}
	if len(created.Facets) != 2 || created.Facets[0] != want[0] || created.Facets[1] != want[1] {
		t.Errorf("facets = %+v, want %+v", created.Facets, want)
	}
	if _, err := time.Parse(time.RFC3339, created.CreatedAt); err != nil || created.CreatedAt != created.UpdatedAt {
		t.Errorf("timestamps %q/%q", created.CreatedAt, created.UpdatedAt)
	}

	if rr := doSavedQuery(t, srv, http.MethodPost, "/api/facet-sets", `{"name":"Incidents","facets":[]}`); rr.Code != http.StatusConflict || errorCode(t, rr) != "facet_set_conflict" {
		t.Errorf("duplicate: status %d body=%s", rr.Code, rr.Body)
	}

	// Rename only: facets stay.
	rr = doSavedQuery(t, srv, http.MethodPatch, "/api/facet-sets/"+created.ID, `{"name":"On call"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("rename status %d body=%s", rr.Code, rr.Body)
	}
	renamed := decodeFacetSet(t, rr.Body.Bytes())
	if renamed.Name != "On call" || len(renamed.Facets) != 2 || renamed.CreatedAt != created.CreatedAt {
		t.Errorf("renamed = %+v", renamed)
	}

	// Content only: name stays, order follows the request.
	rr = doSavedQuery(t, srv, http.MethodPatch, "/api/facet-sets/"+created.ID,
		`{"facets":[{"name":"host","expanded":false},{"name":"level","expanded":true}]}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("update status %d body=%s", rr.Code, rr.Body)
	}
	list := listFacetSets(t, srv)
	if len(list) != 1 || list[0].Name != "On call" || len(list[0].Facets) != 2 || list[0].Facets[0].Name != "host" || !list[0].Facets[1].Expanded {
		t.Errorf("list after update = %+v", list)
	}

	if rr := doSavedQuery(t, srv, http.MethodPost, "/api/facet-sets", `{"name":"Other","facets":[]}`); rr.Code != http.StatusCreated {
		t.Fatalf("create other: %d %s", rr.Code, rr.Body)
	}
	if rr := doSavedQuery(t, srv, http.MethodPatch, "/api/facet-sets/"+created.ID, `{"name":"Other"}`); rr.Code != http.StatusConflict {
		t.Errorf("rename onto taken name: status %d", rr.Code)
	}
	if rr := doSavedQuery(t, srv, http.MethodPatch, "/api/facet-sets/fs-missing", `{"name":"x"}`); rr.Code != http.StatusNotFound || errorCode(t, rr) != "not_found" {
		t.Errorf("patch missing: status %d body=%s", rr.Code, rr.Body)
	}

	if rr := doSavedQuery(t, srv, http.MethodDelete, "/api/facet-sets/"+created.ID, ""); rr.Code != http.StatusNoContent {
		t.Fatalf("delete status %d", rr.Code)
	}
	if rr := doSavedQuery(t, srv, http.MethodDelete, "/api/facet-sets/"+created.ID, ""); rr.Code != http.StatusNotFound {
		t.Errorf("delete again status %d, want 404", rr.Code)
	}
	if list := listFacetSets(t, srv); len(list) != 1 || list[0].Name != "Other" {
		t.Errorf("list after delete = %+v", list)
	}
}

func TestFacetSets_Validation(t *testing.T) {
	srv, _ := newFacetSetServer(t)
	cases := []struct {
		name, body, field string
	}{
		{"bad json", `{`, ""},
		{"no name", `{"facets":[]}`, "name"},
		{"blank name", `{"name":"  ","facets":[]}`, "name"},
		{"long name", `{"name":"` + strings.Repeat("x", 201) + `","facets":[]}`, "name"},
		{"no facets", `{"name":"a"}`, "facets"},
		{"facets not array", `{"name":"a","facets":{"level":true}}`, "facets"},
		{"blank facet", `{"name":"a","facets":[{"name":""}]}`, "facets[0].name"},
		{"duplicate facet", `{"name":"a","facets":[{"name":"level"},{"name":"level"}]}`, "facets[1].name"},
		{"unknown facet", `{"name":"a","facets":[{"name":"level"},{"name":"nope"}]}`, "facets[1].name"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := doSavedQuery(t, srv, http.MethodPost, "/api/facet-sets", tc.body)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status %d body=%s", rr.Code, rr.Body)
			}
			var env errorEnvelope
			if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
				t.Fatal(err)
			}
			if env.Error.Code != "bad_request" {
				t.Errorf("code = %s", env.Error.Code)
			}
			if tc.field != "" && env.Error.Details["field"] != tc.field {
				t.Errorf("details = %v, want field %s", env.Error.Details, tc.field)
			}
		})
	}
	if list := listFacetSets(t, srv); len(list) != 0 {
		t.Errorf("rejected requests stored sets: %+v", list)
	}
}

// A custom facet deleted after the set was saved stays in the stored
// set; the list returns it and the UI skips it when applying.
func TestFacetSets_KeepsDeletedFacet(t *testing.T) {
	srv, reg := newFacetSetServer(t)
	ctx := context.Background()
	if _, err := reg.CreateUI(ctx, facets.CreateInput{Name: "endpoint", Field: "attributes.http.endpoint"}); err != nil {
		t.Fatalf("create facet: %v", err)
	}
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/facet-sets", `{"name":"HTTP","facets":[{"name":"endpoint","expanded":true},{"name":"level"}]}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rr.Code, rr.Body)
	}
	if _, err := reg.DeleteUI(ctx, "endpoint"); err != nil {
		t.Fatalf("delete facet: %v", err)
	}
	list := listFacetSets(t, srv)
	if len(list) != 1 || len(list[0].Facets) != 2 || list[0].Facets[0].Name != "endpoint" {
		t.Errorf("list = %+v, want the stored entries unchanged", list)
	}
	// Saving the set again without the deleted facet works; with it, the
	// name is rejected.
	id := list[0].ID
	if rr := doSavedQuery(t, srv, http.MethodPatch, "/api/facet-sets/"+id, `{"facets":[{"name":"level"}]}`); rr.Code != http.StatusOK {
		t.Errorf("patch without deleted facet: %d %s", rr.Code, rr.Body)
	}
	if rr := doSavedQuery(t, srv, http.MethodPatch, "/api/facet-sets/"+id, `{"facets":[{"name":"endpoint"}]}`); rr.Code != http.StatusBadRequest {
		t.Errorf("patch with deleted facet: %d %s", rr.Code, rr.Body)
	}
}

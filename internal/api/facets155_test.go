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

// facet155Server is an API server whose config sets level's cap to 10,
// with an audittest recorder.
func facet155Server(t *testing.T) (*Server, *audittest.Rec) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	cfg := config.Defaults()
	cfg.Facets.Builtin.Level.Cap = 10
	reg := facets.New(facets.Options{Catalog: cat})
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
	return srv, rec
}

type facet155Err struct {
	Error struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	} `json:"error"`
}

func facet155Get(t *testing.T, srv *Server, name string) map[string]any {
	t.Helper()
	rr := promote154Do(t, srv, http.MethodGet, "/api/facets", "")
	var body struct {
		Facets []map[string]any `json:"facets"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	for _, f := range body.Facets {
		if f["name"] == name {
			return f
		}
	}
	t.Fatalf("facet %s missing", name)
	return nil
}

func TestFacets155_ListShape(t *testing.T) {
	srv, _ := facet155Server(t)
	host := facet155Get(t, srv, "host")
	if host["cap_source"] != "default" || host["cardinality_cap"] != float64(50) {
		t.Errorf("host = %v", host)
	}
	if _, ok := host["ui_cardinality_cap"]; ok {
		t.Errorf("host has ui_cardinality_cap: %v", host)
	}
	if lvl := facet155Get(t, srv, "level"); lvl["cap_source"] != "config" {
		t.Errorf("level = %v", lvl)
	}
	if rr := promote154Do(t, srv, http.MethodPost, "/api/facets", `{"name":"rid","field":"attributes.rid"}`); rr.Code != 201 {
		t.Fatalf("create = %d %s", rr.Code, rr.Body)
	}
	rid := facet155Get(t, srv, "rid")
	if _, ok := rid["cap_source"]; ok {
		t.Errorf("custom facet has cap_source: %v", rid)
	}
}

func TestFacets155_PatchBuiltin(t *testing.T) {
	srv, _ := facet155Server(t)
	for _, tc := range []struct {
		name, path, body string
		status           int
		code, field      string
		check            func(map[string]any) bool
	}{
		{"set", "/api/facets/host", `{"cardinality_cap":7}`, 200, "", "", func(f map[string]any) bool {
			return f["cardinality_cap"] == float64(7) && f["cap_source"] == "ui" && f["ui_cardinality_cap"] == float64(7)
		}},
		{"same value", "/api/facets/host", `{"cardinality_cap":7}`, 200, "", "", func(f map[string]any) bool { return f["cardinality_cap"] == float64(7) }},
		{"clear", "/api/facets/host", `{"cardinality_cap":0}`, 200, "", "", func(f map[string]any) bool {
			_, has := f["ui_cardinality_cap"]
			return f["cardinality_cap"] == float64(50) && f["cap_source"] == "default" && !has
		}},
		{"empty", "/api/facets/host", `{}`, 200, "", "", nil},
		{"null", "/api/facets/host", `{"cardinality_cap":null}`, 200, "", "", nil},
		{"config wins", "/api/facets/level", `{"cardinality_cap":25}`, 200, "", "", func(f map[string]any) bool {
			return f["cardinality_cap"] == float64(10) && f["cap_source"] == "config" && f["ui_cardinality_cap"] == float64(25)
		}},
		{"equal label", "/api/facets/host", `{"display_label":"Host","cardinality_cap":9}`, 200, "", "", func(f map[string]any) bool {
			return f["cardinality_cap"] == float64(9)
		}},
		{"max", "/api/facets/host", `{"cardinality_cap":1000}`, 200, "", "", nil},
		{"over max", "/api/facets/host", `{"cardinality_cap":1001}`, 400, "bad_request", "cardinality_cap", nil},
		{"negative", "/api/facets/host", `{"cardinality_cap":-1}`, 400, "bad_request", "cardinality_cap", nil},
		{"string", "/api/facets/host", `{"cardinality_cap":"7"}`, 400, "bad_request", "cardinality_cap", nil},
		{"fraction", "/api/facets/host", `{"cardinality_cap":7.5}`, 400, "bad_request", "cardinality_cap", nil},
		{"bad json", "/api/facets/host", `{`, 400, "bad_request", "", nil},
		{"other label", "/api/facets/host", `{"display_label":"Hosts"}`, 409, "facet_conflict", "display_label", nil},
		{"unknown", "/api/facets/nope", `{"cardinality_cap":5}`, 404, "not_found", "", nil},
	} {
		rr := promote154Do(t, srv, http.MethodPatch, tc.path, tc.body)
		if rr.Code != tc.status {
			t.Errorf("%s: status %d %s", tc.name, rr.Code, rr.Body)
			continue
		}
		if tc.status >= 400 {
			var e facet155Err
			_ = json.Unmarshal(rr.Body.Bytes(), &e)
			if e.Error.Code != tc.code {
				t.Errorf("%s: code %q", tc.name, e.Error.Code)
			}
			if got, _ := e.Error.Details["field"].(string); got != tc.field {
				t.Errorf("%s: details.field %q, want %q (%s)", tc.name, got, tc.field, rr.Body)
			}
			continue
		}
		if tc.check != nil {
			var f map[string]any
			_ = json.Unmarshal(rr.Body.Bytes(), &f)
			if !tc.check(f) {
				t.Errorf("%s: body %v", tc.name, f)
			}
		}
	}
	if rr := promote154Do(t, srv, http.MethodDelete, "/api/facets/host", ""); rr.Code != 409 {
		t.Errorf("delete built-in = %d", rr.Code)
	}
}

// The effective cap is what queries use.
func TestFacets155_QueryUsesEffectiveCap(t *testing.T) {
	srv, _ := facet155Server(t)
	if rr := promote154Do(t, srv, http.MethodPatch, "/api/facets/host", `{"cardinality_cap":7}`); rr.Code != 200 {
		t.Fatal(rr.Body)
	}
	specs, _ := srv.resolveFacetSpecs(nil)
	got := map[string]int{}
	for _, sp := range specs {
		got[sp.Name] = sp.CardinalityCap
	}
	if got["host"] != 7 || got["level"] != 10 || got["service"] != 100 {
		t.Errorf("specs = %v", got)
	}
}

func TestFacets155_AuditRows(t *testing.T) {
	srv, rec := facet155Server(t)
	for _, b := range []string{`{"cardinality_cap":25}`, `{"cardinality_cap":25}`, `{"cardinality_cap":0}`, `{"cardinality_cap":5000}`} {
		promote154Do(t, srv, http.MethodPatch, "/api/facets/level", b)
	}
	rec.Flush()
	rows := rec.Rows()
	if len(rows) != 4 {
		t.Fatalf("rows = %d", len(rows))
	}
	for i, r := range rows {
		if r.Action != "facet.update" || r.TargetType != "facet" || r.TargetID != "level" {
			t.Errorf("row %d = %+v", i, r)
		}
	}
	if d := rows[0].DetailsJSON; !strings.Contains(d, `"ui_cardinality_cap":null`) || !strings.Contains(d, `"ui_cardinality_cap":25`) || strings.Contains(d, `"cardinality_cap":10`) {
		t.Errorf("set under config: %s", d)
	}
	if d := rows[1].DetailsJSON; strings.Contains(d, "before") {
		t.Errorf("no-op recorded a change: %s", d)
	}
	if d := rows[2].DetailsJSON; !strings.Contains(d, `"after":{`) || !strings.Contains(d, `"ui_cardinality_cap":null`) {
		t.Errorf("clear: %s", d)
	}
	if rows[3].Outcome != "failure" || rows[3].ErrorCode != "bad_request" {
		t.Errorf("over max: %+v", rows[3])
	}
}

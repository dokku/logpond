package ui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
)

// promote154Views builds sidebar views for a built-in facet, an
// attribute facet, a core-field custom facet and a promoted attribute.
func promote154Views() []facetView {
	return toFacetViews([]facets.Definition{
		{Name: "level", Field: "level", DisplayLabel: "Level", Kind: facets.KindBuiltin},
		{Name: "endpoint", Field: "attributes.http.endpoint", DisplayLabel: "Endpoint", Kind: facets.KindCustom},
		{Name: "svc", Field: "service", DisplayLabel: "Svc", Kind: facets.KindCustom},
		{Name: "status_code", Field: "attributes.http.status_code", DisplayLabel: "Status code", ValueType: "number", Kind: facets.KindCustom},
	}, map[string]query.FacetResult{
		"level":       {Values: []query.FacetValue{{Value: "error", Count: 3}}},
		"endpoint":    {Values: []query.FacetValue{{Value: "/a", Count: 2}}},
		"svc":         {Values: []query.FacetValue{{Value: "api", Count: 2}}},
		"status_code": {Values: []query.FacetValue{{Value: "500", Count: 1}}},
	})
}

func TestMarkFacetMenus(t *testing.T) {
	t.Parallel()
	known := func(f string) bool { return strings.EqualFold(f, "attributes.http.status_code") }

	views := promote154Views()
	markFacetMenus(views, known, true)
	want := map[string]bool{"level": false, "endpoint": true, "svc": false, "status_code": false}
	for _, v := range views {
		if v.Promotable != want[v.Name] {
			t.Errorf("%s: Promotable = %v, want %v", v.Name, v.Promotable, want[v.Name])
		}
		if !v.EditInAdmin {
			t.Errorf("%s: EditInAdmin false for an admin", v.Name)
		}
	}
	if got := views[1].PromoteField(); got != "attributes.http.endpoint" {
		t.Errorf("PromoteField = %q", got)
	}

	views = promote154Views()
	markFacetMenus(views, known, false)
	for _, v := range views {
		if v.Promotable || v.EditInAdmin {
			t.Errorf("%s: admin items for a viewer", v.Name)
		}
	}

	// An attribute path promote.ValidateName rejects is not promotable.
	bad := []facetView{{Name: "x", Field: "@a.*"}}
	markFacetMenus(bad, nil, true)
	if bad[0].Promotable {
		t.Error("invalid path is promotable")
	}

	// #224: a facet on a dotted key offers Promote.
	dotted := []facetView{{Name: "proc", Field: `@label."com.dokku.process-type"`}}
	markFacetMenus(dotted, func(string) bool { return false }, true)
	if !dotted[0].Promotable || dotted[0].PromoteField() != `attributes.label."com.dokku.process-type"` {
		t.Errorf("dotted facet: Promotable = %v, PromoteField = %q", dotted[0].Promotable, dotted[0].PromoteField())
	}
}

func TestFacetMenu_Renders(t *testing.T) {
	t.Parallel()
	if !slices.Contains(slotNames, "facet-header-actions") {
		t.Fatal("facet-header-actions slot not registered")
	}
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	views := promote154Views()
	markFacetMenus(views, func(string) bool { return false }, true)
	for _, v := range views {
		body, err := tmpl.render("fragments/facet.html", v)
		if err != nil {
			t.Fatal(err)
		}
		html := string(body)
		for _, want := range []string{
			`x-data="promote154FacetMenu()"`,
			`aria-label="` + v.Label + ` facet options"`,
			`aria-haspopup="menu"`,
			"Copy field name",
			`href="/admin/facets?facet=` + v.Name + `"`,
			// Fields reach Alpine through data attributes, never spliced
			// into an expression (an @field isn't valid JavaScript).
			`data-copy-field="` + v.Field + `"`,
			`copy($root.dataset.copyField)`,
		} {
			if !strings.Contains(html, want) {
				t.Errorf("%s: missing %q", v.Name, want)
			}
		}
		if strings.Contains(html, "copy(@") || strings.Contains(html, "promote(attributes") {
			t.Errorf("%s: a field is spliced into an Alpine expression", v.Name)
		}
		if got := strings.Contains(html, "Promote this field"); got != v.Promotable {
			t.Errorf("%s: Promote shown = %v, want %v", v.Name, got, v.Promotable)
		}
	}

	viewer := promote154Views()
	markFacetMenus(viewer, nil, false)
	body, err := tmpl.render("fragments/facet.html", viewer[1])
	if err != nil {
		t.Fatal(err)
	}
	html := string(body)
	if strings.Contains(html, "Promote this field") || strings.Contains(html, "Edit facet in Admin") || !strings.Contains(html, "Copy field name") {
		t.Errorf("viewer menu wrong:\n%s", html)
	}
}

func promote154Server(t *testing.T, promoted []promote.Field) (*Server, *promote.Registry) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	fr := facets.New(facets.Options{Catalog: cat})
	cfg := config.Defaults()
	cfg.Facets.Custom = []config.CustomFacet{
		{Name: "endpoint", Field: "attributes.http.endpoint"},
		{Name: "status_code", Field: "attributes.http.status_code"},
	}
	if err := fr.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	reg := promote.NewRegistry(cat, promote.NewSet(nil), nil)
	if err := reg.Load(context.Background(), promoted); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Catalog: cat, Facets: fr, Promotions: reg, FacetSampleSize: 24})
	if err != nil {
		t.Fatal(err)
	}
	return s, reg
}

func TestBuildResultsViewQ_MarksFacetMenus(t *testing.T) {
	t.Parallel()
	s, reg := promote154Server(t, []promote.Field{{Name: "attributes.http.status_code", Type: promote.TypeNumber}})
	// A parked (over_limit or config_wins) field is known too.
	if _, err := reg.Create(context.Background(), promote.Field{Name: "attributes.HTTP.endpoint", Type: promote.TypeString}); err != nil {
		t.Fatal(err)
	}
	resp := query.Response{Facets: map[string]query.FacetResult{
		"endpoint":    {Values: []query.FacetValue{{Value: "/a", Count: 1}}},
		"status_code": {Values: []query.FacetValue{{Value: "200", Count: 1}}},
		"service":     {Values: []query.FacetValue{{Value: "api", Count: 1}}},
	}}
	view := s.buildResultsViewQ(httptest.NewRequest(http.MethodGet, "/", nil), resp, query.Request{}, "")
	if len(view.Sidebar) == 0 {
		t.Fatal("empty sidebar")
	}
	for _, v := range view.Sidebar {
		if v.Promotable {
			t.Errorf("%s promotable though known or core", v.Name)
		}
		if !v.EditInAdmin {
			t.Errorf("%s: EditInAdmin not set", v.Name)
		}
	}
	if _, err := reg.Delete(context.Background(), "attributes.http.endpoint"); err != nil {
		t.Fatal(err)
	}
	view = s.buildResultsViewQ(httptest.NewRequest(http.MethodGet, "/", nil), resp, query.Request{}, "")
	for _, v := range view.Sidebar {
		if v.Name == "endpoint" && !v.Promotable {
			t.Error("endpoint not promotable after its promotion was removed")
		}
	}

	// Without a registry the sidebar renders unmarked.
	s.promotions = nil
	view = s.buildResultsViewQ(httptest.NewRequest(http.MethodGet, "/", nil), resp, query.Request{}, "")
	for _, v := range view.Sidebar {
		if v.Promotable || v.EditInAdmin {
			t.Errorf("%s marked without a registry", v.Name)
		}
	}
}

func TestPromoteCardAndDialog_Render(t *testing.T) {
	t.Parallel()
	s, _ := promote154Server(t, nil)
	r := mountAdmin(t, s)
	req := httptest.NewRequest(http.MethodGet, "/admin/facets", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	html := rr.Body.String()
	for _, want := range []string{
		`id="promoted-pane"`, `x-data="promote154Admin()"`, "+ Promote field",
		"Changes apply to segments sealed after you save.",
		`x-data="promote154Dialog()"`, `role="dialog"`, `aria-modal="true"`, "<legend>Type</legend>",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("admin facets missing %q", want)
		}
	}
	if strings.Contains(html, `id="pf154-status"`) {
		t.Error("search toast rendered on admin")
	}

	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("search.html", pageData{Title: "Search", View: "search", Page: searchPage{}, Auth: authView{IsAdmin: true}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `x-data="promote154Dialog()"`) || !strings.Contains(string(body), `id="pf154-status"`) {
		t.Error("search page lacks the promote dialog or its status")
	}
	// #157: viewers don't get the dialog.
	body, err = tmpl.render("search.html", pageData{Title: "Search", View: "search", Page: searchPage{}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), `id="pf154-status"`) {
		t.Error("promote dialog rendered for a viewer")
	}
	body, err = tmpl.render("tail.html", pageData{Title: "Tail", View: "tail", Page: tailPage{}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "promote154Dialog") {
		t.Error("promote dialog rendered on tail")
	}
}

package ui

import (
	"context"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/query"
)

// #224: keys holding dots in the expanded row's quick filters, value
// suggestions and the facet sidebar.

func TestQuickFilterSlots224_DottedKeys(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.render("fragments/result_row.html", quickFilterEvent())
	if err != nil {
		t.Fatal(err)
	}
	html := string(out)
	for _, want := range []string{
		// The label is the dotted key; the field is the quoted path.
		`data-qf-action="filter" data-field="@label.&#34;com.dokku.process-type&#34;" data-value="web" data-value-type="string" aria-label="Filter to label.com.dokku.process-type:web"`,
		`data-qf-action="filter" data-field="@label.&#34;app.kubernetes.io/name&#34;" data-value="api"`,
		`data-qf-action="filter" data-field="@&#34;a.b&#34;" data-value="dotted"`,
		`data-qf-action="filter" data-field="@café" data-value="crème"`,
		`<dt>label.com.dokku.process-type</dt>`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("row missing %q", want)
		}
	}
	if strings.Contains(html, `data-value="star"`) || strings.Contains(html, `data-value="empty key"`) {
		t.Error("keys DuckDB can't address got filter actions")
	}
}

func TestClassifySuggestContext224_QuotedPaths(t *testing.T) {
	for q, want := range map[string]string{
		`@label."com.dokku.process-type":`:   `attributes.label."com.dokku.process-type"`,
		`@label."app.kubernetes.io/name":ap`: `attributes.label."app.kubernetes.io/name"`,
		`level:error @"a"."b":`:              "attributes.a.b",
	} {
		got := classifySuggestContext(q, len(q))
		if got.kind != sctxValue || got.field != want {
			t.Errorf("classifySuggestContext(%s) = %+v; want value field %q", q, got, want)
		}
	}
}

func TestFacetViews224_InvalidField(t *testing.T) {
	defs := []facets.Definition{
		{Name: "proc", Field: `attributes.label."com.dokku.process-type"`, DisplayLabel: "Process type", Kind: facets.KindCustom},
		{Name: "broken", Field: "attributes.a.*", DisplayLabel: "Broken", Kind: facets.KindCustom},
	}
	views := toFacetViews(defs, map[string]query.FacetResult{
		"proc":   {Values: []query.FacetValue{{Value: "web", Count: 2}}},
		"broken": {Unavailable: query.FacetInvalidField, Values: []query.FacetValue{}},
	})
	if views[0].Field != `@label."com.dokku.process-type"` {
		t.Errorf("facet field = %q", views[0].Field)
	}
	if views[1].UnavailableText != "This facet's field can't be searched, so it isn't counted." {
		t.Errorf("unavailable text = %q", views[1].UnavailableText)
	}
	markFacetMenus(views, func(string) bool { return false }, true)
	if !views[0].Promotable || views[1].Promotable {
		t.Errorf("Promotable = %v, %v; want the dotted facet only", views[0].Promotable, views[1].Promotable)
	}
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("fragments/facet.html", views[1])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "can&#39;t be searched") {
		t.Errorf("invalid facet:\n%s", body)
	}
	if strings.Contains(string(body), "Promote this field") {
		t.Errorf("invalid facet offers Promote:\n%s", body)
	}
	body, err = tmpl.render("fragments/facet.html", views[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `data-field="@label.&#34;com.dokku.process-type&#34;"`) {
		t.Errorf("dotted facet value field missing:\n%s", body)
	}
}

// Fields a facet can't read get no value lookup: the executor here has
// no catalog or segments, so running a search would panic. A custom
// facet on such a field isn't offered as a field.
func TestSuggest224_UnfacetableFields(t *testing.T) {
	cfg := config.Defaults()
	cfg.Facets.Custom = []config.CustomFacet{{Name: "broken", Field: "attributes.a.*"}, {Name: "proc", Field: `attributes.label."com.dokku.process-type"`}}
	reg := facets.New(facets.Options{})
	if err := reg.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Executor: query.NewExecutor(nil, nil, nil), Facets: reg, MaxTimeRange: 86400})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { _ = recover() }()
		s.valueSuggestions(context.Background(), "service", "", 5)
		t.Error("the nil executor did not panic, so this test proves nothing")
	}()
	for _, q := range []string{"status:", "@a.*:", "@a..b:", "@items[0]:"} {
		c := classifySuggestContext(q, len(q))
		if got := s.valueSuggestions(context.Background(), c.field, c.partial, 5); len(got) != 0 {
			t.Errorf("%s: suggestions = %+v, want none", q, got)
		}
	}
	items := s.fieldSuggestions("@", 20)
	var proc bool
	for _, it := range items {
		if strings.HasPrefix(it.Text, "@a.*") {
			t.Errorf("invalid facet field offered: %+v", it)
		}
		if it.Text == `@label."com.dokku.process-type"` {
			proc = true
		}
	}
	if !proc {
		t.Errorf("dotted facet field not offered: %+v", items)
	}
}

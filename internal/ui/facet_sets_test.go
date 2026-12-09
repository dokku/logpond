package ui

import (
	"strings"
	"testing"
)

// TestSearchPage_RendersFacetSetsPanel checks the #79 fragment: the
// Facets header with the set picker sits in the sidebar above #facets, outside
// the search form, and the panel's controls send nothing with a search.
func TestSearchPage_RendersFacetSetsPanel(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("search.html", pageData{Title: "Search", View: "search", Page: searchPage{}})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	sidebar := strings.Index(html, `<aside class="sidebar">`)
	panel := strings.Index(html, `x-data="facetSets()"`)
	facets := strings.Index(html, `id="facets"`)
	formEnd := strings.Index(html, `</form>`)
	if sidebar < 0 || panel < sidebar || facets < panel {
		t.Fatalf("facet sets panel not between the sidebar and #facets (sidebar=%d, panel=%d, facets=%d)", sidebar, panel, facets)
	}
	if panel < formEnd {
		t.Errorf("facet sets panel is inside the search form")
	}
	fragment := html[panel:facets]
	for _, want := range []string{
		`<span class="caption fs79-caption">Facets</span>`,
		`aria-label="Facet set: All facets, customize"`,
		`aria-controls="fs79-panel"`,
		`aria-labelledby="fs79-panel-title"`,
		`<span>Facet set</span>`,
		`<span>Set name</span>`,
		`>Save set</button>`,
		`>Cancel</button>`,
		`aria-label="Close"`,
	} {
		if !strings.Contains(fragment, want) {
			t.Errorf("panel is missing %s", want)
		}
	}
	if strings.Contains(fragment, ` name="`) {
		t.Errorf("panel has a named control")
	}
}

// The sidebar facets carry their name so a set can find them.
func TestFacetFragment_HasFacetName(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("fragments/facet.html", facetView{Name: "status_code", Label: "Status code", Field: "@http.status_code"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `data-facet="status_code"`) {
		t.Errorf("facet section has no data-facet: %s", body)
	}
}

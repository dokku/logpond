package ui

import (
	"strings"
	"testing"
)

// TestSearchPage_RendersSavedQueryControls checks the #37 fragments: the
// Saved picker in the time range row and Save query after Search.
func TestSearchPage_RendersSavedQueryControls(t *testing.T) {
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
	picker := strings.Index(html, `x-data="savedQueryPicker()"`)
	bar := strings.Index(html, `class="row search-bar-row"`)
	search := strings.Index(html, `>Search</button>`)
	save := strings.Index(html, `x-data="savedQuerySave()"`)
	if picker < 0 || bar < 0 || picker > bar {
		t.Errorf("Saved picker not rendered in the time range row (picker=%d, bar=%d)", picker, bar)
	}
	if save < 0 || search < 0 || save < search {
		t.Errorf("Save query not rendered after Search (save=%d, search=%d)", save, search)
	}
	// The popover's inputs must not be sent with the search form.
	popover := html[save:]
	popover = popover[:strings.Index(popover, "</form>")]
	if strings.Contains(popover, ` name="`) {
		t.Errorf("save popover has a named input; the search form would send it")
	}
}

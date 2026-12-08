package ui

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query/parser"
)

// TestSearchPage_RendersFilterTreeEditor checks the #38 fragment: the
// Advanced toggle sits between the search bar and the submit row, and
// the editor's popover sends nothing with the search form.
func TestSearchPage_RendersFilterTreeEditor(t *testing.T) {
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
	bar := strings.Index(html, `class="row search-bar-row"`)
	editor := strings.Index(html, `x-data="filterTree()"`)
	submit := strings.Index(html, `class="row submit-row"`)
	if bar < 0 || editor < bar || submit < editor {
		t.Fatalf("filter tree editor not rendered between the search bar and submit row (bar=%d, editor=%d, submit=%d)", bar, editor, submit)
	}
	part := html[editor:submit]
	part = part[:strings.Index(part, "</datalist>")]
	for _, want := range []string{`aria-controls="ft38-editor"`, `aria-expanded="false"`, `Advanced`, `id="ft38-editor"`} {
		if !strings.Contains(part, want) {
			t.Errorf("editor markup missing %s", want)
		}
	}
	if strings.Contains(part, ` name="`) {
		t.Errorf("filter tree editor has a named input; the search form would send it")
	}
}

type filterTreeCase struct {
	Q      string `json:"q"`
	Filter any    `json:"filter"`
	Search any    `json:"search"`
	Text   string `json:"text"`
}

// parsedJSON is the parser's result as the JSON /api/parse-query sends.
func parsedJSON(t *testing.T, q string) (filter, search any) {
	t.Helper()
	res, err := parser.Parse(q)
	if err != nil {
		t.Fatalf("parse %q: %v", q, err)
	}
	if res.Filter != nil {
		raw, err := json.Marshal(res.Filter)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &filter); err != nil {
			t.Fatal(err)
		}
	}
	if res.Search != "" {
		search = res.Search
	}
	return filter, search
}

// TestFilterTreeRoundTrip checks the round trip of the #38 editor with
// the fixture its Vitest suite shares: each case's tree is what the
// parser returns for q, and the text the editor writes for that tree
// (checked by tests/ui/unit/38-filter-tree.test.mjs) parses back to the
// same tree and free-text search.
func TestFilterTreeRoundTrip(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../tests/ui/unit/38-filter-tree.roundtrip.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []filterTreeCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no round-trip cases")
	}
	for _, c := range cases {
		filter, search := parsedJSON(t, c.Q)
		if !reflect.DeepEqual(filter, c.Filter) || !reflect.DeepEqual(search, c.Search) {
			t.Errorf("%q: fixture tree is stale; parser gives filter=%v search=%v", c.Q, filter, search)
			continue
		}
		f2, s2 := parsedJSON(t, c.Text)
		if !reflect.DeepEqual(f2, filter) || !reflect.DeepEqual(s2, search) {
			t.Errorf("%q written as %q parses to filter=%v search=%v, want filter=%v search=%v", c.Q, c.Text, f2, s2, filter, search)
		}
	}
}

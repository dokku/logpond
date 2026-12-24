package ui

import (
	"database/sql"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// TestTemplates_Parse verifies the embedded template set parses cleanly
// at construction time. A missing `{{define ...}}` or a referenced
// fragment that doesn't exist would otherwise only fail at runtime when
// the bad page is requested.
func TestTemplates_Parse(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatalf("loadTemplates: %v", err)
	}
	for _, name := range []string{
		"search.html", "tail.html", "admin.html",
		"fragments/topbar.html",
		"fragments/head.html",
		"fragments/result_list.html",
		"fragments/result_row.html",
		"fragments/facet.html",
		"fragments/suggestion_list.html",
		"fragments/count_indicator.html",
		"fragments/tail_event.html",
		"fragments/load_more.html",
		"fragments/error.html",
	} {
		if tmpl.root.Lookup(name) == nil {
			t.Errorf("template %q not registered", name)
		}
	}
}

// TestSearchPage_RendersTopBarAndForm runs the full Search-view render
// against a minimal data set and looks for known landmarks.
func TestSearchPage_RendersTopBarAndForm(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("search.html", pageData{
		Title:   "Search",
		View:    "search",
		Archive: ArchiveInfo{Kind: "s3", Detail: "s3://bucket/prefix"},
		Page:    searchPage{},
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	for _, want := range []string{
		"<title>Search · Logpond</title>",
		`href="/static/css/app.css"`,
		`hx-post="/ui/query"`,
		`hx-post="/ui/search-suggest"`,
		`hx-post="/ui/query/count"`,
		`id="results"`,
		`Last 1 hour`,
		`<a href="/" class="active">Search</a>`, // active nav highlights search view
		`s3`,                                    // archive pill mentions the backend kind
	} {
		if !strings.Contains(html, want) {
			t.Errorf("search.html missing %q", want)
		}
	}
}

// TestPages_LoadAppJSBeforeAlpine guards the script order in the shared
// head. Alpine starts as soon as its script executes, so app.js (which
// registers every Alpine.data component from an alpine:init listener)
// must come first or every x-data="searchView()" / "tailView()" /
// "themeController()" on the page is undefined.
func TestPages_LoadAppJSBeforeAlpine(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	pages := map[string]any{
		"search.html": searchPage{},
		"tail.html":   tailPage{RateCap: 100},
		"admin.html":  adminPage{},
	}
	for name, page := range pages {
		body, err := tmpl.render(name, pageData{Title: "T", View: strings.TrimSuffix(name, ".html"), Page: page})
		if err != nil {
			t.Fatalf("render %s: %v", name, err)
		}
		html := string(body)
		app := strings.Index(html, `src="/static/js/app.js"`)
		alpine := strings.Index(html, `src="/static/vendor/alpine.min.js"`)
		if app < 0 || alpine < 0 {
			t.Fatalf("%s: missing app.js (%d) or alpine (%d) script tag", name, app, alpine)
		}
		if app > alpine {
			t.Errorf("%s: app.js loads after alpine.min.js; Alpine components would never register", name)
		}
	}
}

// TestTailPage_FilterBarWiring checks the hooks the live tail view relies
// on: the filter input feeds tailView via tail-filter-change, handles
// keyboard navigation (Escape closes the dropdown covering the controls),
// and the placeholder hides once a tail is running.
func TestTailPage_FilterBarWiring(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("tail.html", pageData{Title: "Live tail", View: "tail", Page: tailPage{RateCap: 100}})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	for _, want := range []string{
		`x-data="tailView()"`,
		`ws-connect="/ui/query/stream"`,
		`x-on:input="$dispatch('tail-filter-change', q)"`,
		`x-on:keydown="onKeydown($event)"`,
		`:disabled="!canStart() || running"`,
		`<p class="placeholder muted" x-show="!running">`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("tail.html missing %q", want)
		}
	}
}

// TestResultListFragment_RendersFacetsAndRows feeds a small dataset
// through the fragment and asserts the meaningful pieces of HTML are
// present. Snapshot-style: doesn't compare the full body, only the
// load-bearing markers each consumer relies on.
func TestResultListFragment_RendersFacetsAndRows(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 5, 12, 14, 55, 33, 882_000_000, time.UTC)
	resp := query.Response{
		Events: []query.ResultEvent{
			{
				Timestamp: now,
				Service:   sql.NullString{String: "api", Valid: true},
				Level:     sql.NullString{String: "error", Valid: true},
				Message:   sql.NullString{String: "db connection refused", Valid: true},
				Host:      sql.NullString{String: "app-1", Valid: true},
				Source:    "dokku",
				Raw:       `{"timestamp":"2026-05-12T14:55:33.882Z"}`,
				SegmentID: "202605121400",
			},
		},
		NextCursor: "Y3Vyc29yLXRva2Vu",
		Stats:      query.Stats{RowsReturned: 1, RowsScanned: 100, SegmentsRead: 2, DurationMs: 12},
		Facets: map[string]query.FacetResult{
			"service": {
				Values:         []query.FacetValue{{Value: "api", Count: 12420}},
				CardinalityCap: 100,
				SampleSegments: 1,
			},
		},
	}

	view := resultsView{
		Events:     []eventView{toEventView(resp.Events[0])},
		NextCursor: resp.NextCursor,
		RequestB64: "cmVx",
		Stats:      resp.Stats,
		Sidebar: toFacetViews([]facets.Definition{
			{Name: "service", DisplayLabel: "Service", CardinalityCap: 100, Kind: facets.KindBuiltin},
		}, resp.Facets),
	}

	body, err := tmpl.render("fragments/result_list.html", view)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	for _, want := range []string{
		`hx-swap-oob="innerHTML:#facets"`,
		`Service`,
		`db connection refused`,
		`14:55:33.882`,
		`Load more`,
		`level-error`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("result_list missing %q", want)
		}
	}
}

func TestTailEventFragment_RendersOOBSwap(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	ev := tailEventFromIngest(ingest.Event{
		Timestamp: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
		Service:   "api",
		Level:     "warn",
		Message:   "slow query",
		Host:      "app-1",
		Source:    "dokku",
	}, "ev1.abc")
	body, err := tmpl.render("fragments/tail_event.html", ev)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	for _, want := range []string{
		`hx-swap-oob="afterbegin:#tail-rows"`,
		`class="result-row tail-row tail-row-new"`,
		`hx-get="/ui/event/ev1.abc"`,
		`level-warn`,
		`slow query`,
		`15:00:00.000`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("tail_event missing %q", want)
		}
	}
}

func TestCountIndicatorFragment_FormatsLowerBound(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.render("fragments/count_indicator.html", countView{Count: 10000, LowerBound: true, DurationMs: 95})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "10,000+") {
		t.Errorf("count_indicator did not format lower-bound; got %s", out)
	}
}

func TestSuggestionListFragment_RendersItems(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.render("fragments/suggestion_list.html", suggestionsView{Items: []suggestionView{
		{Text: "service", Kind: "core", Description: "Logical service name"},
		{Text: "level", Kind: "core", Description: "Log level"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	html := string(out)
	for _, want := range []string{`data-text="service"`, `data-text="level"`, `Logical service name`} {
		if !strings.Contains(html, want) {
			t.Errorf("suggestion_list missing %q", want)
		}
	}
}

// TestEventView_AttributeRowsFlattensNestedObjects covers how an expanded
// row lists attributes: nested objects become dotted keys matching the
// `@a.b` search path, arrays render as JSON, large integers stay exact,
// and rows are sorted.
func TestEventView_AttributeRowsFlattensNestedObjects(t *testing.T) {
	t.Parallel()
	v := toEventView(query.ResultEvent{
		Timestamp:  time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		Source:     "default",
		Attributes: `{"http":{"method":"GET","status_code":500},"dokku":{"app":"shop-web"},"tags":["a","b"],"id":9007199254740993,"ok":true,"none":null,"empty":{}}`,
	})
	got := v.AttributeRows()
	want := []attributeRow{
		{"dokku.app", "dokku.app", "shop-web"},
		{"empty", "empty", "{}"},
		{"http.method", "http.method", "GET"},
		{"http.status_code", "http.status_code", "500"},
		{"id", "id", "9007199254740993"},
		{"none", "none", "null"},
		{"ok", "ok", "true"},
		{"tags", "tags", `["a","b"]`},
	}
	if len(got) != len(want) {
		t.Fatalf("AttributeRows = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestResultRowFragment_RendersFlattenedAttributes makes sure the row
// detail never falls back to Go's map formatting for nested attributes.
func TestResultRowFragment_RendersFlattenedAttributes(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	v := toEventView(query.ResultEvent{
		Timestamp:  time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		Source:     "default",
		Attributes: `{"dokku":{"app":"shop-worker","process_type":"worker"}}`,
	})
	body, err := tmpl.render("fragments/result_row.html", v)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	for _, want := range []string{
		"<dt>dokku.app</dt><dd>shop-worker<",
		"<dt>dokku.process_type</dt><dd>worker<",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("result_row missing %q", want)
		}
	}
	if strings.Contains(html, "map[") {
		t.Errorf("result_row renders a Go map: %s", html)
	}
}

// TestFacetFragment_ClicksFilterOnQueryPath pins what a sidebar click
// hands to app.js: the search-syntax path (not the facet name, which is
// not part of the query language) and the value type that decides
// quoting. Values travel through data-* attributes so quotes in a value
// cannot break out of the x-on:change expression.
func TestFacetFragment_ClicksFilterOnQueryPath(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}

	views := toFacetViews([]facets.Definition{
		{Name: "level", Field: "level", DisplayLabel: "Level", ValueType: "string", Kind: facets.KindBuiltin},
		{Name: "endpoint", Field: "attributes.http.endpoint", DisplayLabel: "Endpoint", ValueType: "string", Kind: facets.KindCustom},
		{Name: "status_code", Field: "attributes.http.status_code", DisplayLabel: "Status code", ValueType: "number", Kind: facets.KindCustom},
	}, map[string]query.FacetResult{
		"level":       {Values: []query.FacetValue{{Value: "error", Count: 3}}},
		"endpoint":    {Values: []query.FacetValue{{Value: "/api/o'rders", Count: 2}}},
		"status_code": {Values: []query.FacetValue{{Value: "500", Count: 1}}},
	})
	if len(views) != 3 {
		t.Fatalf("got %d facet views, want 3", len(views))
	}

	cases := []struct {
		view  facetView
		wants []string
	}{
		{views[0], []string{`data-field="level"`, `data-value="error"`, `data-value-type="string"`}},
		{views[1], []string{`data-field="@http.endpoint"`, `data-value="/api/o&#39;rders"`, `data-value-type="string"`}},
		{views[2], []string{`data-field="@http.status_code"`, `data-value="500"`, `data-value-type="number"`}},
	}
	for _, tc := range cases {
		body, err := tmpl.render("fragments/facet.html", tc.view)
		if err != nil {
			t.Fatalf("render %s: %v", tc.view.Name, err)
		}
		html := string(body)
		for _, want := range tc.wants {
			if !strings.Contains(html, want) {
				t.Errorf("facet %s missing %q in:\n%s", tc.view.Name, want, html)
			}
		}
		// The click handler reads the data-* attributes; no facet name or
		// value may be inlined into the expression.
		if !strings.Contains(html, `field: $el.dataset.field`) {
			t.Errorf("facet %s: x-on:change does not read data-field", tc.view.Name)
		}
		if strings.Contains(html, "field: &#39;") || strings.Contains(html, "field: '") {
			t.Errorf("facet %s: x-on:change inlines the field", tc.view.Name)
		}
	}
}

func TestFacetQueryField(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		def  facets.Definition
		want string
	}{
		{facets.Definition{Name: "service", Field: "service"}, "service"},
		{facets.Definition{Name: "endpoint", Field: "attributes.http.endpoint"}, "@http.endpoint"},
		{facets.Definition{Name: "region", Field: "attributes.region"}, "@region"},
		{facets.Definition{Name: "noField"}, "noField"},
	} {
		if got := facetQueryField(tc.def); got != tc.want {
			t.Errorf("facetQueryField(%+v) = %q, want %q", tc.def, got, tc.want)
		}
	}
}

// TestSearchPage_NestedRequestsTargetThemselves guards against htmx
// attribute inheritance: the search form's hx-target="#results" applies
// to every element inside it, so a nested request without its own
// hx-target swaps its response over the results. The live count did
// exactly that, replacing the result list on every keystroke.
func TestSearchPage_NestedRequestsTargetThemselves(t *testing.T) {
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
	start := strings.Index(html, `<form class="search-form"`)
	end := strings.Index(html[start:], "</form>")
	if start < 0 || end < 0 {
		t.Fatal("search form not found")
	}
	form := html[start : start+end]
	tags := regexp.MustCompile(`<[a-z]+\b[^>]*\bhx-(?:get|post)="[^"]*"[^>]*>`).FindAllString(form, -1)
	if len(tags) < 3 {
		t.Fatalf("found %d htmx request elements in the search form, want at least 3", len(tags))
	}
	for _, tag := range tags {
		if strings.HasPrefix(tag, "<form") {
			continue
		}
		if !strings.Contains(tag, "hx-target=") {
			t.Errorf("request element inherits the form's hx-target: %s", tag)
		}
	}
}

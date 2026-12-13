package ui

import (
	"database/sql"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// Load more appends its rows to the first page's list and swaps its own
// control and the status line out of band, so no row lands outside
// #result-rows (#276).
func TestLoadMore_RowsJoinTheResultList(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	ev := toEventView(query.ResultEvent{
		Timestamp: time.Date(2026, 5, 12, 14, 55, 33, 0, time.UTC),
		Service:   sql.NullString{String: "api", Valid: true},
		Message:   sql.NullString{String: "second page row", Valid: true},
		Source:    "dokku",
	})
	render := func(name string, view resultsView) string {
		t.Helper()
		body, err := tmpl.render(name, view)
		if err != nil {
			t.Fatalf("render %s: %v", name, err)
		}
		return string(body)
	}
	button := `hx-target="#result-rows"`

	first := render("fragments/result_list.html", resultsView{Events: []eventView{ev}, NextCursor: "c1", RequestB64: "cmVx"})
	for _, want := range []string{`<ul class="result-rows" id="result-rows">`, `<div id="load-more" class="load-more-wrap">`, button, `hx-swap="beforeend"`, `data-load-more`} {
		if !strings.Contains(first, want) {
			t.Errorf("result_list missing %q", want)
		}
	}

	more := render("fragments/load_more.html", resultsView{Events: []eventView{ev, ev}, NextCursor: "c2", RequestB64: "cmVx"})
	rows := strings.Index(more, `<li class="result-row"`)
	oob := strings.Index(more, `<div id="load-more" class="load-more-wrap" hx-swap-oob="true">`)
	if rows < 0 || oob < 0 || rows > oob {
		t.Fatalf("load_more with a cursor: want rows then the out-of-band control, got:\n%s", more)
	}
	if !strings.Contains(more, button) || !strings.Contains(more, "cursor=c2") {
		t.Errorf("load_more's next button does not append to the list with the new cursor:\n%s", more)
	}
	if !strings.Contains(more, `<p id="results-status" hx-swap-oob="innerHTML">2 more events loaded.</p>`) {
		t.Errorf("load_more's status line:\n%s", more)
	}

	last := render("fragments/load_more.html", resultsView{Events: []eventView{ev}})
	for _, want := range []string{`<div id="load-more" hx-swap-oob="delete"></div>`, `>1 more event loaded. No more to load.</p>`} {
		if !strings.Contains(last, want) {
			t.Errorf("last page missing %q:\n%s", want, last)
		}
	}
	if strings.Contains(last, "Load more") {
		t.Errorf("last page still renders a Load more button:\n%s", last)
	}

	empty := render("fragments/load_more.html", resultsView{})
	if !strings.Contains(empty, `>No more events.</p>`) {
		t.Errorf("empty last page's status line:\n%s", empty)
	}
}

var loadMoreURL276 = regexp.MustCompile(`hx-get="(/ui/load-more\?[^"]+)"`)

// An error answer to Load more replaces the button rather than landing
// inside the list (HX-Retarget/HX-Reswap, which the page's script also
// reads to show a 4xx or 5xx answer); a page of rows carries neither.
func TestLoadMore_ErrorsReplaceTheButton(t *testing.T) {
	h := newContextServer(t, []ingest.Event{
		ctxEvent(time.Minute, "api", "h1", "older"),
		ctxEvent(2*time.Minute, "api", "h1", "newer"),
	})
	form := url.Values{
		"time_preset": {"custom"},
		"from":        {contextBase.Format(time.RFC3339)},
		"to":          {contextBase.Add(time.Hour).Format(time.RFC3339)},
		"limit":       {"1"},
	}
	req := httptest.NewRequest(http.MethodPost, "/ui/query", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	m := loadMoreURL276.FindStringSubmatch(rr.Body.String())
	if rr.Code != http.StatusOK || m == nil {
		t.Fatalf("first page: %d, no Load more URL:\n%s", rr.Code, rr.Body)
	}

	get := func(u string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, u, nil))
		return rr
	}
	page := get(html.UnescapeString(m[1]))
	if page.Code != http.StatusOK || !strings.Contains(page.Body.String(), "older") {
		t.Fatalf("second page: %d\n%s", page.Code, page.Body)
	}
	if page.Header().Get("HX-Retarget") != "" || page.Header().Get("HX-Reswap") != "" {
		t.Errorf("a page of rows must keep the button's target, got HX-Retarget %q HX-Reswap %q",
			page.Header().Get("HX-Retarget"), page.Header().Get("HX-Reswap"))
	}

	for name, u := range map[string]string{
		"missing cursor": "/ui/load-more?request=e30=",
		"corrupt token":  "/ui/load-more?cursor=x&request=bm90LWpzb24=",
		"bad cursor":     "/ui/load-more?cursor=bm9wZQ&" + strings.SplitN(html.UnescapeString(m[1]), "&", 2)[1],
	} {
		rr := get(u)
		if rr.Code < 400 {
			t.Errorf("%s: %d, want an error", name, rr.Code)
		}
		if rr.Header().Get("HX-Retarget") != "this" || rr.Header().Get("HX-Reswap") != "outerHTML" {
			t.Errorf("%s: HX-Retarget %q HX-Reswap %q, want this/outerHTML", name,
				rr.Header().Get("HX-Retarget"), rr.Header().Get("HX-Reswap"))
		}
		if !strings.Contains(rr.Body.String(), `class="inline-error"`) {
			t.Errorf("%s: body is not the search error display:\n%s", name, rr.Body)
		}
	}
}

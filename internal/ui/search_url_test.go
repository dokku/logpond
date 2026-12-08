package ui

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/query"
)

func TestParseSearchURLState(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		query string
		want  searchURLState
	}{
		{"empty", "", searchURLState{}},
		{"query only", "q=service%3Aapi", searchURLState{Q: "service:api", Active: true}},
		{"trims the query", "q=++level%3Aerror+", searchURLState{Q: "level:error", Active: true}},
		{"preset", "q=x&range=24h&sort=asc", searchURLState{Q: "x", Range: "24h", Sort: "asc", Active: true}},
		{"range alone runs the search", "range=15m", searchURLState{Range: "15m", Active: true}},
		{"unknown range and sort fall back", "q=x&range=3y&sort=sideways", searchURLState{Q: "x", Active: true}},
		{
			"custom range",
			"range=custom&from=2026-05-12T13:35&to=2026-05-12T14:35:10",
			searchURLState{Range: "custom", From: "2026-05-12T13:35", To: "2026-05-12T14:35:10", Active: true},
		},
		{
			"from and to imply custom, RFC 3339 becomes UTC wall clock",
			"from=2026-05-12T15:35:00%2B02:00&to=2026-05-12T14:35:00Z",
			searchURLState{Range: "custom", From: "2026-05-12T13:35", To: "2026-05-12T14:35", Active: true},
		},
		{"custom without to falls back", "q=x&range=custom&from=2026-05-12T13:35", searchURLState{Q: "x", Active: true}},
		{"custom with a bad time falls back", "range=custom&from=yesterday&to=2026-05-12T13:35", searchURLState{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v, err := url.ParseQuery(c.query)
			if err != nil {
				t.Fatal(err)
			}
			if got := parseSearchURLState(v); !reflect.DeepEqual(got, c.want) {
				t.Errorf("parseSearchURLState(%q) = %+v, want %+v", c.query, got, c.want)
			}
		})
	}
}

func TestSearchURLState_URL(t *testing.T) {
	t.Parallel()
	cases := []struct {
		st   searchURLState
		want string
	}{
		{searchURLState{}, "/?range=1h&sort=desc"},
		{searchURLState{Q: `service:api "connection refused"`, Range: "24h"}, "/?q=service%3Aapi+%22connection+refused%22&range=24h&sort=desc"},
		{searchURLState{Q: "a&b=c", Sort: "asc"}, "/?q=a%26b%3Dc&range=1h&sort=asc"},
		{
			searchURLState{Range: "custom", From: "2026-05-12T13:35", To: "2026-05-12T14:35"},
			"/?range=custom&from=2026-05-12T13%3A35&to=2026-05-12T14%3A35&sort=desc",
		},
	}
	for _, c := range cases {
		if got := c.st.URL(); got != c.want {
			t.Errorf("%+v.URL() = %q, want %q", c.st, got, c.want)
		}
		// Every URL reads back as the same search.
		u, _ := url.Parse(c.want)
		if back := parseSearchURLState(u.Query()); !back.sameSearch(c.st) {
			t.Errorf("%q reads back as %+v", c.want, back)
		}
	}
}

func TestSetSearchHistoryHeader(t *testing.T) {
	t.Parallel()
	in := queryFormInput{Q: "level:error", TimePreset: "24h", Sort: "desc"}
	cases := []struct {
		name, current, header string
	}{
		{"new search pushes", "http://logpond:8080/", "HX-Push-Url"},
		{"different search pushes", "http://logpond:8080/?q=level%3Awarn&range=24h", "HX-Push-Url"},
		{"same search replaces", "http://logpond:8080/?q=level%3Aerror&range=24h&sort=desc", "HX-Replace-Url"},
		{"same search in another spelling replaces", "http://logpond:8080/?sort=desc&range=24h&q=level:error", "HX-Replace-Url"},
		{"no current URL pushes", "", "HX-Push-Url"},
		{"another page pushes", "http://logpond:8080/tail?q=level%3Aerror&range=24h", "HX-Push-Url"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/ui/query", nil)
			if c.current != "" {
				r.Header.Set("HX-Current-URL", c.current)
			}
			w := httptest.NewRecorder()
			setSearchHistoryHeader(w, r, in)
			want := "/?q=level%3Aerror&range=24h&sort=desc"
			if got := w.Header().Get(c.header); got != want {
				t.Errorf("%s = %q, want %q (headers %v)", c.header, got, want, w.Header())
			}
			other := map[string]string{"HX-Push-Url": "HX-Replace-Url", "HX-Replace-Url": "HX-Push-Url"}[c.header]
			if got := w.Header().Get(other); got != "" {
				t.Errorf("unexpected %s %q", other, got)
			}
		})
	}
}

func TestSearchSortKeys(t *testing.T) {
	t.Parallel()
	if got := searchSortKeys("asc"); !reflect.DeepEqual(got, []query.SortKey{{Field: "timestamp", Order: "asc"}}) {
		t.Errorf("asc = %v", got)
	}
	for _, s := range []string{"", "desc", "bogus"} {
		if got := searchSortKeys(s); got != nil {
			t.Errorf("%q = %v, want the executor default", s, got)
		}
	}
	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	req, err := s.buildQueryRequest(queryFormInput{TimePreset: "1h", Sort: "asc"}, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(req.Sort) != 1 || req.Sort[0].Order != "asc" {
		t.Errorf("buildQueryRequest ignored sort=asc: %v", req.Sort)
	}
}

func getPage(t *testing.T, path string) string {
	t.Helper()
	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET %s: status %d", path, rr.Code)
	}
	return rr.Body.String()
}

func TestSearchPage_RestoresURLState(t *testing.T) {
	t.Parallel()
	html := getPage(t, "/?q=service%3Aapi+%22x%22&range=custom&from=2026-05-12T13:35&to=2026-05-12T14:35&sort=asc")
	for _, want := range []string{
		`name="q" value="service:api &#34;x&#34;"`,
		`<option value="custom" selected>Custom</option>`,
		`<option value="1h">Last 1 hour</option>`,
		`name="from" value="2026-05-12T13:35"`,
		`name="to" value="2026-05-12T14:35"`,
		`<input type="hidden" name="sort" value="asc">`,
		`class="share43-autorun" hx-post="/ui/query" hx-trigger="load"`,
		`hx-target="#results"`,
		`<meta name="htmx-config" content='{"historyCacheSize":0,"refreshOnHistoryMiss":true}'>`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("GET / missing %q", want)
		}
	}
}

func TestSearchPage_DefaultsWithoutURLState(t *testing.T) {
	t.Parallel()
	html := getPage(t, "/")
	for _, want := range []string{
		`<option value="1h" selected>Last 1 hour</option>`,
		`name="q" value=""`,
		`<input type="hidden" name="sort" value="desc">`,
		`aria-haspopup="menu"`,
		`Copy link to this search`,
		`Tail this query`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("GET / missing %q", want)
		}
	}
	if strings.Contains(html, "share43-autorun") {
		t.Error("GET / without state should not run a search on load")
	}
}

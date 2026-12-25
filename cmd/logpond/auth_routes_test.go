package main

import (
	"net/http"
	"testing"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/ui"
	"github.com/go-chi/chi/v5"
)

// auth157Routes is every route main serves, with the rule of the #157
// route table (plan section 7) it falls under; "+9a" marks a route that
// also needs a browser principal. A new route fails the test until it
// is added here, so its access level is a decision, not an accident.
var auth157Routes = map[string]string{
	"CONNECT /static/*":                              "3",
	"DELETE /api/account/tokens/{id}":                "8",
	"DELETE /api/admin/users/{id}":                   "5+9a",
	"DELETE /api/admin/users/{id}/tokens/{token_id}": "5",
	"DELETE /api/facet-sets/{id}":                    "8",
	"DELETE /api/facets/{name}":                      "6",
	"DELETE /api/rehydrated/{id}":                    "6",
	"DELETE /api/saved-queries/{id}":                 "8",
	"DELETE /api/saved-queries/{id}/alert":           "8",
	"DELETE /static/*":                               "3",
	"DELETE /ui/account/tokens/{id}":                 "8",
	"DELETE /ui/admin/facets/{name}":                 "5",
	"DELETE /ui/admin/rehydrated/{id}":               "5",
	"DELETE /ui/admin/users/{id}":                    "5+9a",
	"DELETE /ui/admin/users/{id}/tokens/{token_id}":  "5",
	"GET /":                               "10",
	"GET /account":                        "10",
	"GET /account/password":               "10",
	"GET /admin":                          "5",
	"GET /admin/alerts":                   "4a",
	"GET /admin/audit":                    "5",
	"GET /admin/facets":                   "5",
	"GET /admin/segments":                 "5",
	"GET /admin/users":                    "5",
	"GET /alerts":                         "10",
	"GET /api/account":                    "10",
	"GET /api/account/tokens":             "10",
	"GET /api/admin/archive/capabilities": "5",
	"GET /api/admin/audit":                "5",
	"GET /api/admin/audit/{id}":           "5",
	"GET /api/admin/audit/export":         "5",
	"GET /api/admin/config":               "5",
	// #154's promoted attributes: admin (rule 5), GETs read, the rest write.
	"GET /api/admin/promoted-attributes":              "5",
	"POST /api/admin/promoted-attributes":             "5",
	"GET /api/admin/promoted-attributes/suggest-type": "5",
	"PATCH /api/admin/promoted-attributes/{field}":    "5",
	"DELETE /api/admin/promoted-attributes/{field}":   "5",
	"GET /api/admin/users":                            "5",
	"GET /api/admin/users/{id}":                       "5",
	"GET /api/admin/users/{id}/tokens":                "5",
	"GET /api/alerts":                                 "10",
	"GET /api/events/{id}":                            "10",
	"GET /api/facet-sets":                             "10",
	"GET /api/facets":                                 "10",
	"GET /api/jobs/{id}":                              "6",
	"GET /api/query/export":                           "10",
	"GET /api/query/stream":                           "10",
	"GET /api/saved-queries":                          "10",
	"GET /api/saved-queries/{id}/alert":               "10",
	"GET /api/segments":                               "6",
	"GET /healthz":                                    "1",
	"GET /login":                                      "3",
	"GET /metrics":                                    "4",
	"GET /static/*":                                   "3",
	"GET /tail":                                       "10",
	"GET /ui/account/tokens":                          "10",
	"GET /ui/admin/audit":                             "5",
	"GET /ui/admin/audit/{id}":                        "5",
	"GET /ui/admin/facets":                            "5",
	"GET /ui/admin/jobs/{id}":                         "5",
	"GET /ui/admin/segments":                          "5",
	"GET /ui/admin/storage":                           "5",
	"GET /ui/admin/users":                             "5",
	"GET /ui/admin/users/{id}":                        "5",
	"GET /ui/context":                                 "10",
	"GET /ui/event/{id}":                              "10",
	"GET /ui/load-more":                               "10",
	"GET /ui/query/stream":                            "10",
	"HEAD /static/*":                                  "3",
	"OPTIONS /static/*":                               "3",
	"PATCH /api/admin/users/{id}":                     "5+9a",
	"PATCH /api/facet-sets/{id}":                      "8",
	"PATCH /api/facets/{name}":                        "6",
	"PATCH /api/rehydrated/{id}":                      "6",
	"PATCH /static/*":                                 "3",
	"PATCH /ui/admin/facets/{name}":                   "5",
	"PATCH /ui/admin/rehydrated/{id}":                 "5",
	"PATCH /ui/admin/users/{id}":                      "5+9a",
	"POST /account/password":                          "8",
	"POST /api/account/password":                      "8",
	"POST /api/account/tokens":                        "8+9a",
	"POST /api/admin/archive/verify":                  "5",
	"POST /api/admin/reload":                          "5",
	"POST /api/admin/retention/run":                   "5",
	"POST /api/admin/segments/seal":                   "5",
	"POST /api/admin/users":                           "5+9a",
	"POST /api/admin/users/{id}/password":             "5+9a",
	"POST /api/admin/users/{id}/tokens":               "5+9a",
	"POST /api/alerts/test":                           "8",
	"POST /api/archive":                               "6",
	"POST /api/facet-sets":                            "8",
	"POST /api/facets":                                "6",
	"POST /api/import":                                "6",
	"POST /api/parse-query":                           "7",
	"POST /api/query":                                 "7",
	"POST /api/query/count":                           "7",
	"POST /api/query/histogram":                       "7",
	"POST /api/rehydrate":                             "6",
	"POST /api/saved-queries":                         "8",
	"POST /api/search-suggest":                        "7",
	"POST /ingest/{source_name}":                      "2",
	"POST /login":                                     "3",
	"POST /logout":                                    "3",
	"POST /static/*":                                  "3",
	"POST /ui/account/tokens":                         "8+9a",
	"POST /ui/admin/archive/test":                     "5",
	"POST /ui/admin/archive/verify":                   "5",
	"POST /ui/admin/facets":                           "5",
	"POST /ui/admin/import":                           "5",
	"GET /ui/admin/import/check":                      "5",
	"POST /ui/admin/retention/run":                    "5",
	"POST /ui/admin/segments/{id}/archive":            "5",
	"POST /ui/admin/segments/{id}/rehydrate":          "5",
	"POST /ui/admin/users":                            "5+9a",
	"POST /ui/admin/users/{id}/password":              "5+9a",
	"POST /ui/admin/users/{id}/tokens":                "5+9a",
	"POST /ui/query":                                  "7",
	"POST /ui/query/count":                            "7",
	"POST /ui/query/histogram":                        "7",
	"POST /ui/search-suggest":                         "7",
	"PUT /api/saved-queries/{id}/alert":               "8",
	"PUT /static/*":                                   "3",
	"QUERY /static/*":                                 "3",
	"TRACE /static/*":                                 "3",
	// #160: sources and ingest tokens.
	"GET /admin/sources":                                          "5",
	"GET /ui/admin/sources/{source}":                              "5",
	"GET /api/admin/sources":                                      "5",
	"GET /api/admin/sources/{source}":                             "5",
	"PATCH /api/admin/sources/{source}":                           "5+9a",
	"POST /api/admin/sources/{source}/ingest-tokens":              "5+9a",
	"PATCH /api/admin/sources/{source}/ingest-tokens/{id}":        "5+9a",
	"POST /api/admin/sources/{source}/ingest-tokens/{id}/revoke":  "5+9a",
	"POST /api/admin/sources/{source}/ingest-tokens/{id}/restore": "5+9a",
	"DELETE /api/admin/sources/{source}/ingest-tokens/{id}":       "5+9a",
	"PATCH /ui/admin/sources/{source}":                            "5+9a",
	"POST /ui/admin/sources/{source}/tokens":                      "5+9a",
	"PATCH /ui/admin/sources/{source}/tokens/{id}":                "5+9a",
	"POST /ui/admin/sources/{source}/tokens/{id}/revoke":          "5+9a",
	"POST /ui/admin/sources/{source}/tokens/{id}/restore":         "5+9a",
	"DELETE /ui/admin/sources/{source}/tokens/{id}":               "5+9a",
	// #158: the retention policy.
	"GET /api/admin/retention/policy":           "5",
	"GET /api/admin/retention/policy/preview":   "5",
	"PUT /api/admin/retention/policy":           "5+9a",
	"DELETE /api/admin/retention/policy":        "5+9a",
	"GET /ui/admin/retention/policy":            "5",
	"GET /ui/admin/retention/policy/preview":    "5",
	"PUT /ui/admin/retention/policy/{field}":    "5+9a",
	"DELETE /ui/admin/retention/policy/{field}": "5+9a",
	"DELETE /ui/admin/retention/policy":         "5+9a",
	// #159: extraction rules. The previews are POSTs that only read
	// (auth's adminReadPosts); TestAuth159_PreviewsAreAdminReads pins
	// their access.
	"PUT /api/admin/sources/{source}/extract":                              "5+9a",
	"DELETE /api/admin/sources/{source}/extract/{field}":                   "5+9a",
	"DELETE /api/admin/sources/{source}/extract":                           "5+9a",
	"GET /api/admin/sources/{source}/extract/versions":                     "5",
	"POST /api/admin/sources/{source}/extract/versions/{revision}/restore": "5+9a",
	"POST /api/admin/sources/{source}/extract/preview":                     "5",
	"GET /ui/admin/sources/{source}/extract/hits":                          "5",
	"GET /ui/admin/sources/{source}/extract/edit":                          "5",
	"POST /ui/admin/sources/{source}/extract/preview":                      "5",
	"PUT /ui/admin/sources/{source}/extract":                               "5+9a",
	"DELETE /ui/admin/sources/{source}/extract/{field}":                    "5+9a",
	"DELETE /ui/admin/sources/{source}/extract":                            "5+9a",
	"POST /ui/admin/sources/{source}/extract/versions/{revision}/restore":  "5+9a",
}

// The only admin routes that take a non-GET method and still count as
// reads are the two rules previews (#159): they are served, need admin
// and are not browser-only, so an admin API token, read-only included,
// can run them, and they are not audited as writes.
func TestAuth159_PreviewsAreAdminReads(t *testing.T) {
	want := map[string]bool{
		"POST /api/admin/sources/{source}/extract/preview": true,
		"POST /ui/admin/sources/{source}/extract/preview":  true,
	}
	got := map[string]bool{}
	err := chi.Walk(auth157Router(t), func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		rule := auth.Classify(method, pattern)
		if rule.Num != "5" || rule.Access != auth.AccessRead {
			return nil
		}
		switch method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			return nil
		}
		got[method+" "+pattern] = true
		if rule.Level != auth.LevelAdmin || rule.BrowserOnly {
			t.Errorf("%s %s = %+v, want an admin read that an API token can run", method, pattern, rule)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for k := range want {
		if !got[k] {
			t.Errorf("%s is not served as an admin read", k)
		}
	}
	for k := range got {
		if !want[k] {
			t.Errorf("%s is an admin route that writes with read access", k)
		}
	}
}

func auth157Router(t *testing.T) chi.Router {
	t.Helper()
	buf := ingest.NewBuffer(1 << 10)
	m := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	srv, _, err := newRouter(routerDeps{
		API: api.Options{Buffer: buf, Metrics: m, Extractors: map[string]*ingest.Extractor{},
			LiveTail: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})},
		UI: ui.Options{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv.Router()
}

func TestAuth157_EveryRouteHasARule(t *testing.T) {
	r := auth157Router(t)
	seen := map[string]bool{}
	err := chi.Walk(r, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		key := method + " " + pattern
		seen[key] = true
		rule := auth.Classify(method, pattern)
		got := rule.Num
		if rule.BrowserOnly {
			got += "+9a"
		}
		want, ok := auth157Routes[key]
		if !ok {
			t.Errorf("route %s is not in the route table (classified as rule %s)", key, got)
			return nil
		}
		if got != want {
			t.Errorf("route %s: rule %s, want %s", key, got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for key := range auth157Routes {
		if !seen[key] {
			t.Errorf("route table lists %s, which main doesn't serve", key)
		}
	}
}

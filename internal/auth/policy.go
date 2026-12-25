package auth

import (
	"net/http"
	"strings"
)

// Levels a route can require.
const (
	LevelOpen    = "open"
	LevelMetrics = "metrics"
	LevelViewer  = "viewer"
	LevelAdmin   = "admin"
)

// Access kinds; read-only tokens may use only read routes.
const (
	AccessRead  = "read"
	AccessWrite = "write"
)

// Rule is the policy for one route.
type Rule struct {
	// Num is the matching row of the route table ("1".."11"), for tests
	// and docs.
	Num    string
	Level  string
	Access string
	// BrowserOnly is rule 9a: the route also needs a browser principal
	// (session or proxy header); a bearer token gets 403
	// session_required. It is checked after the first matching rule,
	// not as a rule of its own.
	BrowserOnly bool
	// CheckOrigin refuses a cross-origin browser request with sign-in off
	// too. With sign-in on, every write is checked whatever this says.
	CheckOrigin bool
}

func safeMethod(m string) bool {
	return m == http.MethodGet || m == http.MethodHead || m == http.MethodOptions
}

func accessFor(method string) string {
	if safeMethod(method) {
		return AccessRead
	}
	return AccessWrite
}

// rule 6: admin-only routes outside /api/admin.
var adminRoutes = map[string]bool{
	"POST /api/archive":           true,
	"POST /api/rehydrate":         true,
	"DELETE /api/rehydrated/{id}": true,
	"PATCH /api/rehydrated/{id}":  true,
	"POST /api/import":            true,
	"GET /api/jobs/{id}":          true,
	"GET /api/segments":           true,
	"POST /api/facets":            true,
	"PATCH /api/facets/{name}":    true,
	"DELETE /api/facets/{name}":   true,
}

// rule 7: POST routes that only read.
var readPosts = map[string]bool{
	"/api/query": true, "/api/query/count": true, "/api/query/histogram": true, "/api/parse-query": true,
	"/api/search-suggest": true, "/ui/query": true, "/ui/query/count": true, "/ui/query/histogram": true,
	"/ui/search-suggest": true,
}

// rule 8: viewer-level writes.
var viewerWrites = map[string]bool{
	"POST /api/saved-queries":              true,
	"DELETE /api/saved-queries/{id}":       true,
	"PUT /api/saved-queries/{id}/alert":    true,
	"DELETE /api/saved-queries/{id}/alert": true,
	"POST /api/alerts/test":                true,
	"POST /api/facet-sets":                 true,
	"PATCH /api/facet-sets/{id}":           true,
	"DELETE /api/facet-sets/{id}":          true,
	"POST /account/password":               true,
}

// rule 9a: token creation and user management writes.
var browserOnly = map[string]bool{
	"POST /api/account/tokens":            true,
	"POST /api/admin/users/{id}/tokens":   true,
	"POST /ui/account/tokens":             true,
	"POST /ui/admin/users/{id}/tokens":    true,
	"POST /api/admin/users":               true,
	"PATCH /api/admin/users/{id}":         true,
	"POST /api/admin/users/{id}/password": true,
	"DELETE /api/admin/users/{id}":        true,
	"POST /ui/admin/users":                true,
	"PATCH /ui/admin/users/{id}":          true,
	"POST /ui/admin/users/{id}/password":  true,
	"DELETE /ui/admin/users/{id}":         true,
	// #160: ingest token and Require a token writes.
	"PATCH /api/admin/sources/{source}":                           true,
	"POST /api/admin/sources/{source}/ingest-tokens":              true,
	"PATCH /api/admin/sources/{source}/ingest-tokens/{id}":        true,
	"POST /api/admin/sources/{source}/ingest-tokens/{id}/revoke":  true,
	"POST /api/admin/sources/{source}/ingest-tokens/{id}/restore": true,
	"DELETE /api/admin/sources/{source}/ingest-tokens/{id}":       true,
	"PATCH /ui/admin/sources/{source}":                            true,
	"POST /ui/admin/sources/{source}/tokens":                      true,
	"PATCH /ui/admin/sources/{source}/tokens/{id}":                true,
	"POST /ui/admin/sources/{source}/tokens/{id}/revoke":          true,
	"POST /ui/admin/sources/{source}/tokens/{id}/restore":         true,
	"DELETE /ui/admin/sources/{source}/tokens/{id}":               true,
	// #158: retention policy writes.
	"PUT /api/admin/retention/policy":           true,
	"DELETE /api/admin/retention/policy":        true,
	"PUT /ui/admin/retention/policy/{field}":    true,
	"DELETE /ui/admin/retention/policy/{field}": true,
	"DELETE /ui/admin/retention/policy":         true,
	// #159: extraction rule writes.
	"PUT /api/admin/sources/{source}/extract":                              true,
	"DELETE /api/admin/sources/{source}/extract/{field}":                   true,
	"DELETE /api/admin/sources/{source}/extract":                           true,
	"POST /api/admin/sources/{source}/extract/versions/{revision}/restore": true,
	"PUT /ui/admin/sources/{source}/extract":                               true,
	"DELETE /ui/admin/sources/{source}/extract/{field}":                    true,
	"DELETE /ui/admin/sources/{source}/extract":                            true,
	"POST /ui/admin/sources/{source}/extract/versions/{revision}/restore":  true,
}

// rule 5, read access: admin POST routes that only read (#159). A rules
// preview sends its proposed rules and pasted lines in a body and
// changes nothing, so a read-only admin token can run it and it is not
// audited as a write. The cross-origin check goes by the method, so a
// preview from a browser is still checked.
var adminReadPosts = map[string]bool{
	"POST /api/admin/sources/{source}/extract/preview": true,
	"POST /ui/admin/sources/{source}/extract/preview":  true,
}

// originChecked are the writes checked for cross-origin with sign-in off
// as well (#392). To cover every write, set CheckOrigin in Classify for
// Access == AccessWrite instead.
var originChecked = map[string]bool{
	"POST /api/admin/segments/seal": true,
}

// Classify returns the policy for a method and chi route pattern. It is
// a pure function over the route table in section 7 of the #157 plan;
// first match wins, and rule 9a is applied on top.
func Classify(method, pattern string) Rule {
	r := classify(method, pattern)
	if browserOnly[method+" "+pattern] {
		r.BrowserOnly = true
	}
	r.CheckOrigin = originChecked[method+" "+pattern]
	return r
}

func classify(method, pattern string) Rule {
	key := method + " " + pattern
	switch {
	case pattern == "/healthz" && method == http.MethodGet:
		return Rule{Num: "1", Level: LevelOpen}
	case pattern == "/ingest/{source_name}" && method == http.MethodPost:
		return Rule{Num: "2", Level: LevelOpen}
	case pattern == "/static/*", pattern == "/login" && (method == http.MethodGet || method == http.MethodPost),
		pattern == "/logout" && method == http.MethodPost:
		return Rule{Num: "3", Level: LevelOpen}
	case pattern == "/metrics" && method == http.MethodGet:
		return Rule{Num: "4", Level: LevelMetrics, Access: AccessRead}
	case pattern == "/admin/alerts" && method == http.MethodGet:
		return Rule{Num: "4a", Level: LevelViewer, Access: AccessRead}
	case pattern == "/admin" || strings.HasPrefix(pattern, "/admin/") ||
		strings.HasPrefix(pattern, "/ui/admin/") || strings.HasPrefix(pattern, "/api/admin/"):
		if adminReadPosts[key] {
			return Rule{Num: "5", Level: LevelAdmin, Access: AccessRead}
		}
		return Rule{Num: "5", Level: LevelAdmin, Access: accessFor(method)}
	case adminRoutes[key]:
		return Rule{Num: "6", Level: LevelAdmin, Access: accessFor(method)}
	case method == http.MethodPost && readPosts[pattern]:
		return Rule{Num: "7", Level: LevelViewer, Access: AccessRead}
	case viewerWrites[key],
		(method == http.MethodPost || method == http.MethodDelete) &&
			(strings.HasPrefix(pattern, "/api/account/") || strings.HasPrefix(pattern, "/ui/account/")):
		return Rule{Num: "8", Level: LevelViewer, Access: AccessWrite}
	case safeMethod(method):
		return Rule{Num: "10", Level: LevelViewer, Access: AccessRead}
	}
	return Rule{Num: "11", Level: LevelAdmin, Access: AccessWrite}
}

// Open reports whether the rule needs no principal.
func (r Rule) Open() bool { return r.Level == LevelOpen }

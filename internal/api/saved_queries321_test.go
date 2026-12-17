package api

import (
	"net/http"
	"strings"
	"testing"
)

// A new saved query with a wildcard word over the limits in its raw
// search or a search leaf is refused, as POST /api/query refuses it
// (#321). A stored one still runs (the executor and alerts tests).
func TestSavedQueryAPI_RefusesOverLimitWildcard(t *testing.T) {
	srv := newSavedQueryServer(t)
	word := strings.Repeat("?", 400)
	tr := `"time_range":{"from":"now-1h","to":"now"}`
	for _, q := range []string{
		`{` + tr + `,"search":"` + word + `"}`,
		`{` + tr + `,"filter":{"op":"or","children":[{"op":"search","value":"` + word + `"}]}}`,
		`{` + tr + `,"filters":[{"op":"search","value":"` + word + `"}]}`,
		`{` + tr + `,"q":"service:api ` + word + `"}`,
		`{` + tr + `,"q":"level:error OR ` + word + `"}`,
	} {
		rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", `{"name":"x","query":`+q+`}`)
		if rr.Code != http.StatusBadRequest || errorCode(t, rr) != "invalid_query_syntax" {
			t.Errorf("%.80s: %d %s", q, rr.Code, rr.Body)
		}
	}
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", `{"name":"ok","query":{`+tr+`,"search":"conn*ion"}}`)
	if rr.Code != http.StatusCreated {
		t.Errorf("a wildcard within the limits: %d %s", rr.Code, rr.Body)
	}
	// q isn't parsed on save, so other syntax errors still save.
	rr = doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", `{"name":"syntax","query":{`+tr+`,"q":"service:"}}`)
	if rr.Code != http.StatusCreated {
		t.Errorf("a q with another syntax error: %d %s", rr.Code, rr.Body)
	}
}

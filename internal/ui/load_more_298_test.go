package ui

import (
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// Load more pages through the search on screen: a query with a
// free-text term rebuilds the same term, not the term twice (#298).
func TestLoadMore_KeepsTheSearchTerm(t *testing.T) {
	h := newContextServer(t, []ingest.Event{
		ctxEvent(time.Minute, "api", "h1", "boom first"),
		ctxEvent(2*time.Minute, "api", "h1", "unrelated"),
		ctxEvent(3*time.Minute, "api", "h1", "boom second"),
	})
	form := url.Values{
		"q":           {"service:api boom"},
		"time_preset": {"custom"},
		"from":        {contextBase.Format(time.RFC3339)},
		"to":          {contextBase.Add(time.Hour).Format(time.RFC3339)},
		"limit":       {"1"},
	}
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ui/query", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("search: %d %s", rr.Code, rr.Body)
	}
	if !strings.Contains(rr.Body.String(), "boom second") {
		t.Fatalf("first page lacks the newest match:\n%s", rr.Body)
	}
	m := regexp.MustCompile(`hx-get="(/ui/load-more\?[^"]+)"`).FindStringSubmatch(rr.Body.String())
	if m == nil {
		t.Fatalf("no Load more link:\n%s", rr.Body)
	}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, html.UnescapeString(m[1]), nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("load more: %d %s", rr.Code, rr.Body)
	}
	body := rr.Body.String()
	if !strings.Contains(body, "boom first") {
		t.Fatalf("the second page lacks the older match (term doubled?):\n%s", body)
	}
	if strings.Contains(body, "unrelated") {
		t.Fatalf("the second page holds a row without the term:\n%s", body)
	}
}

// The saved request rebuilds the parsed query's term once.
func TestSavedRequest_TermOnce(t *testing.T) {
	sr := savedRequest{From: contextBase, To: contextBase.Add(time.Hour), Q: "service:api boom", Search: "boom", Limit: 50}
	if got := sr.toRequest().Search; got != "boom" {
		t.Fatalf("Search = %q, want %q", got, "boom")
	}
	// A token without a query keeps its saved term.
	sr = savedRequest{From: contextBase, To: contextBase.Add(time.Hour), Search: "boom", Limit: 50}
	if got := sr.toRequest().Search; got != "boom" {
		t.Fatalf("Search without q = %q, want %q", got, "boom")
	}
}

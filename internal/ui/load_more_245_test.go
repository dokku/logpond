package ui

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// Load more rebuilds its search from a token the client sends: a forged
// one keeps to what the Search view sends, a sort on timestamp within
// query.max_time_range (#245 review).
func TestLoadMore_ForgedTokenKeepsTheSearchViewRules(t *testing.T) {
	h := newContextServer(t, []ingest.Event{ctxEvent(time.Minute, "api", "h1", "boom")})
	loadMore := func(saved savedRequest, cursor string) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(saved)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/ui/load-more?"+url.Values{
			"cursor": {cursor}, "request": {base64.URLEncoding.EncodeToString(raw)},
		}.Encode(), nil))
		return rr
	}
	// A cursor of a service sort, as a forged token would pair with it.
	svcCursor := base64.RawURLEncoding.EncodeToString([]byte(
		`{"v":3,"s":["service:a"],"x":["api"],"seg":"202605120000","k":"a","f":0,"r":1}`))
	svc := []query.SortKey{{Field: "service", Order: "asc"}}

	rr := loadMore(savedRequest{From: contextBase, To: contextBase.Add(time.Hour), Search: "boom", Sort: svc, Limit: 10}, svcCursor)
	if rr.Code != http.StatusGone {
		t.Fatalf("service sort: %d %s, want the sort dropped and the cursor invalidated", rr.Code, rr.Body)
	}
	rr = loadMore(savedRequest{From: contextBase.Add(-72 * time.Hour), To: contextBase.Add(time.Hour), Search: "boom", Limit: 10}, svcCursor)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("range over max_time_range: %d %s", rr.Code, rr.Body)
	}
}

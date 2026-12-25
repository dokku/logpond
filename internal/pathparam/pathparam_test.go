package pathparam

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/go-chi/chi/v5"
)

func TestGet(t *testing.T) {
	for _, id := range []string{"202604120100", "x/../../outside", "..", "50%", "a%2Fb", "a b", "a?b#c", "é", "a+b", `a\b`, "a\x1bb"} {
		var got string
		r := chi.NewRouter()
		r.Get("/segments/{id}/archive", func(_ http.ResponseWriter, req *http.Request) { got = Get(req, "id") })
		req := httptest.NewRequest(http.MethodGet, "/segments/"+url.PathEscape(id)+"/archive", nil)
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK || got != id {
			t.Errorf("%q: %d, got %q", id, rr.Code, got)
		}
	}
}

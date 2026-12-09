package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
)

// TestFeatureRoutes_Registered checks a route added with registerRoutes
// is served next to the core routes, behind the same middleware
// (Recoverer turns a panic into a 500).
func TestFeatureRoutes_Registered(t *testing.T) {
	saved := featureRoutes
	t.Cleanup(func() { featureRoutes = saved })
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/test-feature", func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, map[string]string{"ok": "yes"})
		})
		r.Get("/api/test-feature/panic", func(http.ResponseWriter, *http.Request) {
			panic("boom")
		})
	})

	srv, _ := newTestServer(t, 1<<20)
	for path, want := range map[string]int{
		"/api/test-feature":       http.StatusOK,
		"/api/test-feature/panic": http.StatusInternalServerError,
		"/healthz":                http.StatusOK,
	} {
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		if rr.Code != want {
			t.Errorf("%s: status %d, want %d", path, rr.Code, want)
		}
	}
}

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/ingest"
)

// #202: GET /api/admin/config shows the config of the last reload that
// applied; a dry run, a refused reload and a failed one change nothing.
func TestReload_AdminConfigFollowsReload(t *testing.T) {
	h := setup207(t, "retention:\n  max_age: 7d\n")
	srv := api.New(api.Options{Buffer: ingest.NewBuffer(1 << 20), Extractors: map[string]*ingest.Extractor{}, Config: h.r.current})
	wireConfig(h.r, srv)
	get := func() string {
		t.Helper()
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/admin/config", nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("GET /api/admin/config = %d %s", rr.Code, rr.Body)
		}
		return rr.Body.String()
	}
	if !strings.Contains(get(), `"max_age":"7d"`) {
		t.Fatalf("startup config: %s", get())
	}

	h.write(t, "retention:\n  max_age: 30d\n")
	if _, _, err := h.r.Reload(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(get(), `"max_age":"7d"`) {
		t.Fatalf("a dry run changed the config shown: %s", get())
	}

	h.write(t, "port: 9999\nretention:\n  max_age: 30d\n")
	if _, _, err := h.r.Reload(context.Background(), false); err == nil {
		t.Fatal("a port change reloaded")
	}
	h.write(t, "retention:\n  max_age: lots\n")
	if _, _, err := h.r.Reload(context.Background(), false); err == nil {
		t.Fatal("an invalid max_age reloaded")
	}
	if body := get(); !strings.Contains(body, `"max_age":"7d"`) {
		t.Fatalf("a refused or failed reload changed the config shown: %s", body)
	}

	h.write(t, "retention:\n  max_age: 30d\n")
	h.reload(t)
	if body := get(); !strings.Contains(body, `"max_age":"30d"`) {
		t.Fatalf("after reload: %s", body)
	}
}

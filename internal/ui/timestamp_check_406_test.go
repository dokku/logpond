package ui

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The Search view's results, count and histogram show a retry message
// when the filter's timestamp value could not be checked (#406).
func TestUI_TimestampCheckBusyShowsRetryMessage(t *testing.T) {
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	defer query.SetLevelEvalOpenForTest(func(context.Context) (*duckdb.Connection, error) { return nil, errors.New("SELECT boom") })()
	s, err := New(Options{Executor: query.NewExecutor(cat, nil, nil), MaxTimeRange: 86400})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	for _, path := range []string{"/ui/query", "/ui/query/count", "/ui/query/histogram"} {
		form := url.Values{"time_preset": {"1h"}, "q": {"timestamp:>2026-05-12"}}
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK || rr.Header().Get("Retry-After") != "1" {
			t.Errorf("%s: status %d, Retry-After %q", path, rr.Code, rr.Header().Get("Retry-After"))
		}
		if body := rr.Body.String(); !strings.Contains(body, timestampCheckBusyMessage) || strings.Contains(body, "SELECT") {
			t.Errorf("%s: no retry message:\n%s", path, body)
		}
	}
}

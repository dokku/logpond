package ui

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// reopeningSource answers every open segment as still being reopened
// after the read's wait.
type reopeningSource struct{}

func (reopeningSource) QueryActive(_ context.Context, id, _ string, _ ...any) (*sql.Rows, bool, error) {
	return nil, true, fmt.Errorf("querying active segment %s: %w", id, segments.ErrSegmentReopening)
}

// #233: the Search view's results, count and histogram show a retry
// message when a read waited its limit for the open hour's reopen,
// rather than a 500 that htmx does not swap in or an empty slot.
func TestUI_SegmentReopeningShowsRetryMessage(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Now().UTC()
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: now.Add(-time.Minute), Message: "m", Source: "default", Attributes: map[string]any{}, Rest: "{}"}}); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Executor: query.NewExecutor(cat, reopeningSource{}, nil), MaxTimeRange: 86400})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	for _, path := range []string{"/ui/query", "/ui/query/count", "/ui/query/histogram"} {
		form := url.Values{"time_preset": {"1h"}}
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK || rr.Header().Get("Retry-After") == "" {
			t.Errorf("%s: status %d, Retry-After %q", path, rr.Code, rr.Header().Get("Retry-After"))
		}
		if body := rr.Body.String(); !strings.Contains(body, "segment_reopening") || !strings.Contains(body, "search again in a few seconds") {
			t.Errorf("%s: no retry message:\n%s", path, body)
		}
	}
}

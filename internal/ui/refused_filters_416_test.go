package ui

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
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
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

const secret416 = "Binder Error: SELECT boom FROM read_parquet('/data/segments/202605121400.parquet')"

// failingSource fails each read as DuckDB does, with SQL and a path.
type failingSource struct{}

func (failingSource) QueryActive(context.Context, string, string, ...any) (*sql.Rows, bool, error) {
	return nil, true, errors.New(secret416)
}

// server416 is a UI over one open segment that src reads, or the segment
// manager when src is nil, with its log.
func server416(t *testing.T, src query.ActiveSegmentSource) (http.Handler, *catalog.Catalog, *bytes.Buffer) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Now().UTC()
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: now.Add(-time.Minute), Message: "m", Source: "default", Attributes: map[string]any{}, Rest: "{}"}}); err != nil {
		t.Fatal(err)
	}
	if src == nil {
		src = mgr
	}
	jm, err := jobs.New(jobs.Options{Catalog: cat})
	if err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	s, err := New(Options{Executor: query.NewExecutor(cat, src, nil), Catalog: cat, Jobs: jm, MaxTimeRange: 86400,
		Logger: slog.New(slog.NewTextHandler(&log, nil))})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	return r, cat, &log
}

func post416(h http.Handler, path string, form url.Values) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

// A search with a wrong type, over a limit or with too large a form is
// refused with a message that says why.
func TestUI_RefusedFilters416(t *testing.T) {
	h, _, _ := server416(t, nil)
	for _, c := range []struct {
		q      string
		status int
		text   string
	}{
		{"service:>5", 400, "takes a quoted value such as"},
		{strings.Repeat("a ", query.MaxConditions), 200, ""},
		{strings.Repeat("a ", query.MaxConditions+1), 400, "at most 1000 are allowed"},
		{strings.Repeat("a", query.MaxBody), 413, "at most 1048576 are allowed"},
	} {
		rr := post416(h, "/ui/query", url.Values{"time_preset": {"1h"}, "q": {c.q}})
		if rr.Code != c.status || !strings.Contains(rr.Body.String(), c.text) {
			t.Errorf("%.20q: %d %.300s, want %d %q", c.q, rr.Code, rr.Body, c.status, c.text)
		}
		if c.status != 200 && !strings.HasPrefix(rr.Body.String(), `<div class="inline-error"`) {
			t.Errorf("%.20q: static/js/416-search-errors.js won't show %.100q", c.q, rr.Body)
		}
	}
	for _, p := range []string{"/ui/query/count", "/ui/query/histogram", "/ui/search-suggest"} {
		if rr := post416(h, p, url.Values{"time_preset": {"1h"}, "q": {strings.Repeat("a", query.MaxBody)}}); rr.Code != 413 {
			t.Errorf("%s: %d, want 413", p, rr.Code)
		}
	}
}

// An unexpected database error is logged and not shown.
func TestUI_InternalError416(t *testing.T) {
	h, cat, log := server416(t, failingSource{})
	for _, p := range []string{"/ui/query", "/ui/query/count", "/ui/query/histogram"} {
		log.Reset()
		rr := post416(h, p, url.Values{"time_preset": {"1h"}})
		if strings.Contains(rr.Body.String(), "boom") || strings.Contains(rr.Body.String(), "/data") {
			t.Errorf("%s: raw error %s", p, rr.Body)
		}
		if !strings.Contains(log.String(), "SELECT boom") {
			t.Errorf("%s: not logged: %s", p, log)
		}
		if p == "/ui/query" && (rr.Code != 500 || !strings.Contains(rr.Body.String(), "the server log has the details")) {
			t.Errorf("%s: %d %s", p, rr.Code, rr.Body)
		}
	}
	get := func(path string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		return rr
	}
	if rr := get("/ui/admin/jobs/none"); rr.Code != 404 || !strings.Contains(rr.Body.String(), "job not found") {
		t.Errorf("unknown job: %d %s", rr.Code, rr.Body)
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	log.Reset()
	rr := get("/ui/admin/jobs/none")
	if rr.Code != 500 || strings.TrimSpace(rr.Body.String()) != internalErrorMessage || !strings.Contains(log.String(), "database is closed") {
		t.Errorf("closed catalog: %d %s, log %s", rr.Code, rr.Body, log)
	}
}

// A custom range past the years JSON times can hold still searches.
func TestUI_FarYears416(t *testing.T) {
	h, _, _ := server416(t, nil)
	for _, c := range [][2]string{{"9999-12-31T22:00:00Z", "9999-12-31T23:59:00-02:00"}, {"0000-01-01T00:00:00+02:00", "0000-01-01T01:00:00Z"}} {
		form := url.Values{"time_preset": {"custom"}, "from": {c[0]}, "to": {c[1]}}
		for _, p := range []string{"/ui/query", "/ui/query/count", "/ui/query/histogram"} {
			if rr := post416(h, p, form); rr.Code != 200 || strings.Contains(rr.Body.String(), "inline-error") || strings.Contains(rr.Body.String(), "10000-") {
				t.Errorf("%s %v: %d %.400s", p, c, rr.Code, rr.Body)
			}
		}
		// With events, the page also carries the range in the Load more
		// token and the histogram's pin.
		from, _ := time.Parse(time.RFC3339, c[0])
		to, _ := time.Parse(time.RFC3339, c[1])
		raw, err := json.Marshal(savedFromRequest(query.Request{From: from.UTC(), To: to.UTC()}))
		var saved savedRequest
		if err != nil || json.Unmarshal(raw, &saved) != nil || !saved.From.Equal(from) || !saved.To.Equal(to) {
			t.Errorf("%v: load more token %s, %v", c, raw, err)
		}
		var pin map[string]string
		if err := json.Unmarshal([]byte(histogramPin(exportSearch{From: from.UTC(), To: to.UTC()})), &pin); err != nil {
			t.Fatal(err)
		}
		pinned := httptest.NewRequest(http.MethodPost, "/", nil)
		pinned.PostForm = url.Values{"pinned_from": {pin["pinned_from"]}, "pinned_to": {pin["pinned_to"]}}
		if f, e, ok := pinnedRange(pinned, "1h"); !ok || !f.Equal(from) || !e.Equal(to) {
			t.Errorf("%v: pin %v", c, pin)
		}
	}
}

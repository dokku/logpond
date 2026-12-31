package ui

import (
	"context"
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

func TestHistogramView(t *testing.T) {
	t.Parallel()
	from := time.Date(2026, 5, 12, 14, 0, 30, 0, time.UTC)
	at := func(m, s int) time.Time { return time.Date(2026, 5, 12, 14, m, s, 0, time.UTC) }
	v := newHistogramView(query.HistogramResult{
		From:     from,
		To:       at(4, 0),
		Interval: time.Minute,
		Total:    12,
		Buckets: []query.HistogramBucket{
			{Start: from, End: at(1, 0), Count: 2},
			{Start: at(1, 0), End: at(2, 0), Count: 0},
			{Start: at(2, 0), End: at(3, 0), Count: 10},
			{Start: at(3, 0), End: at(4, 0), Count: 0},
		},
	})
	if v.Counts() != "2,0,10,0" || v.Max != 10 || v.Interval != 60000 {
		t.Fatalf("counts = %q, max = %d, interval = %d", v.Counts(), v.Max, v.Interval)
	}
	// Empty buckets draw nothing; x and width follow time, so the
	// clipped first bucket (30s of 210s) is narrower.
	want := []histogramBar{
		{Index: 0, X: "10.71", W: "121.43", Y: "26.00", H: "6.00"},
		{Index: 2, X: "450.00", W: "242.86", Y: "2.00", H: "30.00"},
	}
	if len(v.Bars) != len(want) {
		t.Fatalf("bars = %+v", v.Bars)
	}
	for i := range want {
		if v.Bars[i] != want[i] {
			t.Errorf("bar %d = %+v, want %+v", i, v.Bars[i], want[i])
		}
	}
}

func TestHistogramSlot_LoadsOnlyWithResults(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.render("fragments/result_list.html", resultsView{Events: []eventView{{}}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `hx-post="/ui/query/histogram"`) || !strings.Contains(string(out), `hx-include=".search-form"`) {
		t.Errorf("result list has no histogram loader:\n%s", out)
	}
	out, err = tmpl.render("fragments/result_list.html", resultsView{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "/ui/query/histogram") {
		t.Errorf("empty result list loads the histogram")
	}
}

func histogramUIServer(t *testing.T) http.Handler {
	t.Helper()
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
	var evs []ingest.Event
	for i, lvl := range []string{"error", "info", "error"} {
		evs = append(evs, ingest.Event{
			Timestamp: now.Add(-time.Duration(i+1) * time.Minute), Service: "api", Level: lvl,
			Message: "m", Source: "default", Attributes: map[string]any{}, Rest: "{}",
		})
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Executor: query.NewExecutor(cat, mgr, nil), MaxTimeRange: 86400})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	return r
}

func TestHandleHistogram(t *testing.T) {
	h := histogramUIServer(t)
	post := func(form url.Values) string {
		req := httptest.NewRequest(http.MethodPost, "/ui/query/histogram", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("%v: status %d", form, rr.Code)
		}
		return rr.Body.String()
	}
	body := post(url.Values{"time_preset": {"1h"}, "q": {"level:error"}})
	if !strings.Contains(body, `x-data="eventHistogram"`) || !strings.Contains(body, `data-iv="60000"`) {
		t.Fatalf("no strip:\n%s", body)
	}
	if n := strings.Count(body, "<rect"); n != 2 {
		t.Errorf("level:error draws %d bars, want 2", n)
	}
	if !strings.Contains(body, "2 matching events") {
		t.Errorf("text alternative missing the total:\n%s", body)
	}
	// No matches, a bad query, or a bad range leave the strip out.
	for _, form := range []url.Values{
		{"time_preset": {"1h"}, "q": {"service:nope"}},
		{"time_preset": {"1h"}, "q": {"service:"}},
		{"time_preset": {"custom"}, "from": {"x"}, "to": {"y"}},
	} {
		if body := post(form); strings.TrimSpace(body) != "" {
			t.Errorf("%v: body = %q, want empty", form, body)
		}
	}
}

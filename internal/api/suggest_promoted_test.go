package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// newPromotedSuggestServer has attributes.status promoted as a number,
// one sealed 13:00 segment that stores it as a column and an active
// 14:00 segment that holds it only in the JSON.
func newPromotedSuggestServer(t *testing.T) *Server {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })

	set := promote.NewSet([]promote.Field{{Name: "attributes.status", Type: promote.TypeNumber}})
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Now:         func() time.Time { return now },
		Promoted:    set,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	ev := func(ts string, status any) ingest.Event {
		e := mkAPIEvent(t, ts, "api", "info", "m")
		e.Attributes = map[string]any{"status": status}
		return e
	}
	if err := mgr.Flush(ctx, []ingest.Event{ev("2026-05-12T13:30:00Z", 200), ev("2026-05-12T13:30:01Z", "404")}); err != nil {
		t.Fatalf("flush: %v", err)
	}
	now = time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	if err := mgr.Flush(ctx, []ingest.Event{ev("2026-05-12T14:30:00Z", 200.0), ev("2026-05-12T14:30:01Z", "abc")}); err != nil {
		t.Fatalf("flush: %v", err)
	}

	exec := query.NewExecutor(cat, mgr, nil)
	exec.SetPromoted(set)
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(ctx, config.Defaults()); err != nil {
		t.Fatalf("load registry: %v", err)
	}
	buf := ingest.NewBuffer(1 << 20)
	return New(Options{
		Buffer:       buf,
		Metrics:      metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors:   map[string]*ingest.Extractor{},
		Executor:     exec,
		Facets:       reg,
		Promoted:     set,
		MaxTimeRange: 24 * time.Hour,
	})
}

func postSuggest(t *testing.T, srv *Server, body string) suggestResponse {
	t.Helper()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/search-suggest", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	var resp suggestResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return resp
}

func TestSearchSuggest_OffersPromotedFields(t *testing.T) {
	srv := newPromotedSuggestServer(t)
	resp := postSuggest(t, srv, `{"q":"@sta","cursor_pos":4}`)
	for _, s := range resp.Suggestions {
		if s.Text == "@status" {
			if s.Description != "Promoted attribute (number)" {
				t.Errorf("description = %q", s.Description)
			}
			return
		}
	}
	t.Errorf("@status not suggested: %+v", resp.Suggestions)
}

// Value suggestions for a promoted number come from the column on the
// sealed segment and from the JSON on the active one, counted together
// as the same typed values ("200" and 200.0 are one value; "abc" is
// not a number).
func TestSearchSuggest_PromotedValuesSpanBothFormats(t *testing.T) {
	srv := newPromotedSuggestServer(t)
	resp := postSuggest(t, srv, `{"q":"@status:","cursor_pos":8,"time_range":{"from":"2026-05-12T13:00:00Z","to":"2026-05-12T15:00:00Z"}}`)
	got := map[string]int64{}
	for _, s := range resp.Suggestions {
		got[s.Text] = s.Count
	}
	want := map[string]int64{"200": 2, "404": 1}
	if len(got) != len(want) || got["200"] != 2 || got["404"] != 1 {
		t.Errorf("suggestions = %v, want %v", got, want)
	}
}

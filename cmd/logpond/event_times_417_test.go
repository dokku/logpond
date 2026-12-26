package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/segments"
)

// #417: an event sent over HTTP whose time leaves the years the catalog
// reads back does not fail the list of segments, or the next start, once
// its segment is sealed.
func TestEventTimes417_IngestSealStart(t *testing.T) {
	for name, at := range map[string]string{"late": "9999-12-31T23:59:59-23:59", "early": "0000-01-01T00:00:00+23:59"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cat.Close() })
			clock := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
			start := func() *segments.Manager {
				mgr, err := segments.New(segments.Options{
					DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
					Catalog: cat, Now: func() time.Time { return clock },
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = mgr.Close() })
				return mgr
			}
			mgr := start()
			buf := ingest.NewBuffer(1 << 20)
			web := ingest.NewExtractor(ingest.SourceSpec{Name: "web", Extract: map[string][]string{"timestamp": {"ts"}}})
			srv := api.New(api.Options{
				Logger: slog.New(slog.DiscardHandler), Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
				Catalog: cat, IngestAuth: ingesttoken.StaticPublished(map[string]*ingest.Extractor{"web": web}, nil),
			})

			req := httptest.NewRequest(http.MethodPost, "/ingest/web", strings.NewReader(`{"ts":"`+at+`"}`))
			req.Header.Set("Content-Type", "application/x-ndjson")
			rr := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rr, req)
			evs := buf.Drain(10)
			want, err := time.Parse(time.RFC3339, at)
			if err != nil || rr.Code != http.StatusAccepted || len(evs) != 1 || !evs[0].Timestamp.Equal(want) {
				t.Fatalf("ingest: %d %+v, %v", rr.Code, evs, err)
			}
			if err := mgr.Flush(ctx, evs); err != nil {
				t.Fatal(err)
			}
			clock = clock.Add(time.Hour)
			if sealed, err := mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
				t.Fatalf("seal: %v %v", sealed, err)
			}

			rr = httptest.NewRecorder()
			srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/segments", nil))
			if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"202605121000"`) {
				t.Errorf("GET /api/segments: %d %s", rr.Code, rr.Body)
			}
			if _, err := cat.ListLocalSegments(ctx); err != nil {
				t.Errorf("the list retention reads: %v", err)
			}
			if _, err := start().Recover(ctx); err != nil {
				t.Errorf("recover: %v", err)
			}
		})
	}
}

package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// unavailableSource answers one open segment as unavailable while the
// disk is full.
type unavailableSource struct {
	mgr *segments.Manager
	id  string
}

func (u *unavailableSource) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	if id == u.id {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, diskspace.ErrSegmentUnavailable)
	}
	return u.mgr.QueryActive(ctx, id, sqlText, args...)
}

// CountActive injects the same fault, so counts take the path they take
// in production (#241).
func (u *unavailableSource) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	if id == u.id {
		return 0, true, fmt.Errorf("querying active segment %s: %w", id, diskspace.ErrSegmentUnavailable)
	}
	return u.mgr.CountActive(ctx, id, sqlText, args...)
}

// QueryActiveUnordered injects the same fault, so facets take the path
// they take in production (#240).
func (u *unavailableSource) QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error) {
	if id == u.id {
		return true, fmt.Errorf("querying active segment %s: %w", id, diskspace.ErrSegmentUnavailable)
	}
	return u.mgr.QueryActiveUnordered(ctx, id, scan, sqlText, args...)
}

func (u *unavailableSource) UnavailableIDs() []string { return []string{u.id} }

// #144: search, histogram and count name an unavailable open segment in
// a segment_unavailable warning, and export in X-Logpond-Warning; the
// other segment's events still come back.
func TestQuery_UnavailableSegmentWarnings(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB", Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	for _, ts := range []time.Time{time.Date(2026, 5, 12, 13, 10, 0, 0, time.UTC), time.Date(2026, 5, 12, 14, 10, 0, 0, time.UTC)} {
		now = ts.Add(20 * time.Minute)
		if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: ts, Source: "default", Message: "m", Attributes: map[string]any{}, Rest: "m"}}); err != nil {
			t.Fatal(err)
		}
	}
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}), Extractors: map[string]*ingest.Extractor{},
		Executor: query.NewExecutor(cat, &unavailableSource{mgr: mgr, id: "202605121300"}, nil), MaxTimeRange: 24 * time.Hour,
	})
	const rng = `"time_range":{"from":"2026-05-12T12:00:00Z","to":"2026-05-12T15:00:00Z"}`
	for _, path := range []string{"/api/query", "/api/query/histogram", "/api/query/count"} {
		rr := histogramPost(srv, path, `{`+rng+`}`)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, rr.Code, rr.Body)
		}
		var body struct {
			Warnings []warningDTO `json:"warnings"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if len(body.Warnings) != 1 || body.Warnings[0].Code != "segment_unavailable" || fmt.Sprint(body.Warnings[0].Segments) != "[202605121300]" {
			t.Fatalf("%s warnings = %+v", path, body.Warnings)
		}
	}
	rr := exportGet(t, srv, url.Values{"format": {"ndjson"}, "from": {"2026-05-12T12:00:00Z"}, "to": {"2026-05-12T15:00:00Z"}})
	if rr.Code != http.StatusOK {
		t.Fatalf("export: %d %s", rr.Code, rr.Body)
	}
	if got := rr.Header().Get("X-Logpond-Warning"); got != "segment_unavailable; segments=202605121300" {
		t.Fatalf("X-Logpond-Warning = %q", got)
	}
	if n := strings.Count(strings.TrimSpace(rr.Body.String()), "\n") + 1; n != 1 {
		t.Fatalf("export wrote %d rows, want the available segment's one", n)
	}
}

// reopeningSource answers one open segment as still being reopened
// after the read's wait.
type reopeningSource struct {
	unavailableSource
}

func (r *reopeningSource) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	if id == r.id {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, segments.ErrSegmentReopening)
	}
	return r.mgr.QueryActive(ctx, id, sqlText, args...)
}

// CountActive overrides the embedded unavailableSource's, whose fault
// is the wrong one here.
func (r *reopeningSource) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	if id == r.id {
		return 0, true, fmt.Errorf("querying active segment %s: %w", id, segments.ErrSegmentReopening)
	}
	return r.mgr.CountActive(ctx, id, sqlText, args...)
}

// QueryActiveUnordered overrides the embedded unavailableSource's too.
func (r *reopeningSource) QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error) {
	if id == r.id {
		return true, fmt.Errorf("querying active segment %s: %w", id, segments.ErrSegmentReopening)
	}
	return r.mgr.QueryActiveUnordered(ctx, id, scan, sqlText, args...)
}

func (r *reopeningSource) UnavailableIDs() []string { return nil }

// #233: a read that waited its limit for an open segment's reopen is
// answered 503 segment_reopening with Retry-After.
func TestQuery_SegmentReopeningIs503(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB", Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: now.Add(-20 * time.Minute), Source: "default", Message: "m", Attributes: map[string]any{}, Rest: "m"}}); err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}), Extractors: map[string]*ingest.Extractor{},
		Executor: query.NewExecutor(cat, &reopeningSource{unavailableSource{mgr: mgr, id: "202605121300"}}, nil), MaxTimeRange: 24 * time.Hour,
	})
	const rng = `"time_range":{"from":"2026-05-12T12:00:00Z","to":"2026-05-12T15:00:00Z"}`
	for _, path := range []string{"/api/query", "/api/query/histogram", "/api/query/count"} {
		rr := histogramPost(srv, path, `{`+rng+`}`)
		if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") == "" {
			t.Fatalf("%s: %d Retry-After %q %s", path, rr.Code, rr.Header().Get("Retry-After"), rr.Body)
		}
		var body errorEnvelope
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.Error.Code != "segment_reopening" {
			t.Fatalf("%s: code %q", path, body.Error.Code)
		}
	}
	rr := exportGet(t, srv, url.Values{"format": {"ndjson"}, "from": {"2026-05-12T12:00:00Z"}, "to": {"2026-05-12T15:00:00Z"}})
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("export: %d %s", rr.Code, rr.Body)
	}
}

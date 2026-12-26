package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// unopenedSource holds one open segment that needs more memory to open.
type unopenedSource struct{ id string }

func (u *unopenedSource) err() error {
	return fmt.Errorf("querying active segment %s: %w", u.id, diskspace.NeedsMemoryError{Advice: u.Unopened()[0].Advice()})
}

func (u *unopenedSource) QueryActive(context.Context, string, string, ...any) (*sql.Rows, bool, error) {
	return nil, true, u.err()
}

func (u *unopenedSource) CountActive(context.Context, string, string, ...any) (int64, bool, error) {
	return 0, true, u.err()
}

func (u *unopenedSource) QueryActiveUnordered(context.Context, string, func(*sql.Rows) error, string, ...any) (bool, error) {
	return true, u.err()
}

func (u *unopenedSource) UnavailableIDs() []string { return []string{u.id} }

func (u *unopenedSource) Unopened() []segments.UnopenedSegment {
	return []segments.UnopenedSegment{{ID: u.id, GivenBytes: 128e6}}
}

// #443: an open hour that needs more memory to open is named in a warning
// that says so, not that the disk is full; an event in it, an export and
// /healthz say it too, and /healthz stays 200.
func TestNeedsMemory443_Answers(t *testing.T) {
	ctx := context.Background()
	const id = "202605121300"
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	start := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	if err := cat.InsertSegment(ctx, catalog.Segment{ID: id, State: catalog.StateActive, TimeStart: start, TimeEnd: start.Add(time.Hour), CreatedAt: start}); err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}), Extractors: map[string]*ingest.Extractor{},
		Executor: query.NewExecutor(cat, &unopenedSource{id: id}, nil), MaxTimeRange: 24 * time.Hour,
	})
	const rng = `"time_range":{"from":"2026-05-12T12:00:00Z","to":"2026-05-12T15:00:00Z"}`
	for _, path := range []string{"/api/query", "/api/query/histogram", "/api/query/count"} {
		rr := histogramPost(srv, path, `{`+rng+`}`)
		var body struct {
			Warnings []warningDTO `json:"warnings"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil || rr.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, rr.Code, rr.Body)
		}
		if len(body.Warnings) != 1 || body.Warnings[0].Code != "segment_unavailable" || fmt.Sprint(body.Warnings[0].Segments) != "["+id+"]" ||
			!strings.Contains(body.Warnings[0].Message, "memory_limits.duckdb above 128MB") || strings.Contains(body.Warnings[0].Message, "disk") {
			t.Errorf("%s warnings = %+v", path, body.Warnings)
		}
	}
	rr := exportGet(t, srv, url.Values{"format": {"ndjson"}, "from": {"2026-05-12T12:00:00Z"}, "to": {"2026-05-12T15:00:00Z"}})
	if got := rr.Header().Get("X-Logpond-Warning"); rr.Code != http.StatusOK || got != "segment_unavailable; segments="+id {
		t.Errorf("export: %d, X-Logpond-Warning %q", rr.Code, got)
	}

	rr = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var health healthzResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &health); err != nil {
		t.Fatal(err)
	}
	if rr.Code != http.StatusOK || health.Status != "ok" || len(health.Warnings) != 1 || !strings.HasPrefix(health.Warnings[0], "1 open segment ") {
		t.Errorf("/healthz = %d %s, want 200 with a warning that counts the hour", rr.Code, rr.Body)
	}
	if strings.Contains(rr.Body.String(), "memory") {
		t.Errorf("/healthz needs no sign-in and gives a setting or the reason: %s", rr.Body)
	}
	if strings.Contains(rr.Body.String(), id) {
		t.Errorf("/healthz needs no sign-in and names the segment: %s", rr.Body)
	}

	// An event in the hour, asked for by an id that names it, whatever
	// the event's own time.
	rr = httptest.NewRecorder()
	srv.writeEventError(rr, fmt.Errorf("segment %s: %w", id, diskspace.NeedsMemoryError{Advice: "raise memory_limits.duckdb above 128MB"}))
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "60" ||
		!strings.Contains(rr.Body.String(), "memory_limits.duckdb above 128MB") || strings.Contains(rr.Body.String(), "disk") {
		t.Errorf("event: %d %v %s", rr.Code, rr.Header(), rr.Body)
	}

	// The errors keep their own text for callers, without the path and
	// DuckDB's words the log gets (#416).
	raw := fmt.Errorf("reading: %w", &duckdb.ReplayMemoryError{Path: "/data/segments/active/x.duckdb", Ceiling: 1, Err: errors.New("Out of Memory Error: SELECT")})
	for _, err := range []error{fmt.Errorf("SELECT 1: %w", (&unopenedSource{id: id}).err()), raw} {
		msg := query.PublicMessage(err)
		if !strings.Contains(msg, "more memory to open") || strings.Contains(msg, "disk") || strings.Contains(msg, "/data") || strings.Contains(msg, "SELECT") {
			t.Errorf("PublicMessage(%v) = %q", err, msg)
		}
		if err != raw && !strings.Contains(msg, "above 128MB") {
			t.Errorf("PublicMessage(%v) = %q, want what to do", err, msg)
		}
	}
}

// slowValue443 is an attribute that takes until release closes to encode,
// which a write does while it holds its segment's lock.
type slowValue443 struct{ encoding, release chan struct{} }

func (s slowValue443) MarshalJSON() ([]byte, error) {
	close(s.encoding)
	<-s.release
	return []byte(`"x"`), nil
}

// /healthz and /metrics count the segments closed for memory without
// waiting for a write or a replay in one of them.
func TestNeedsMemory443_HealthzDoesNotWaitForAWrite(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB", Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	first := mkAPIEvent(t, "2026-05-12T14:30:00Z", "api", "info", "m")
	if err := mgr.Flush(ctx, []ingest.Event{first}); err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	mx := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	mx.SetSegmentsUnopened(func() int { return len(mgr.Unopened()) })
	srv := New(Options{Buffer: buf, Metrics: mx, Extractors: map[string]*ingest.Extractor{}, Executor: query.NewExecutor(cat, mgr, nil), MaxTimeRange: 24 * time.Hour})

	slow := slowValue443{make(chan struct{}), make(chan struct{})}
	second := first
	second.Attributes = map[string]any{"slow": slow}
	flushed := make(chan error, 1)
	go func() { flushed <- mgr.Flush(ctx, []ingest.Event{second}) }()
	select {
	case <-slow.encoding:
	case err := <-flushed:
		t.Fatalf("the write did not block: %v", err)
	}
	for _, path := range []string{"/healthz", "/metrics"} {
		answered := make(chan int, 1)
		go func() {
			rr := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
			answered <- rr.Code
		}()
		select {
		case code := <-answered:
			if code != http.StatusOK {
				t.Errorf("%s = %d", path, code)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("%s waited for the write", path)
		}
	}
	close(slow.release)
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
}

package api

import (
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// sealingManager answers every open segment as no longer open once
// sealing is set, the way the manager answers one whose seal started.
type sealingManager struct {
	*segments.Manager
	sealing atomic.Bool
}

func (s *sealingManager) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	if s.sealing.Load() {
		return nil, false, nil
	}
	return s.Manager.QueryActive(ctx, id, sqlText, args...)
}

// CountActive answers as QueryActive does; without it the embedded
// manager's would count a segment this fake says is sealing (#241).
func (s *sealingManager) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	if s.sealing.Load() {
		return 0, false, nil
	}
	return s.Manager.CountActive(ctx, id, sqlText, args...)
}

// QueryActiveUnordered answers as QueryActive does, for the same reason
// (#240).
func (s *sealingManager) QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error) {
	if s.sealing.Load() {
		return false, nil
	}
	return s.Manager.QueryActiveUnordered(ctx, id, scan, sqlText, args...)
}

// #230: an open segment that is sealing when the export starts, or that
// starts sealing before the response begins (the keys step, the CSV's
// attribute pass), answers 503 segment_sealing with Retry-After.
func TestExport_SegmentSealingBeforeTheResponse(t *testing.T) {
	setup := func(t *testing.T) (*Server, *sealingManager) {
		var sm *sealingManager
		srv, mgr, _ := newExportFixtureWith(t, func(m *segments.Manager) query.ActiveSegmentSource {
			sm = &sealingManager{Manager: m}
			return sm
		})
		if err := mgr.Flush(context.Background(), []ingest.Event{exportEventAt(0, nil), exportEventAt(1, nil)}); err != nil {
			t.Fatal(err)
		}
		return srv, sm
	}
	check := func(t *testing.T, srv *Server, params url.Values) {
		t.Helper()
		rr := exportGet(t, srv, params)
		if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "5" {
			t.Fatalf("status %d, Retry-After %q, body %s", rr.Code, rr.Header().Get("Retry-After"), rr.Body)
		}
		var env errorEnvelope
		if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil || env.Error.Code != "segment_sealing" {
			t.Fatalf("envelope %+v, %v", env, err)
		}
		if rr.Header().Get("Content-Disposition") != "" {
			t.Error("error response has Content-Disposition")
		}
	}

	t.Run("sealing at the start", func(t *testing.T) {
		for _, format := range []string{"ndjson", "csv"} {
			srv, sm := setup(t)
			sm.sealing.Store(true)
			check(t, srv, url.Values{"format": {format}})
		}
	})
	t.Run("starts sealing after the keys, before the CSV's attribute pass", func(t *testing.T) {
		srv, sm := setup(t)
		t.Cleanup(query.SetAfterActiveKeysForTest(func(string, [][]any) { sm.sealing.Store(true) }))
		check(t, srv, url.Values{"format": {"csv"}})
	})
}

// goneManager answers every open segment as not held at all once gone
// is set: not open and no bounds, as one whose recovery waits for disk
// space.
type goneManager struct {
	*segments.Manager
	gone atomic.Bool
}

func (g *goneManager) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	if g.gone.Load() {
		return nil, false, nil
	}
	return g.Manager.QueryActive(ctx, id, sqlText, args...)
}

// CountActive answers as QueryActive does; without it the embedded
// manager's would count a segment this fake says is gone (#241).
func (g *goneManager) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	if g.gone.Load() {
		return 0, false, nil
	}
	return g.Manager.CountActive(ctx, id, sqlText, args...)
}

// QueryActiveUnordered answers as QueryActive does, for the same reason
// (#240).
func (g *goneManager) QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error) {
	if g.gone.Load() {
		return false, nil
	}
	return g.Manager.QueryActiveUnordered(ctx, id, scan, sqlText, args...)
}

func (g *goneManager) ActiveBounds(id string) (time.Time, time.Time, bool) {
	if g.gone.Load() {
		return time.Time{}, time.Time{}, false
	}
	return g.Manager.ActiveBounds(id)
}

// #230 review: an open segment the manager does not hold is left out of
// the export and named in the warning header, not answered as sealing.
func TestExport_SegmentNotHeldIsNamed(t *testing.T) {
	var gm *goneManager
	srv, mgr, _ := newExportFixtureWith(t, func(m *segments.Manager) query.ActiveSegmentSource {
		gm = &goneManager{Manager: m}
		return gm
	})
	if err := mgr.Flush(context.Background(), []ingest.Event{exportEventAt(0, nil)}); err != nil {
		t.Fatal(err)
	}
	gm.gone.Store(true)
	rr := exportGet(t, srv, url.Values{})
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d, body %s", rr.Code, rr.Body)
	}
	if got := rr.Header().Get("X-Logpond-Warning"); got != "segment_unavailable; segments="+mgr.CurrentSegmentID() {
		t.Errorf("X-Logpond-Warning = %q", got)
	}
	if rr.Body.Len() != 0 {
		t.Errorf("body = %q, want no rows", rr.Body)
	}
}

// The keys are chosen once, before the headers: the CSV's two passes
// run no keys query, and NDJSON's truncation flag comes from them.
func TestExport_KeysChosenOnce(t *testing.T) {
	srv, mgr, _ := newExportFixture(t)
	evs := make([]ingest.Event, 5)
	for i := range evs {
		evs[i] = exportEventAt(i, map[string]any{"k": i})
	}
	if err := mgr.Flush(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	keys := 0
	t.Cleanup(query.SetExportQueriesForTest(func(kind, _ string) {
		if kind == "keys" {
			mu.Lock()
			keys++
			mu.Unlock()
		}
	}))
	for _, format := range []string{"csv", "ndjson"} {
		keys = 0
		rr := exportGet(t, srv, url.Values{"format": {format}})
		if rr.Code != http.StatusOK || rr.Header().Get(exportTruncatedHeader) != "false" {
			t.Fatalf("%s: status %d, truncated %q", format, rr.Code, rr.Header().Get(exportTruncatedHeader))
		}
		if keys != 1 {
			t.Errorf("%s: %d keys queries, want 1 for the one segment", format, keys)
		}
		if format == "csv" {
			records, err := csv.NewReader(strings.NewReader(rr.Body.String())).ReadAll()
			if err != nil || len(records) != 6 || strings.Join(records[0][6:], "|") != "attributes.k" {
				t.Errorf("csv records %v, %v", records, err)
			}
		}
	}
}

// A client that stops reading fails at the write deadline and lets the
// export's segments go (#230).
func TestExport_WriteDeadline(t *testing.T) {
	if testing.Short() {
		t.Skip("uses a real connection")
	}
	old := exportWriteTimeout
	exportWriteTimeout = 200 * time.Millisecond
	t.Cleanup(func() { exportWriteTimeout = old })
	srv, mgr, _ := newExportFixture(t)
	evs := make([]ingest.Event, 4000)
	for i := range evs {
		evs[i] = exportEventAt(i, nil)
		evs[i].Rest = strings.Repeat("r", 4096)
	}
	if err := mgr.Flush(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	resp, err := http.Get(ts.URL + "/api/query/export?from=2026-05-12T14:00:00Z&to=2026-05-12T15:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	// Read nothing: the server's writes fill the socket buffers and
	// stop, and the deadline ends the export.
	id := mgr.CurrentSegmentID()
	deadline := time.Now().Add(10 * time.Second)
	for srv.executor.IsSegmentBusy(id) {
		if time.Now().After(deadline) {
			t.Fatal("a stalled download still holds its segment")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

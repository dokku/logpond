package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// eventsFixture is an API server over one open hour holding a large
// event and a small one, and its catalog and manager.
type eventsFixture struct {
	srv   *Server
	cat   *catalog.Catalog
	mgr   *segments.Manager
	clock *time.Time
}

const eventsRange = `"time_range":{"from":"2026-05-12T14:00:00Z","to":"2026-05-12T15:00:00Z"}`

func newEventsFixture(t *testing.T, cfg *config.Config) *eventsFixture {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	fx := &eventsFixture{cat: cat, clock: &clock}
	fx.mgr, err = segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return *fx.clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fx.mgr.Close() })
	big := mkAPIEvent(t, "2026-05-12T14:30:00Z", "api", "error", strings.Repeat("m", 10000))
	big.Rest = `{"html":"<html><script>alert(1)</script>","pad":"` + strings.Repeat("r", 9000) + `"}`
	big.Attributes = map[string]any{"stack": strings.Repeat("s", 5000), "http": map[string]any{"body": strings.Repeat("b", 5000)}, "n": 1}
	small := mkAPIEvent(t, "2026-05-12T14:30:01Z", "api", "info", "small")
	if err := fx.mgr.Flush(ctx, []ingest.Event{big, small}); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, fx.mgr, nil)
	t.Cleanup(exec.Close)
	buf := ingest.NewBuffer(1 << 20)
	fx.srv = New(Options{
		Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{}, Executor: exec, MaxTimeRange: 24 * time.Hour,
		Config: cfg,
	})
	return fx
}

func (fx *eventsFixture) seal(t *testing.T) {
	t.Helper()
	*fx.clock = time.Date(2026, 5, 12, 15, 5, 0, 0, time.UTC)
	if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func (fx *eventsFixture) do(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	fx.srv.Handler().ServeHTTP(rr, req)
	return rr
}

// page posts a query with the given extra fields and returns its
// events, oldest first.
func (fx *eventsFixture) page(t *testing.T, extra string) []eventDTO {
	t.Helper()
	rr := fx.do(t, http.MethodPost, "/api/query", `{`+eventsRange+`,"sort":[{"field":"timestamp","order":"asc"}]`+extra+`}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("query: %d %s", rr.Code, rr.Body)
	}
	var out queryResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil || len(out.Events) != 2 {
		t.Fatalf("query: %v, %d events", err, len(out.Events))
	}
	return out.Events
}

// POST /api/query cuts bodies over query.result_body_limit (4KiB by
// default), reports what it cut, keeps small events as they were plus
// an id, returns whole bodies for body_limit 0 and refuses a limit
// under 256 bytes.
func TestQuery_BodyLimit(t *testing.T) {
	fx := newEventsFixture(t, nil)
	evs := fx.page(t, "")
	big, small := evs[0], evs[1]
	if len(*big.Message) != 4096 || len(big.Raw) != 4096 || len(big.Attributes["stack"].(string)) != 4096 {
		t.Errorf("default cut: message %d, raw %d bytes", len(*big.Message), len(big.Raw))
	}
	want := truncatedDTO{Message: 10000, Raw: int64(len(`{"html":"<html><script>alert(1)</script>","pad":""}`)) + 9000,
		Attributes: map[string]int64{"stack": 5000, "http.body": 5000}}
	if big.Truncated == nil || big.Truncated.Message != want.Message || big.Truncated.Raw != want.Raw ||
		len(big.Truncated.Attributes) != 2 || big.Truncated.Attributes["http.body"] != 5000 {
		t.Errorf("truncated = %+v, want %+v", big.Truncated, want)
	}
	if small.Truncated != nil || *small.Message != "small" || small.ID == "" || big.ID == "" || big.ID == small.ID {
		t.Errorf("small event %+v", small)
	}

	whole := fx.page(t, `,"body_limit":0`)
	if whole[0].Truncated != nil || len(*whole[0].Message) != 10000 || whole[0].ID != big.ID {
		t.Errorf("body_limit 0: truncated %+v, %d message bytes", whole[0].Truncated, len(*whole[0].Message))
	}
	if got := fx.page(t, `,"body_limit":300`)[0]; len(*got.Message) != 300 || got.ID != big.ID {
		t.Errorf("body_limit 300: %d message bytes", len(*got.Message))
	}
	for _, bad := range []string{"255", "1", "-1"} {
		rr := fx.do(t, http.MethodPost, "/api/query", `{`+eventsRange+`,"body_limit":`+bad+`}`)
		if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "body_limit") {
			t.Errorf("body_limit %s: %d %s", bad, rr.Code, rr.Body)
		}
	}

	cfg := config.Defaults()
	cfg.Query.ResultBodyLimit = "0"
	fx.srv.SetConfig(cfg)
	if got := fx.page(t, "")[0]; got.Truncated != nil {
		t.Errorf("result_body_limit 0 after a reload still cut: %+v", got.Truncated)
	}
}

// GET /api/events/{id} returns the whole event, on the open hour and
// once it is sealed, with no-store; ?part=raw returns the raw line as
// inert text; a bad id is 400 and a gone event 404.
func TestEvents_Fetch(t *testing.T) {
	fx := newEventsFixture(t, nil)
	evs := fx.page(t, "")
	check := func(when string) {
		t.Helper()
		rr := fx.do(t, http.MethodGet, "/api/events/"+evs[0].ID, "")
		if rr.Code != http.StatusOK || rr.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("%s: %d %q", when, rr.Code, rr.Header().Get("Cache-Control"))
		}
		var got eventResponse
		if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if len(*got.Message) != 10000 || got.Truncated != nil || got.Matches != 0 || len(got.Attributes["stack"].(string)) != 5000 {
			t.Errorf("%s: %d message bytes, truncated %+v", when, len(*got.Message), got.Truncated)
		}
		rr = fx.do(t, http.MethodGet, "/api/events/"+evs[0].ID+"?part=raw", "")
		h := rr.Header()
		if rr.Code != http.StatusOK || !strings.HasPrefix(rr.Body.String(), `{"html":"<html><script>`) ||
			h.Get("Content-Type") != "text/plain; charset=utf-8" || h.Get("X-Content-Type-Options") != "nosniff" ||
			h.Get("Content-Security-Policy") != "sandbox; default-src 'none'; frame-ancestors 'self'" || h.Get("Cache-Control") != "private, no-store" ||
			h.Get("Content-Disposition") != "inline" {
			t.Errorf("%s raw: %d %v", when, rr.Code, h)
		}
	}
	check("open")
	fx.seal(t)
	check("sealed")

	if rr := fx.do(t, http.MethodGet, "/api/events/nope", ""); rr.Code != http.StatusBadRequest ||
		!strings.Contains(rr.Body.String(), "invalid_event_id") || rr.Header().Get("Cache-Control") != "private, no-store" {
		t.Errorf("bad id: %d %s", rr.Code, rr.Body)
	}
	if rr := fx.do(t, http.MethodGet, "/api/events/"+evs[0].ID+"?part=body", ""); rr.Code != http.StatusBadRequest {
		t.Errorf("bad part: %d", rr.Code)
	}
	// The page's ids are time ids from the open hour; once sealed, the
	// place id from a sealed page is the one to remove.
	sealedID := fx.page(t, "")[0].ID
	if err := fx.cat.DeleteSegment(context.Background(), "202605121400"); err != nil {
		t.Fatal(err)
	}
	if rr := fx.do(t, http.MethodGet, "/api/events/"+sealedID, ""); rr.Code != http.StatusNotFound ||
		!strings.Contains(rr.Body.String(), "event_not_found") {
		t.Errorf("deleted: %d %s", rr.Code, rr.Body)
	}
}

// An event whose segment is archived answers 409 event_archived with
// the segment and its time range.
func TestEvents_Archived(t *testing.T) {
	fx := newEventsFixture(t, nil)
	fx.seal(t)
	id := fx.page(t, "")[0].ID
	if err := fx.cat.ClearLocalFile(context.Background(), "202605121400", catalog.StateArchived); err != nil {
		t.Fatal(err)
	}
	rr := fx.do(t, http.MethodGet, "/api/events/"+id, "")
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Details struct {
				Segments []string `json:"segments"`
				From     string   `json:"from"`
				To       string   `json:"to"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil || rr.Code != http.StatusConflict ||
		body.Error.Code != "event_archived" || len(body.Error.Details.Segments) != 1 ||
		body.Error.Details.From != "2026-05-12T14:30:00Z" || body.Error.Details.To != "2026-05-12T14:30:01Z" {
		t.Errorf("archived: %d %s", rr.Code, rr.Body)
	}
}

// Events whose raw lines are identical fit one time id: the answer
// says how many, in the body and a header.
func TestEvents_Matches(t *testing.T) {
	fx := newEventsFixture(t, nil)
	dup := mkAPIEvent(t, "2026-05-12T14:40:00Z", "api", "info", "dup")
	if err := fx.mgr.Flush(context.Background(), []ingest.Event{dup, dup}); err != nil {
		t.Fatal(err)
	}
	rr := fx.do(t, http.MethodPost, "/api/query", `{`+eventsRange+`,"limit":1}`)
	var out queryResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil || len(out.Events) != 1 {
		t.Fatalf("query: %d %s", rr.Code, rr.Body)
	}
	fx.seal(t)
	rr = fx.do(t, http.MethodGet, "/api/events/"+out.Events[0].ID, "")
	var got eventResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil || got.Matches != 2 || rr.Header().Get(eventMatchesHeader) != "2" {
		t.Errorf("matches: %d %s %v", rr.Code, rr.Body, rr.Header())
	}
}

// A lookup that may find the event once a seal ends, the disk has room
// or the segment is reopened answers 503 with Retry-After, not 404.
func TestEvents_RetryableErrors(t *testing.T) {
	srv, _ := newTestServer(t, 1<<20)
	for _, c := range []struct {
		err        error
		code       string
		retryAfter string
	}{
		// A seal runs for minutes: asking every few seconds is no use.
		{fmt.Errorf("segment 202605121300 is sealing: %w", query.ErrSegmentSealing), "segment_sealing", "30"},
		{fmt.Errorf("segment 202605121300: %w", diskspace.ErrSegmentUnavailable), "segment_unavailable", "5"},
		{fmt.Errorf("reading: %w", segments.ErrSegmentReopening), "segment_reopening", "5"},
	} {
		rec := httptest.NewRecorder()
		srv.writeEventError(rec, c.err)
		if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != c.retryAfter || !strings.Contains(rec.Body.String(), `"`+c.code+`"`) {
			t.Errorf("%v: %d, Retry-After %q, %s", c.err, rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
		}
	}
}

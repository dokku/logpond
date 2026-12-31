package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// damage425 clears column's data in the segment's file and returns the
// file's path.
func damage425(t *testing.T, fx *eventsFixture, id, column string) string {
	t.Helper()
	seg, err := fx.cat.GetSegment(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	path := seg.LocalPath.String
	db, err := duckdb.Open(context.Background(), "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var from, size int
	if err := db.DB().QueryRow("SELECT coalesce(dictionary_page_offset, data_page_offset), total_compressed_size FROM parquet_metadata('"+path+"') WHERE path_in_schema = ?", column).Scan(&from, &size); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	clear(b[from : from+size])
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// #425: each route answers with the hour it can read and says which it
// left out and what to do.
func TestUnreadable425_Routes(t *testing.T) {
	const bad = "202605121400"
	const rng = `"time_range":{"from":"2026-05-12T14:00:00Z","to":"2026-05-12T16:30:00Z"}`
	setup := func(t *testing.T, column string) (*eventsFixture, []eventDTO) {
		fx := newEventsFixture(t, nil)
		was := fx.page(t, "")
		fx.seal(t)
		if err := fx.mgr.Flush(context.Background(), []ingest.Event{mkAPIEvent(t, "2026-05-12T15:05:00Z", "api", "info", "later")}); err != nil {
			t.Fatal(err)
		}
		*fx.clock = time.Date(2026, 5, 12, 16, 5, 0, 0, time.UTC)
		if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		damage425(t, fx, bad, column)
		return fx, was
	}
	// The filters read the damaged column: a histogram or a count without
	// one does not.
	for path, column := range map[string]string{"/api/query": "message", "/api/query/histogram": "service", "/api/query/count": "service"} {
		fx, was := setup(t, column)
		rr := fx.do(t, http.MethodPost, path, `{`+rng+`,"filter":{"op":"and","children":[{"field":"service","op":"neq","value":"zzz"}]}}`)
		var body struct {
			Warnings []warningDTO `json:"warnings"`
			Events   []eventDTO   `json:"events"`
			Count    *int64       `json:"count"`
			Total    *int64       `json:"total"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil || rr.Code != http.StatusOK || len(body.Warnings) != 1 {
			t.Fatalf("%s: %d %s", path, rr.Code, rr.Body)
		}
		w := body.Warnings[0]
		if w.Code != "segment_unavailable" || len(w.Segments) != 1 || w.Segments[0] != bad ||
			!strings.Contains(w.Message, "some of its data is damaged or missing. Some or all of its events are missing from these results: Logpond wrote the file") {
			t.Errorf("%s: %+v", path, w)
		}
		if path == "/api/query" && (len(body.Events) != 1 || body.Events[0].Message == nil || *body.Events[0].Message != "later") {
			t.Errorf("%d events", len(body.Events))
		}
		if body.Count != nil && *body.Count != 1 || body.Total != nil && *body.Total != 1 {
			t.Errorf("%s: %s", path, rr.Body)
		}
		if path == "/api/query" {
			rr := fx.do(t, http.MethodGet, "/api/events/"+was[0].ID, "")
			if rr.Code != http.StatusServiceUnavailable || !strings.Contains(rr.Body.String(), "segment_unavailable") || !strings.Contains(rr.Body.String(), "some of its data is damaged") {
				t.Errorf("an event of it: %d %s", rr.Code, rr.Body)
			}
		}
	}

	// The CSV finds the damage while it collects the attribute columns,
	// before it answers: it starts over without the segment.
	fx, _ := setup(t, "attributes")
	rr := fx.do(t, http.MethodGet, "/api/query/export?format=csv&from=2026-05-12T14:00:00Z&to=2026-05-12T16:30:00Z", "")
	if rr.Code != http.StatusOK || rr.Header().Get(exportWarningHeader) != "segment_unavailable; segments="+bad ||
		strings.Count(strings.TrimSpace(rr.Body.String()), "\n") != 1 || !strings.Contains(rr.Body.String(), "later") {
		t.Errorf("csv: %d %v %.300s", rr.Code, rr.Header(), rr.Body)
	}

	// An NDJSON that comes upon it after its headers ends the connection,
	// and the next one names the segment.
	fx, _ = setup(t, "rest")
	const url = "/api/query/export?format=ndjson&from=2026-05-12T14:00:00Z&to=2026-05-12T16:30:00Z"
	func() {
		defer func() {
			if recover() != http.ErrAbortHandler {
				t.Error("the export under way was not ended")
			}
		}()
		fx.do(t, http.MethodGet, url, "")
	}()
	rr = fx.do(t, http.MethodGet, url, "")
	if rr.Code != http.StatusOK || rr.Header().Get(exportWarningHeader) != "segment_unavailable; segments="+bad || strings.Count(rr.Body.String(), "\n") != 1 {
		t.Errorf("the next export: %d %v %.300s", rr.Code, rr.Header(), rr.Body)
	}
}

// #425: with the memory pool, as in production, an NDJSON whose second
// segment is damaged ends once, and the next one names that segment and
// has every row of the other.
func TestUnreadable425_ExportsWithThePool(t *testing.T) {
	const bad = "202605121400"
	fx := newEventsFixture(t, nil)
	if err := fx.srv.executor.SetSealedReads(query.SealedReadOptions{Limit: 256 << 20, EventSize: 1024, MaxThreads: 2, Floor: 32 << 20, TempDir: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	hour := func(h, n int) {
		t.Helper()
		var evs []ingest.Event
		for i := range n {
			evs = append(evs, mkAPIEvent(t, fmt.Sprintf("2026-05-12T%d:%02d:%02dZ", h, 10+i/60, i%60), "api", "info", fmt.Sprintf("%d of hour %d", i, h)))
		}
		if err := fx.mgr.Flush(context.Background(), evs); err != nil {
			t.Fatal(err)
		}
	}
	hour(14, 400)
	fx.seal(t)
	hour(15, 400)
	*fx.clock = time.Date(2026, 5, 12, 16, 5, 0, 0, time.UTC)
	if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	damage425(t, fx, bad, "message")
	hs := httptest.NewServer(fx.srv.Handler())
	defer hs.Close()
	get := func() (warning string, lines int, err error) {
		resp, err := http.Get(hs.URL + "/api/query/export?format=ndjson&from=2026-05-12T14:00:00Z&to=2026-05-12T16:30:00Z")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		return resp.Header.Get(exportWarningHeader), bytes.Count(b, []byte("\n")), err
	}
	if warning, lines, err := get(); err == nil || warning != "" || lines == 0 {
		t.Errorf("the one that finds it: %q, %d lines, %v", warning, lines, err)
	}
	for range 2 {
		if warning, lines, err := get(); err != nil || warning != "segment_unavailable; segments="+bad || lines != 400 {
			t.Errorf("after it: %q, %d lines, %v", warning, lines, err)
		}
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/retention"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/ui"
)

const id435 = "202605121000"

// server435 is a server over one data directory, with a script archive
// that keeps its copies in store.
type server435 struct {
	t       *testing.T
	dir     string
	store   string
	clock   time.Time
	cat     *catalog.Catalog
	mgr     *segments.Manager
	buf     *ingest.Buffer
	backend archive.Backend
	h       http.Handler
}

func new435(t *testing.T) *server435 {
	s := &server435{t: t, dir: t.TempDir(), store: t.TempDir(), clock: time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)}
	script := filepath.Join(s.store, "archive.sh")
	if err := os.WriteFile(script, []byte(`#!/bin/sh
cd "`+s.store+`" || exit 1
case "$1" in
archive) cp "$LOGPOND_SEGMENT_PARQUET_PATH" "$LOGPOND_SEGMENT_ID.parquet" && cp "$LOGPOND_SEGMENT_MANIFEST_PATH" "$LOGPOND_SEGMENT_ID.manifest" &&
  echo "LOGPOND_ARCHIVE_REF=stored-$LOGPOND_SEGMENT_ID" ;;
retrieve) cp "$LOGPOND_SEGMENT_ID.parquet" "$LOGPOND_OUTPUT_PARQUET" && cp "$LOGPOND_SEGMENT_ID.manifest" "$LOGPOND_OUTPUT_MANIFEST" ;;
esac
`), 0o755); err != nil {
		t.Fatal(err)
	}
	be, err := archive.NewScriptBackend(archive.ScriptOptions{Path: script, WorkDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	s.backend = be
	s.start()
	t.Cleanup(s.stop)
	return s
}

// start opens the data directory as cmd/logpond does.
func (s *server435) start() {
	s.t.Helper()
	ctx, log := context.Background(), slog.New(slog.DiscardHandler)
	var err error
	if s.cat, err = catalog.Open(ctx, filepath.Join(s.dir, "catalog.db"), nil); err != nil {
		s.t.Fatal(err)
	}
	if err := backfillWindows(ctx, s.cat, time.Hour, log); err != nil {
		s.t.Fatal(err)
	}
	if s.mgr, err = segments.New(segments.Options{
		DataDir: s.dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: s.cat, Now: func() time.Time { return s.clock },
	}); err != nil {
		s.t.Fatal(err)
	}
	if _, err := s.mgr.Recover(ctx); err != nil {
		s.t.Fatal(err)
	}
	jm, err := jobs.New(jobs.Options{Catalog: s.cat})
	if err != nil {
		s.t.Fatal(err)
	}
	s.buf = ingest.NewBuffer(1 << 20)
	web := ingest.NewExtractor(ingest.SourceSpec{Name: "web", Extract: map[string][]string{"timestamp": {"ts"}, "message": {"msg"}, "service": {"svc"}}})
	reg := facets.New(facets.Options{Catalog: s.cat})
	if err := reg.Load(ctx, config.Defaults()); err != nil {
		s.t.Fatal(err)
	}
	exec := query.NewExecutor(s.cat, s.mgr, log)
	srv := api.New(api.Options{
		Logger: log, Buffer: s.buf, Metrics: metrics.New(metrics.Options{FillRatio: s.buf.FillRatio}), Catalog: s.cat,
		IngestAuth: ingesttoken.StaticPublished(map[string]*ingest.Extractor{"web": web}, nil),
		Executor:   exec, MaxTimeRange: 24 * time.Hour,
		ArchiveBackend: s.backend, Jobs: jm, DataDir: s.dir, RehydrationTTL: 24 * time.Hour, SegmentWindow: time.Hour, Facets: reg,
	})
	page, err := ui.New(ui.Options{Logger: log, Catalog: s.cat, Executor: exec, Facets: reg, ArchiveBackend: s.backend, Jobs: jm, DataDir: s.dir})
	if err != nil {
		s.t.Fatal(err)
	}
	page.Register(srv.Router())
	s.h = srv.Handler()
}

func (s *server435) stop() { _ = s.mgr.Close(); _ = s.cat.Close() }

func (s *server435) call(method, target, contentType string, body io.Reader, want int) string {
	s.t.Helper()
	req := httptest.NewRequest(method, target, body)
	req.Header.Set("Content-Type", contentType)
	rr := httptest.NewRecorder()
	s.h.ServeHTTP(rr, req)
	if rr.Code != want {
		s.t.Fatalf("%s %s: %d %s, want %d", method, target, rr.Code, rr.Body, want)
	}
	return rr.Body.String()
}

func (s *server435) post(target, body string, want int) string {
	s.t.Helper()
	return s.call(http.MethodPost, target, "application/json", strings.NewReader(body), want)
}

// job runs the archive or rehydrate body asks for to its end, and checks
// it takes in the segments want.
func (s *server435) job(target, body string, want ...string) {
	s.t.Helper()
	var started struct {
		JobID    string   `json:"job_id"`
		Segments []string `json:"segments"`
	}
	if err := json.Unmarshal([]byte(s.post(target, body, http.StatusAccepted)), &started); err != nil {
		s.t.Fatal(err)
	}
	slices.Sort(started.Segments)
	if !slices.Equal(started.Segments, want) {
		s.t.Errorf("%s %s takes %v, want %v", target, body, started.Segments, want)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		j, err := s.cat.GetJob(context.Background(), started.JobID)
		switch {
		case err != nil:
			s.t.Fatal(err)
		case j.State == catalog.JobStateCompleted:
			return
		case j.State != catalog.JobStatePending && j.State != catalog.JobStateRunning:
			s.t.Fatalf("%s: %s: %s", target, j.State, j.ErrorJSON.String)
		case time.Now().After(deadline):
			s.t.Fatalf("%s: still %s", target, j.State)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// archiveAndDrop archives the segments and lets retention delete their
// local copies.
func (s *server435) archiveAndDrop(ids ...string) {
	s.t.Helper()
	for _, id := range ids {
		s.job("/api/archive", `{"segment_id":"`+id+`"}`, id)
	}
	ret, err := retention.New(retention.Options{Catalog: s.cat, MaxAge: 24 * time.Hour, Now: func() time.Time { return s.clock.AddDate(0, 0, 3) }})
	if err != nil {
		s.t.Fatal(err)
	}
	if res, err := ret.Run(context.Background(), false); err != nil || len(res.Actions) != len(ids) {
		s.t.Fatalf("retention: %+v %v", res, err)
	}
}

// ingestAndSeal sends an event at ts and one of the segment's hour.
func (s *server435) ingestAndSeal(ts string) {
	s.t.Helper()
	s.ingest(`{"ts":"`+ts+`","msg":"far-off","svc":"far"}`, `{"ts":"2026-05-12T10:15:00Z","msg":"of the hour","svc":"near"}`)
	s.searches("open")
	s.seal()
}

func (s *server435) ingestAndSealLines(lines ...string) {
	s.t.Helper()
	s.ingest(lines...)
	s.seal()
}

func (s *server435) ingest(lines ...string) {
	s.t.Helper()
	s.call(http.MethodPost, "/ingest/web", "application/x-ndjson", strings.NewReader(strings.Join(lines, "\n")+"\n"), http.StatusAccepted)
	if err := s.mgr.Flush(context.Background(), s.buf.Drain(10)); err != nil {
		s.t.Fatal(err)
	}
}

func (s *server435) seal() {
	s.t.Helper()
	s.clock = s.clock.Add(time.Hour)
	if ids, err := s.mgr.SealOnce(context.Background()); err != nil || len(ids) != 1 {
		s.t.Fatalf("seal: %v %v", ids, err)
	}
}

// searches checks every read of the segment's hour finds its event.
func (s *server435) searches(when string) {
	s.t.Helper()
	const hour = `{"time_range":{"from":"2026-05-12T10:00:00Z","to":"2026-05-12T11:00:00Z"}`
	for name, c := range map[string]struct{ got, want string }{
		"search":    {s.post("/api/query", hour+`,"facets":["service"]}`, http.StatusOK), `"message":"of the hour"`},
		"facet":     {s.post("/api/query", hour+`,"facets":["service"]}`, http.StatusOK), `"value":"near"`},
		"count":     {s.post("/api/query/count", hour+`}`, http.StatusOK), `"count":1`},
		"histogram": {s.post("/api/query/histogram", hour+`}`, http.StatusOK), `"total":1`},
		"export": {s.call(http.MethodGet, "/api/query/export?format=ndjson&from=2026-05-12T10:00:00Z&to=2026-05-12T11:00:00Z", "", nil, http.StatusOK),
			`"message":"of the hour"`},
		"segments": {s.call(http.MethodGet, "/api/segments", "", nil, http.StatusOK), `"` + id435 + `"`},
		"segments of the hour": {s.call(http.MethodGet, "/api/segments?"+url.Values{
			"from": {"2026-05-12T10:00:00Z"}, "to": {"2026-05-12T11:00:00Z"}}.Encode(), "", nil, http.StatusOK), `"` + id435 + `"`},
	} {
		if !strings.Contains(c.got, c.want) || strings.Contains(c.got, `"far-off"`) {
			s.t.Errorf("%s: %s: no %s in %s", when, name, c.want, c.got)
		}
	}
}

// stored returns the segment's bounds as the catalog holds them.
func (s *server435) stored() (start, end string) {
	s.t.Helper()
	if err := s.cat.DB().QueryRow(`SELECT CAST(time_start AS TEXT), CAST(time_end AS TEXT) FROM segments WHERE id = ?`, id435).Scan(&start, &end); err != nil {
		s.t.Fatal(err)
	}
	return start, end
}

// years435 are the far-off times, and a range each lies in.
var years435 = map[string]struct{ ts, from, to string }{
	"late":  {"9999-12-31T23:59:59-23:59", "9999-12-31T23:59:59Z", "9999-12-31T23:59:59-23:59"},
	"early": {"0000-01-01T00:00:00+23:59", "0000-01-01T00:00:00+23:59", "0000-01-01T00:00:00Z"},
	"unset": {"0001-01-01T00:00:00Z", "0000-12-31T12:00:00Z", "0001-01-01T12:00:00Z"},
}

// #435: a segment that holds an event of a far-off year is found by
// every read of its own hour, archived, dropped by retention, brought
// back and imported.
func TestEventYears435_SegmentLives(t *testing.T) {
	for name, y := range years435 {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := new435(t)
			s.ingestAndSeal(y.ts)
			s.searches("sealed")
			if got := s.post("/api/query", `{"time_range":{"from":"`+y.from+`","to":"`+y.to+`"}}`, http.StatusOK); !strings.Contains(got, `"message":"far-off"`) {
				t.Errorf("the event itself is not found over its own time: %s", got)
			}
			s.stop()
			s.start()
			s.searches("restarted")

			s.archiveAndDrop(id435)
			near := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
			archived, err := s.cat.ArchivedOnlyInRange(ctx, near, near.Add(time.Hour))
			if err != nil || len(archived) != 1 {
				t.Errorf("the banner's archived segments: %+v %v", archived, err)
			}
			s.job("/api/rehydrate", `{"time_range":{"from":"2026-05-12T10:00:00Z","to":"2026-05-12T11:00:00Z"}}`, id435)
			s.searches("rehydrated")

			// The archive's own files, imported into a server without the segment.
			other := new435(t)
			var form bytes.Buffer
			mw := multipart.NewWriter(&form)
			for _, part := range []string{"parquet", "manifest"} {
				w, err := mw.CreateFormFile(part, part)
				if err != nil {
					t.Fatal(err)
				}
				b, err := os.ReadFile(filepath.Join(s.store, id435+"."+part))
				if err != nil {
					t.Fatal(err)
				}
				_, _ = w.Write(b)
			}
			_ = mw.Close()
			other.clock = s.clock
			other.call(http.MethodPost, "/api/import", mw.FormDataContentType(), &form, http.StatusCreated)
			other.searches("imported")
		})
	}
}

// #435: a row an earlier version sealed holds the event's own year. The
// first start repairs it.
func TestEventYears435_UpgradeRepairsRow(t *testing.T) {
	for name, y := range years435 {
		t.Run(name, func(t *testing.T) {
			s := new435(t)
			s.ingestAndSeal(y.ts)
			wantStart, wantEnd := s.stored()
			at, err := time.Parse(time.RFC3339, y.ts)
			if err != nil {
				t.Fatal(err)
			}
			near := time.Date(2026, 5, 12, 10, 15, 0, 0, time.UTC)
			lo, hi := at, near
			if near.Before(at) {
				lo, hi = near, at
			}
			if _, err := s.cat.DB().Exec(`UPDATE segments SET time_start = ?, time_end = ? WHERE id = ?`, lo.UTC(), hi.UTC(), id435); err != nil {
				t.Fatal(err)
			}
			s.stop()
			s.start()
			if start, end := s.stored(); start != wantStart || end != wantEnd {
				t.Errorf("stored %s to %s, want %s to %s", start, end, wantStart, wantEnd)
			}
			s.searches("upgraded")
		})
	}
}

// eventID searches [from, to] and returns the id of the event msg.
func (s *server435) eventID(from, to, msg string) string {
	s.t.Helper()
	var out struct {
		Events []struct{ ID, Message string }
	}
	if err := json.Unmarshal([]byte(s.post("/api/query", `{"time_range":{"from":"`+from+`","to":"`+to+`"}}`, http.StatusOK)), &out); err != nil {
		s.t.Fatal(err)
	}
	for _, ev := range out.Events {
		if ev.Message == msg {
			return ev.ID
		}
	}
	s.t.Fatalf("no event %q from %s to %s: %+v", msg, from, to, out)
	return ""
}

// #435: the page and the 409 of an archived event offer its own segment,
// also when that segment holds an event of a far-off year. The range they
// give brings the event back.
func TestEventYears435_ArchivedEventRange(t *testing.T) {
	for name, y := range years435 {
		for _, far := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/far=%v", name, far), func(t *testing.T) {
				s := new435(t)
				from, to, msg := "2026-05-12T10:00:00Z", "2026-05-12T11:00:00Z", "of the hour"
				if far {
					from, to, msg = y.from, y.to, "far-off"
				}
				ids := []string{"202605120900", id435, "202605121100"}
				s.clock = s.clock.Add(-time.Hour)
				s.ingestAndSealLines(`{"ts":"2026-05-12T09:15:00Z","msg":"before"}`)
				s.ingestAndSeal(y.ts)
				s.ingestAndSealLines(`{"ts":"2026-05-12T11:15:00Z","msg":"after"}`)
				id := s.eventID(from, to, msg)
				s.archiveAndDrop(ids...)

				var gone struct {
					Error struct {
						Code    string
						Details struct{ From, To string }
					}
				}
				if err := json.Unmarshal([]byte(s.call(http.MethodGet, "/api/events/"+id, "", nil, http.StatusConflict)), &gone); err != nil || gone.Error.Code != "event_archived" {
					t.Fatalf("%+v %v", gone, err)
				}
				page := s.call(http.MethodGet, "/ui/event/"+id, "", nil, http.StatusOK)
				attr := func(name string) string {
					_, rest, _ := strings.Cut(page, name+`="`)
					v, _, _ := strings.Cut(rest, `"`)
					return html.UnescapeString(v)
				}
				offered, _ := json.Marshal(map[string]any{"time_range": map[string]string{"from": attr("data-from"), "to": attr("data-to")}})
				if !far && !strings.Contains(page, "May 12 10:15") {
					t.Errorf("the page does not name the event's minute: %s", page)
				}
				s.job("/api/rehydrate", string(offered), id435)
				s.job("/api/rehydrate", `{"time_range":{"from":"`+gone.Error.Details.From+`","to":"`+gone.Error.Details.To+`"}}`, id435)
				if got := s.call(http.MethodGet, "/api/events/"+id, "", nil, http.StatusOK); !strings.Contains(got, msg) {
					t.Errorf("the event after the rehydrate: %s", got)
				}
			})
		}
	}
}

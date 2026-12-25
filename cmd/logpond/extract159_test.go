package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
)

// sample159Runner answers searches from a function and keeps the
// requests.
type sample159Runner struct {
	reqs []query.Request
	run  func(req query.Request) (query.Response, error)
}

func (r *sample159Runner) Run(_ context.Context, req query.Request) (query.Response, error) {
	r.reqs = append(r.reqs, req)
	return r.run(req)
}

func events159(n int) []query.ResultEvent {
	out := make([]query.ResultEvent, n)
	for i := range out {
		raw := `{"msg":"x"}`
		out[i] = query.ResultEvent{Raw: raw, RawBytes: int64(len(raw)), Timestamp: time.Unix(int64(1000+i), 0)}
	}
	return out
}

func queryCount159(t *testing.T, m *metrics.Metrics) uint64 {
	t.Helper()
	var out dto.Metric
	if err := m.QueryDuration.Write(&out); err != nil {
		t.Fatal(err)
	}
	return out.GetHistogram().GetSampleCount()
}

func TestExtractSampler159(t *testing.T) {
	m := metrics.New(metrics.Options{})
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	day, week := 24*time.Hour, 7*24*time.Hour
	r := &sample159Runner{}
	s := newExtractSampler(r, 0, m)
	s.now = func() time.Time { return now }

	// Enough in the last day: one search, pinned to 24h.
	r.run = func(query.Request) (query.Response, error) { return query.Response{Events: events159(3)}, nil }
	out, pin, err := s.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{})
	if err != nil || len(out) != 3 || pin.Window != extraction.Window24h || !pin.To.Equal(now) || len(r.reqs) != 1 {
		t.Fatalf("fresh = %v %+v %v, %d searches", out, pin, err, len(r.reqs))
	}
	req := r.reqs[0]
	leaf, ok := req.Filter.(query.Leaf)
	if !ok || leaf.Field != "source" || leaf.Value != "web" || req.Limit != 3 || !req.To.Equal(now) || req.To.Sub(req.From) != day || req.DisplayLimit != 100 {
		t.Fatalf("request = %+v", req)
	}
	if out[0].Raw != `{"msg":"x"}` || out[0].Timestamp.IsZero() {
		t.Fatalf("sample = %+v", out[0])
	}
	if got := queryCount159(t, m); got != 1 {
		t.Fatalf("query duration observed %d times, want 1", got)
	}

	// Too few in the last day: the last 7 days are searched too.
	r.reqs = nil
	r.run = func(req query.Request) (query.Response, error) {
		if req.To.Sub(req.From) == day {
			return query.Response{Events: events159(1)}, nil
		}
		return query.Response{Events: events159(2)}, nil
	}
	out, pin, _ = s.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{})
	if len(out) != 2 || pin.Window != extraction.Window7d || len(r.reqs) != 2 || r.reqs[1].To.Sub(r.reqs[1].From) != week {
		t.Fatalf("7d probe = %d samples %+v, %d searches", len(out), pin, len(r.reqs))
	}
	// Nothing at all: the pin says none.
	r.run = func(query.Request) (query.Response, error) { return query.Response{}, nil }
	if out, pin, err := s.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{}); len(out) != 0 || pin.Window != extraction.WindowNone || err != nil {
		t.Fatalf("empty = %v %+v %v", out, pin, err)
	}

	// A pin runs exactly one search for its window and bound.
	r.reqs = nil
	to := now.Add(-time.Hour)
	r.run = func(query.Request) (query.Response, error) { return query.Response{Events: events159(1)}, nil }
	out, pin, _ = s.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{To: to, Window: extraction.Window7d})
	if len(out) != 1 || len(r.reqs) != 1 || !r.reqs[0].To.Equal(to) || r.reqs[0].To.Sub(r.reqs[0].From) != week || pin.Window != extraction.Window7d || !pin.To.Equal(to) {
		t.Fatalf("pinned = %d samples, %d searches, %+v", len(out), len(r.reqs), pin)
	}

	// A line the display limit cut is listed as too large, without text.
	r.run = func(query.Request) (query.Response, error) {
		evs := events159(2)
		evs[0].Raw, evs[0].RawBytes = `{"msg":`, 500
		return query.Response{Events: evs}, nil
	}
	out, _, _ = s.Latest(context.Background(), "web", 2, 7, extraction.SamplePin{})
	if len(out) != 2 || !out[0].TooLarge || out[0].Raw != "" || out[1].TooLarge {
		t.Fatalf("cut line = %+v", out)
	}

	// Segments that couldn't be read: the events that could come back
	// with the error. A failed search returns the error alone.
	r.run = func(query.Request) (query.Response, error) {
		return query.Response{Events: events159(3), Unavailable: []string{"seg"}}, nil
	}
	if out, _, err := s.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{}); !errors.Is(err, extraction.ErrSamplesUnavailable) || len(out) != 3 {
		t.Fatalf("unavailable = %d %v", len(out), err)
	}
	r.run = func(query.Request) (query.Response, error) {
		return query.Response{Events: events159(3), TooLarge: []query.TooLargeSegment{{}}}, nil
	}
	if out, _, err := s.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{}); !errors.Is(err, extraction.ErrSamplesTooLarge) || len(out) != 3 {
		t.Fatalf("too large = %d %v", len(out), err)
	}
	boom := errors.New("boom")
	r.run = func(query.Request) (query.Response, error) { return query.Response{}, boom }
	if out, _, err := s.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{}); !errors.Is(err, boom) || len(out) != 0 {
		t.Fatalf("failed = %d %v", len(out), err)
	}

	// query.max_time_range narrows the windows.
	r.reqs = nil
	narrow := newExtractSampler(r, time.Hour, nil)
	narrow.now = func() time.Time { return now }
	r.run = func(query.Request) (query.Response, error) { return query.Response{Events: events159(3)}, nil }
	if _, _, err := narrow.Latest(context.Background(), "web", 3, 100, extraction.SamplePin{}); err != nil || r.reqs[0].To.Sub(r.reqs[0].From) != time.Hour {
		t.Fatalf("narrow window = %v %v", r.reqs[0].To.Sub(r.reqs[0].From), err)
	}

	// A canceled search is not observed.
	before := queryCount159(t, m)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.run = func(query.Request) (query.Response, error) { return query.Response{}, context.Canceled }
	_, _, _ = s.Latest(ctx, "web", 3, 100, extraction.SamplePin{})
	if got := queryCount159(t, m); got != before {
		t.Fatalf("a canceled search was observed")
	}
}

const src159Open = `sources:
  - name: web
    extract:
      message: [msg]
`

// UI rules survive a reload; a field the config starts to set wins and
// the UI rule is kept as a conflict; a dry run changes nothing.
func TestReload159_UIRulesAndConfig(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src159Open)
		ctx := context.Background()
		if _, err := h.ext.Save(ctx, "", "web", 0, map[string][]string{"service": {"app"}}); err != nil {
			t.Fatal(err)
		}
		line := `{"msg":"hi","app":"ui","svc":"config"}`
		if _, evs := h.ingest(t, "web", "", line); len(evs) != 1 || evs[0].Service != "ui" || evs[0].Message != "hi" {
			t.Fatalf("after a save: %+v", evs)
		}

		// A reload that doesn't touch the field keeps the UI rule.
		h.write(t, src159Open+"  - name: other\n")
		mustReload(t, reload, h)
		if _, evs := h.ingest(t, "web", "", line); len(evs) != 1 || evs[0].Service != "ui" {
			t.Fatalf("after an unrelated reload: %+v", evs)
		}

		// A dry run of a config that sets the field changes nothing.
		withService := strings.Replace(src159Open, "message: [msg]", "message: [msg]\n      service: [svc]", 1)
		h.write(t, withService)
		if rr := h.post(t, `{"dry_run": true}`); rr.Code != http.StatusOK || !slices.Contains(changedFields(t, rr.Body.String()), "sources") {
			t.Fatalf("dry run: %d %s", rr.Code, rr.Body)
		}
		if _, evs := h.ingest(t, "web", "", line); len(evs) != 1 || evs[0].Service != "ui" {
			t.Fatalf("after a dry run: %+v", evs)
		}
		if v, _ := h.ext.View("web"); v.Conflicts != 0 {
			t.Fatalf("a dry run made a conflict: %+v", v)
		}

		// The real reload: the config wins and the rule is a conflict.
		mustReload(t, reload, h)
		if _, evs := h.ingest(t, "web", "", line); len(evs) != 1 || evs[0].Service != "config" {
			t.Fatalf("after the config took the field: %+v", evs)
		}
		v, ok := h.ext.View("web")
		if f := v.Field("service"); !ok || v.Conflicts != 1 || !f.Ignored || f.Origin != extraction.OriginConfig || !slices.Equal(f.UIPaths, []string{"app"}) {
			t.Fatalf("view = %+v", v)
		}

		// The config lets go again: the UI rule applies again.
		h.write(t, src159Open)
		mustReload(t, reload, h)
		if _, evs := h.ingest(t, "web", "", line); len(evs) != 1 || evs[0].Service != "ui" {
			t.Fatalf("after the config dropped the field: %+v", evs)
		}

		// The source leaves the config: its rules are kept, inactive.
		h.write(t, "sources:\n  - name: other\n")
		mustReload(t, reload, h)
		if code := h.code(t, "web", ""); code != http.StatusNotFound {
			t.Fatalf("removed source: %d", code)
		}
		if !slices.Contains(h.ext.Orphans(), "web") {
			t.Fatalf("orphans = %v", h.ext.Orphans())
		}
	})
}

// A rules save republishes through the ingest token registry with the
// unchanged config. With real registries: the tokens keep matching with
// the same requirement, a token's last use is kept, nothing is logged
// about token requirements, and exactly one Published reaches the sink.
func TestExtract159_SaveKeepsTokenState(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, "sources:\n  - name: web\n  - name: locked\n    ingest_tokens: [lpk_live_configtoken]\n")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	ext := extraction.NewRegistry(cat, logger)
	if err := ext.Load(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	tokens := ingesttoken.NewRegistry(cat, logger, nil)
	if err := tokens.Load(ctx, cfg, ext.Extractors()); err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	srv := api.New(api.Options{Logger: logger, Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}), IngestAuth: tokens.Published()})
	published := 0
	tokens.SetSink(func(p *ingesttoken.Published) {
		published++
		srv.SetSources(p)
	})
	ext.SetPublish(tokens.ApplyConfig)

	created, err := tokens.Create(ctx, "", "web", "collector")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tokens.SetRequire(ctx, "", "web", true); err != nil {
		t.Fatal(err)
	}
	send := func(source, token string) (int, []ingest.Event) {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/ingest/"+source, strings.NewReader(`{"msg":"hi"}`))
		req.Header.Set("Content-Type", "application/x-ndjson")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		srv.Handler().ServeHTTP(rr, req)
		return rr.Code, buf.Drain(10)
	}
	if code, evs := send("web", created.Secret); code != http.StatusAccepted || len(evs) != 1 || evs[0].Message != "" {
		t.Fatalf("before the save: %d %+v", code, evs)
	}
	lastUsed := func() *time.Time {
		v, _ := tokens.Source("web")
		if len(v.Tokens) != 1 {
			t.Fatalf("tokens = %+v", v.Tokens)
		}
		return v.Tokens[0].LastUsedAt
	}
	used := lastUsed()
	if used == nil {
		t.Fatal("the token has no last use")
	}

	logs.Reset()
	before := published
	if _, err := ext.Save(ctx, "", "web", 0, map[string][]string{"message": {"msg"}}); err != nil {
		t.Fatal(err)
	}
	if published != before+1 {
		t.Fatalf("a save published %d times, want 1", published-before)
	}
	if code, evs := send("web", created.Secret); code != http.StatusAccepted || len(evs) != 1 || evs[0].Message != "hi" {
		t.Fatalf("after the save, with the token: %d %+v", code, evs)
	}
	if code, _ := send("web", ""); code != http.StatusUnauthorized {
		t.Fatalf("after the save, without a token: %d", code)
	}
	if code, _ := send("locked", "lpk_live_configtoken"); code != http.StatusAccepted {
		t.Fatalf("after the save, the config token: %d", code)
	}
	if code, _ := send("locked", ""); code != http.StatusUnauthorized {
		t.Fatalf("after the save, locked without a token: %d", code)
	}
	if v, _ := tokens.Source("web"); !v.RequireToken {
		t.Fatalf("web stopped requiring a token: %+v", v)
	}
	if got := lastUsed(); got == nil || got.Before(*used) {
		t.Fatalf("last used went from %v to %v", used, got)
	}
	if strings.Contains(logs.String(), "requires a token") {
		t.Fatalf("the save logged a token change: %s", logs.String())
	}
}

// Saves, reloads and token changes at once: no race, no deadlock, and
// ingest always sees a whole set of rules.
func TestReload159_ThreeWriters(t *testing.T) {
	h := setup197(t, src159Open)
	ctx := context.Background()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	run := func(fn func(i int)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					fn(i)
				}
			}
		}()
	}
	run(func(i int) {
		v, _ := h.ext.View("web")
		paths := []string{"app"}
		if i%2 == 1 {
			paths = []string{"svc"}
		}
		// A stale revision now and then is fine: the reload goroutine
		// doesn't write versions, so most saves land.
		_, _ = h.ext.Save(ctx, "", "web", v.Revision, map[string][]string{"service": paths})
	})
	run(func(int) { h.r.ReloadFromSignal(ctx) })
	run(func(i int) {
		on := i%2 == 0
		_, _, _ = h.tokens.SetRequire(ctx, "", "web", on)
	})
	deadline := time.After(300 * time.Millisecond)
	line := `{"msg":"hi","app":"a","svc":"s"}`
loop:
	for {
		select {
		case <-deadline:
			break loop
		default:
		}
		code, evs := h.ingest(t, "web", "", line)
		if code == http.StatusUnauthorized {
			continue
		}
		if code != http.StatusAccepted || len(evs) != 1 || evs[0].Message != "hi" || (evs[0].Service != "" && evs[0].Service != "a" && evs[0].Service != "s") {
			close(stop)
			wg.Wait()
			t.Fatalf("ingest = %d %+v", code, evs)
		}
	}
	close(stop)
	wg.Wait()
	if _, _, err := h.tokens.SetRequire(ctx, "", "web", false); err != nil {
		t.Fatal(err)
	}
	v, _ := h.ext.View("web")
	want := v.Field("service").Paths[0]
	_, evs := h.ingest(t, "web", "", line)
	if len(evs) != 1 || (want == "app") != (evs[0].Service == "a") {
		t.Fatalf("after the writers: rule %q, event %+v", want, evs)
	}
}

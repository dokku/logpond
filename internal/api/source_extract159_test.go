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

	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
)

// extract159Sampler hands out fixed lines and counts its searches.
type extract159Sampler struct {
	lines []string
	err   error
	calls int
}

func (s *extract159Sampler) Latest(_ context.Context, _ string, n, _ int, pin extraction.SamplePin) ([]extraction.Sample, extraction.SamplePin, error) {
	s.calls++
	if pin.IsZero() {
		pin = extraction.SamplePin{To: time.Now().UTC(), Window: extraction.Window24h}
	}
	var out []extraction.Sample
	for i, l := range s.lines {
		if i == n {
			break
		}
		out = append(out, extraction.Sample{Raw: l, Timestamp: pin.To})
	}
	return out, pin, s.err
}

type extract159Env struct {
	*auth157Env
	ext     *extraction.Registry
	tokens  *ingesttoken.Registry
	buf     *ingest.Buffer
	sampler *extract159Sampler
	cfg     *config.Config
}

// extract159NewServer wires the API as main does: the extraction
// registry builds the extractors and publishes them through the ingest
// token registry. default has timestamp set by the config; web has no
// extract block.
func extract159NewServer(t *testing.T, authOn bool) *extract159Env {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	c := config.Defaults()
	c.Sources = []config.Source{
		{Name: "default", Extract: map[string][]string{"timestamp": {"ts"}}},
		{Name: "web"},
	}
	rec := audittest.NewWithCatalog(t, cat)
	buf := ingest.NewBuffer(1 << 20)
	m := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	var svc *auth.Service
	if authOn {
		c.Auth.Enabled = true
		c.Auth.BootstrapAdmin = "admin:" + auth157AdminPW
		svc, err = auth.New(ctx, auth.Options{Config: c.Auth, Catalog: cat, Audit: rec.Recorder, Failures: m.AuthFailuresTotal})
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.Bootstrap(ctx); err != nil {
			t.Fatal(err)
		}
	}
	ext := extraction.NewRegistry(cat, nil)
	if err := ext.Load(ctx, c); err != nil {
		t.Fatal(err)
	}
	reg := ingesttoken.NewRegistry(cat, nil, nil)
	if err := reg.Load(ctx, c, ext.Extractors()); err != nil {
		t.Fatal(err)
	}
	sampler := &extract159Sampler{lines: []string{
		`{"ts":"2026-01-02T03:04:05Z","msg":"one","app":"api"}`,
		`{"ts":"2026-01-02T03:04:06Z","message":"two"}`,
	}}
	srv := New(Options{Buffer: buf, Metrics: m, IngestAuth: reg.Published(), IngestTokens: reg, Catalog: cat,
		Auth: svc, Audit: rec.Recorder, Extraction: ext, ExtractSampler: sampler})
	reg.SetSink(srv.SetSources)
	ext.SetPublish(reg.ApplyConfig)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &extract159Env{auth157Env: &auth157Env{t: t, srv: srv, ts: ts, svc: svc, cat: cat, rec: rec, cfg: c.Auth, meta: m},
		ext: ext, tokens: reg, buf: buf, sampler: sampler, cfg: c}
}

// ingestOne sends one line to default and returns the event it became.
func (e *extract159Env) ingestOne(line string) ingest.Event {
	e.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, e.ts.URL+"/ingest/default", bytes.NewBufferString(line))
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 202 {
		e.t.Fatalf("ingest = %d", resp.StatusCode)
	}
	evs := e.buf.Drain(10)
	if len(evs) != 1 {
		e.t.Fatalf("ingest buffered %d events", len(evs))
	}
	return evs[0]
}

const extract159Base = "/api/admin/sources/default/extract"

func TestExtract159_SaveAppliesToTheNextRequest(t *testing.T) {
	e := extract159NewServer(t, false)
	line := `{"ts":"2026-01-02T03:04:05Z","msg":"hello","app":"api"}`
	if ev := e.ingestOne(line); ev.Message != "" || ev.Service != "" {
		t.Fatalf("before a save: %+v", ev)
	}

	// The source's GET carries the rules, with no UI rule yet.
	st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/sources/default"})
	src := decode160[sourceDTO](t, body)
	if st != 200 || src.Extract == nil || src.Extract.Revision != 0 {
		t.Fatalf("source = %d %s", st, body)
	}
	if f := src.Extract.Fields["timestamp"]; f.Origin != "config" || f.ConfigOrigin != "file" || len(f.Paths) != 1 || f.UIPaths != nil {
		t.Fatalf("timestamp = %+v", f)
	}
	if f := src.Extract.Fields["message"]; f.Origin != "none" || f.UIPaths != nil {
		t.Fatalf("message = %+v", f)
	}

	st, body, _ = e.do(auth157Req{method: "PUT", path: extract159Base, body: `{"revision":0,"fields":{"message":["msg"],"service":["app"]}}`})
	src = decode160[sourceDTO](t, body)
	if st != 200 || src.Extract.Revision != 1 || src.Extract.Fields["message"].Origin != "ui" {
		t.Fatalf("save = %d %s", st, body)
	}
	if ev := e.ingestOne(line); ev.Message != "hello" || ev.Service != "api" {
		t.Fatalf("after a save: %+v", ev)
	}

	// A stale revision, a config field and a bad path are refused, and
	// ingest keeps the saved rules.
	for _, c := range []struct {
		body   string
		status int
		code   string
	}{
		{`{"revision":0,"fields":{"message":["m"]}}`, 409, "extract_stale"},
		{`{"revision":1,"fields":{"timestamp":["t"]}}`, 409, "config_conflict"},
		{`{"revision":1,"fields":{"message":["a..b"]}}`, 400, "bad_request"},
		{`{"revision":1,"fields":{"nope":["a"]}}`, 400, "bad_request"},
		{`{"fields":{"message":["m"]}}`, 400, "bad_request"},
	} {
		if st, body, _ := e.do(auth157Req{method: "PUT", path: extract159Base, body: c.body}); st != c.status || auth157Code(body) != c.code {
			t.Errorf("PUT %s = %d %s, want %d %s", c.body, st, body, c.status, c.code)
		}
	}
	// An unknown source is a 404 even with no revision given.
	for _, path := range []string{"/api/admin/sources/ghost/extract", "/api/admin/sources/ghost/extract/message"} {
		if st, body, _ := e.do(auth157Req{method: "DELETE", path: path}); st != 404 || auth157Code(body) != "unknown_source" {
			t.Errorf("DELETE %s = %d %s", path, st, body)
		}
	}
	// A reload that puts the source back before a delete is a 409.
	rec := httptest.NewRecorder()
	writeExtractError(rec, extraction.ErrConfigured)
	if rec.Code != 409 || !strings.Contains(rec.Body.String(), "config_conflict") {
		t.Errorf("ErrConfigured = %d %s", rec.Code, rec.Body.String())
	}
	if st, body, _ := e.do(auth157Req{method: "PUT", path: "/api/admin/sources/ghost/extract", body: `{"revision":0,"fields":{"message":["m"]}}`}); st != 404 || auth157Code(body) != "unknown_source" {
		t.Errorf("unknown source = %d %s", st, body)
	}
	if ev := e.ingestOne(line); ev.Message != "hello" {
		t.Fatalf("after refused saves: %+v", ev)
	}

	// Reset one field, then restore version 1.
	st, body, _ = e.do(auth157Req{method: "DELETE", path: extract159Base + "/service?revision=1"})
	if src = decode160[sourceDTO](t, body); st != 200 || src.Extract.Revision != 2 || src.Extract.Fields["service"].Origin != "none" {
		t.Fatalf("reset field = %d %s", st, body)
	}
	if ev := e.ingestOne(line); ev.Service != "" || ev.Message != "hello" {
		t.Fatalf("after a reset: %+v", ev)
	}
	st, body, _ = e.do(auth157Req{method: "POST", path: extract159Base + "/versions/1/restore", body: `{"revision":2}`})
	if src = decode160[sourceDTO](t, body); st != 200 || src.Extract.Revision != 3 || src.Extract.Fields["service"].Origin != "ui" {
		t.Fatalf("restore = %d %s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/versions/9/restore", body: `{"revision":3}`}); st != 404 || auth157Code(body) != "not_found" {
		t.Errorf("restore of a missing version = %d %s", st, body)
	}

	st, body, _ = e.do(auth157Req{method: "GET", path: extract159Base + "/versions"})
	var vs struct {
		Versions []extractVersionDTO `json:"versions"`
	}
	if err := json.Unmarshal([]byte(body), &vs); err != nil || st != 200 || len(vs.Versions) != 3 {
		t.Fatalf("versions = %d %s (%v)", st, body, err)
	}
	if v := vs.Versions[0]; v.Revision != 3 || !v.Current || v.Action != "restore" || v.RestoredFrom == nil || *v.RestoredFrom != 1 {
		t.Errorf("newest version = %+v", v)
	}

	// Reset everything.
	st, body, _ = e.do(auth157Req{method: "DELETE", path: extract159Base + "?revision=3"})
	if src = decode160[sourceDTO](t, body); st != 200 || src.Extract.Revision != 4 || src.Extract.Fields["message"].Origin != "none" {
		t.Fatalf("reset all = %d %s", st, body)
	}
	if ev := e.ingestOne(line); ev.Message != "" {
		t.Fatalf("after reset all: %+v", ev)
	}

	e.rec.Flush()
	got := map[string]int{}
	for _, r := range e.rec.Rows() {
		if strings.Contains(r.Action, "/") {
			t.Errorf("recorded under the route: %+v", r)
		}
		if r.TargetType != "source" && strings.HasPrefix(r.Action, "source.extract") {
			t.Errorf("target = %+v", r)
		}
		got[r.Action+" "+r.Outcome] += max(r.RepeatCount, 1)
	}
	for k, n := range map[string]int{
		"source.extract.update success": 1, "source.extract.update failure": 6,
		"source.extract.reset success": 2, "source.extract.restore success": 1, "source.extract.restore failure": 1,
	} {
		if got[k] != n {
			t.Errorf("audit rows %q = %d, want %d (all: %v)", k, got[k], n, got)
		}
	}
}

func TestExtract159_PreviewReadsAndLimits(t *testing.T) {
	e := extract159NewServer(t, false)
	st, body, hdr := e.do(auth157Req{method: "POST", path: extract159Base + "/preview",
		body: `{"fields":{"message":["msg","message"]},"events":["{\"msg\":\"SECRET-MARKER\"}","nope"]}`})
	if st != 200 || hdr.Get("Cache-Control") != "no-store" {
		t.Fatalf("preview = %d %s %v", st, body, hdr)
	}
	res := decode160[previewExtractResponse](t, body)
	if res.Sample.Count != 2 || res.Sample.Window != "24h" || res.Sample.To == nil || len(res.Events) != 4 {
		t.Fatalf("preview = %s", body)
	}
	if f := res.Fields["message"]; f.Matched != 3 || f.Total != 3 || f.MatchedBefore != 0 || f.TotalBefore != 2 || f.Paths[0].Hits != 2 || f.Paths[1].Hits != 1 {
		t.Errorf("message = %+v", f)
	}
	if res.Totals.Changed != 2 || !res.Events[0].Changed || res.Events[3].Error == "" || !res.Events[2].Pasted || res.Events[2].Fields["message"].Before != nil {
		t.Errorf("events = %s", body)
	}

	// The pin comes back and a second call with it runs one search.
	calls := e.sampler.calls
	pin := fmt.Sprintf(`{"fields":{},"sample":{"to":%q,"window":"24h"}}`, *res.Sample.To)
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: pin}); st != 200 || e.sampler.calls != calls+1 {
		t.Fatalf("pinned preview = %d %s, %d searches", st, body, e.sampler.calls-calls)
	}
	// A pin that doesn't parse is replaced, and the answer says so.
	_, body, _ = e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: `{"sample":{"to":"yesterday","window":"1y"}}`})
	if res := decode160[previewExtractResponse](t, body); !res.Sample.Repinned || res.Sample.Window != "24h" {
		t.Errorf("bad pin = %s", body)
	}

	// A failed stored search still answers with the pasted lines.
	e.sampler.err = extraction.ErrSamplesUnavailable
	_, body, _ = e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: `{"events":["{\"msg\":\"x\"}"]}`})
	if res := decode160[previewExtractResponse](t, body); !strings.Contains(res.SamplesError, "unavailable") || len(res.Events) != 3 {
		t.Errorf("unavailable = %s", body)
	}
	e.sampler.err = nil

	// 256 KiB of lines made of \" pairs is inside the limit, though the
	// body is twice that; one byte more is a 400 that names the limit.
	quotes := func(n int) string {
		lines := make([]string, 0, 4)
		per := n / 4
		for i := range 4 {
			size := per
			if i == 3 {
				size = n - 3*per
			}
			lines = append(lines, strings.Repeat(`"`, size))
		}
		b, _ := json.Marshal(map[string]any{"events": lines, "limit": 1})
		return string(b)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: quotes(extraction.MaxLinesBytes)}); st != 200 {
		t.Errorf("256 KiB of quotes = %d %.200s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: quotes(extraction.MaxLinesBytes + 1)}); st != 400 || !strings.Contains(body, "256") {
		t.Errorf("over 256 KiB = %d %.200s", st, body)
	}
	many, _ := json.Marshal(map[string]any{"events": make([]string, extraction.MaxLines+1)})
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: string(many)}); st != 400 || !strings.Contains(body, "50") {
		t.Errorf("51 lines = %d %.200s", st, body)
	}
	huge := `{"events":["` + strings.Repeat("a", maxExtractPreviewBody) + `"]}`
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: huge}); st != 413 || auth157Code(body) != "payload_too_large" {
		t.Errorf("over the body cap = %d %.200s", st, body)
	}
	for _, c := range []string{`{"fields":{"message":["m"]},"version":1}`, `{"limit":0}`, `{"limit":21}`, `{"fields":{"message":["a..b"]}}`} {
		if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: c}); st != 400 {
			t.Errorf("preview %s = %d %s", c, st, body)
		}
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: `{"version":3}`}); st != 404 || auth157Code(body) != "not_found" {
		t.Errorf("preview of a missing version = %d %s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/ghost/extract/preview", body: `{}`}); st != 404 || auth157Code(body) != "unknown_source" {
		t.Errorf("preview of an unknown source = %d %s", st, body)
	}

	// Nothing from a sample or a pasted line reaches the audit log, and
	// a preview is not recorded as a write.
	e.rec.Flush()
	for _, r := range e.rec.Rows() {
		if strings.Contains(fmt.Sprintf("%+v", r), "SECRET-MARKER") {
			t.Errorf("audit row holds pasted content: %+v", r)
		}
		if r.Outcome == "success" {
			t.Errorf("a preview was recorded as a change: %+v", r)
		}
	}
}

// With sign-in on: an admin API token, read-only included, can read and
// preview; writes need a browser session; a viewer gets 403; and a
// cross-origin preview with a session is refused.
func TestExtract159_Access(t *testing.T) {
	e := extract159NewServer(t, true)
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	_, body, _ := e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: `{"name":"ro","read_only":true}`, cookie: admin})
	ro := decode160[TokenDTO](t, body)
	_, body, _ = e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: `{"name":"rw"}`, cookie: admin})
	rw := decode160[TokenDTO](t, body)
	if !ro.ReadOnly || ro.Token == "" || rw.Token == "" {
		t.Fatalf("tokens = %+v %+v", ro, rw)
	}

	st, body, _ := e.do(auth157Req{method: "PUT", path: extract159Base, body: `{"revision":0,"fields":{"message":["msg"]}}`, cookie: admin})
	src := decode160[sourceDTO](t, body)
	if st != 200 || src.Extract.UpdatedBy == nil || src.Extract.UpdatedBy.Name != "admin" {
		t.Fatalf("session save = %d %s", st, body)
	}

	for _, tok := range []string{ro.Token, rw.Token} {
		if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: `{"fields":{"message":["message"]}}`, token: tok}); st != 200 {
			t.Errorf("preview with a token = %d %s", st, body)
		}
		if st, body, _ := e.do(auth157Req{method: "GET", path: extract159Base + "/versions", token: tok}); st != 200 {
			t.Errorf("versions with a token = %d %s", st, body)
		}
	}
	for _, q := range []auth157Req{
		{method: "PUT", path: extract159Base, body: `{"revision":1,"fields":{"message":["m"]}}`},
		{method: "DELETE", path: extract159Base + "/message?revision=1"},
		{method: "DELETE", path: extract159Base + "?revision=1"},
		{method: "POST", path: extract159Base + "/versions/1/restore", body: `{"revision":1}`},
	} {
		q.token = rw.Token
		if st, body, _ := e.do(q); st != 403 || auth157Code(body) != "session_required" {
			t.Errorf("%s %s with a token = %d %s", q.method, q.path, st, body)
		}
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: `{}`, cookie: admin,
		headers: map[string]string{"Origin": "https://evil.example", "Sec-Fetch-Site": "cross-site"}}); st != 403 || auth157Code(body) != "cross_origin" {
		t.Errorf("cross-origin preview = %d %s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: extract159Base + "/preview", body: `{}`}); st != 401 {
		t.Errorf("preview without credentials = %d %s", st, body)
	}

	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/users", cookie: admin,
		body: `{"username":"vee","kind":"person","role":"viewer","password":"temporary-pass-1"}`}); st != 201 {
		t.Fatalf("create viewer = %d %s", st, body)
	}
	e.clearMustChange("vee")
	viewer := e.auth157SignIn("vee", "temporary-pass-1")
	for _, q := range []auth157Req{
		{method: "GET", path: extract159Base + "/versions"},
		{method: "POST", path: extract159Base + "/preview", body: `{}`},
		{method: "PUT", path: extract159Base, body: `{"revision":1,"fields":{"message":["m"]}}`},
	} {
		q.cookie = viewer
		if st, body, _ := e.do(q); st != 403 || auth157Code(body) != "forbidden" {
			t.Errorf("viewer %s %s = %d %s", q.method, q.path, st, body)
		}
	}

	// The successful previews left no audit rows.
	e.rec.Flush()
	for _, r := range e.rec.Rows() {
		if r.Outcome == "success" && strings.Contains(r.Action, "preview") {
			t.Errorf("a preview was audited as a change: %+v", r)
		}
	}
}

// A source with stored rules that left the config is listed and read as
// "not in config" by the extraction side too, and its rules can be
// deleted.
func TestExtract159_SourceNotInConfig(t *testing.T) {
	e := extract159NewServer(t, false)
	if st, body, _ := e.do(auth157Req{method: "PUT", path: "/api/admin/sources/web/extract", body: `{"revision":0,"fields":{"message":["msg"]}}`}); st != 200 {
		t.Fatalf("save = %d %s", st, body)
	}
	next := *e.cfg
	next.Sources = e.cfg.Sources[:1]
	e.ext.ApplyConfig(&next)

	st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/sources"})
	var list struct {
		Sources []sourceDTO `json:"sources"`
	}
	if err := json.Unmarshal([]byte(body), &list); err != nil || st != 200 {
		t.Fatalf("list = %d %s", st, body)
	}
	var web *sourceDTO
	for i := range list.Sources {
		if list.Sources[i].Name == "web" {
			web = &list.Sources[i]
		}
	}
	if web == nil || web.Configured || web.Extract == nil || web.Extract.Revision != 1 {
		t.Fatalf("web in the list = %+v (%s)", web, body)
	}
	st, body, _ = e.do(auth157Req{method: "GET", path: "/api/admin/sources/web"})
	if one := decode160[sourceDTO](t, body); st != 200 || one.Configured || one.Extract == nil {
		t.Fatalf("web = %d %s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "PUT", path: "/api/admin/sources/web/extract", body: `{"revision":1,"fields":{"message":["m"]}}`}); st != 404 || auth157Code(body) != "unknown_source" {
		t.Errorf("save on a source not in config = %d %s", st, body)
	}
	// With the source out of the config, DELETE removes the stored rules.
	if st, body, _ := e.do(auth157Req{method: "DELETE", path: "/api/admin/sources/web/extract"}); st != 204 && st != 200 {
		t.Fatalf("delete = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/admin/sources/web"}); st != 404 {
		t.Errorf("web after the delete = %d", st)
	}
	e.rec.Flush()
	found := false
	for _, r := range e.rec.Rows() {
		if r.Action == "source.extract.delete" && r.Outcome == "success" {
			found = true
		}
	}
	if !found {
		t.Errorf("no source.extract.delete row in %+v", e.rec.Rows())
	}
}

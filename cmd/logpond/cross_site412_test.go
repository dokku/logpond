package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/ui"
	"github.com/dokku/logpond/internal/ws"
	"github.com/go-chi/chi/v5"
)

const (
	site412Listed = "logs.example.com"
	site412Token  = "lpk_live_412"
)

type site412Env struct {
	t      *testing.T
	router chi.Router
	ts     *httptest.Server
	rec    *audittest.Rec
	// cookie is an admin's session with sign-in on.
	cookie string
}

// site412NewEnv is main's router with sign-in off or on, one open source
// and one that requires a token.
func site412NewEnv(t *testing.T, signIn bool) *site412Env {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	rec := audittest.NewWithCatalog(t, cat)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := config.Defaults()
	c.Auth.Enabled = signIn
	c.Auth.AllowedHosts = []string{site412Listed}
	if signIn {
		c.Auth.BootstrapAdmin = "admin:correct horse battery"
	}
	svc, err := auth.New(ctx, auth.Options{Config: c.Auth, Catalog: cat, Audit: rec.Recorder, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	m := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	fanout := ingest.NewFanout()
	extractors := map[string]*ingest.Extractor{}
	for _, name := range []string{"open", "locked"} {
		extractors[name] = ingest.NewExtractor(ingest.SourceSpec{Name: name, Extract: map[string][]string{"message": {"message"}}})
	}
	srv, _, err := newRouter(routerDeps{
		API: api.Options{Logger: quiet, Buffer: buf, Metrics: m, Catalog: cat, Auth: svc, Audit: rec.Recorder, Fanout: fanout,
			IngestAuth: ingesttoken.StaticPublished(extractors, map[string][]string{"locked": {site412Token}}),
			LiveTail:   http.HandlerFunc(ws.New(ws.Options{Fanout: fanout, Logger: quiet}).Handle)},
		UI: ui.Options{Logger: quiet, Catalog: cat, Auth: svc, Audit: rec.Recorder},
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	e := &site412Env{t: t, router: srv.Router(), ts: ts, rec: rec}
	if signIn {
		if err := svc.Bootstrap(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.DB().Exec(`UPDATE users SET must_change_password = 0`); err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		if _, err := svc.SignIn(rr, httptest.NewRequest("POST", "/login", nil), "admin", "correct horse battery"); err != nil {
			t.Fatal(err)
		}
		e.cookie = rr.Header().Get("Set-Cookie")
	}
	return e
}

func (e *site412Env) do(method, path, host, body string, headers map[string]string) (int, string) {
	e.t.Helper()
	req, err := http.NewRequest(method, e.ts.URL+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	if host != "" {
		req.Host = host
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusSwitchingProtocols {
		return resp.StatusCode, ""
	}
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// site412Refused is the code a refusal carries: the API's error code, or
// what the text and page answers say.
func site412Refused(status int, body string) string {
	if status != http.StatusForbidden {
		return ""
	}
	var env struct {
		Error struct{ Code string } `json:"error"`
	}
	if json.Unmarshal([]byte(body), &env) == nil && env.Error.Code != "" {
		return env.Error.Code
	}
	switch {
	case strings.Contains(body, "cross-origin"):
		return "cross_origin"
	case strings.Contains(body, "auth.allowed_hosts"):
		return "host_not_allowed"
	}
	return "other"
}

type site412Sender struct {
	name    string
	host    string
	headers map[string]string
	// write, read and tail are the expected refusals with sign-in off.
	write, read, tail string
}

var site412Senders = []site412Sender{
	{"curl", "", nil, "", "", ""},
	{"curl, listed host", site412Listed, nil, "", "", ""},
	{"same origin", "", map[string]string{"Sec-Fetch-Site": "same-origin"}, "", "", ""},
	{"same origin, listed host, plain HTTP", site412Listed + ":8080", map[string]string{"Origin": "http://" + site412Listed + ":8080"}, "", "", ""},
	{"cross-site", "", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://evil.example"}, "cross_origin", "", "cross_origin"},
	{"cross-site, plain HTTP", site412Listed, map[string]string{"Origin": "http://evil.example"}, "cross_origin", "", "cross_origin"},
	{"same site, another origin", site412Listed, map[string]string{"Sec-Fetch-Site": "same-site", "Origin": "https://app.example.com"}, "cross_origin", "", "cross_origin"},
	{"Origin: null", "", map[string]string{"Origin": "null"}, "cross_origin", "", "cross_origin"},
	{"rebound host", "evil.example:8080", map[string]string{"Origin": "http://evil.example:8080"}, "host_not_allowed", "host_not_allowed", "host_not_allowed"},
	{"rebound host with fetch metadata", "evil.example", map[string]string{"Sec-Fetch-Site": "same-origin"}, "host_not_allowed", "host_not_allowed", "host_not_allowed"},
	{"rebound host, a read without headers", "evil.example", nil, "host_not_allowed", "host_not_allowed", "host_not_allowed"},
}

func site412With(h map[string]string, extra map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range h {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

var site412Upgrade = map[string]string{"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}

// TestCrossSite412_SignInOff sends each kind of request to each kind of
// route with sign-in off.
func TestCrossSite412_SignInOff(t *testing.T) {
	e := site412NewEnv(t, false)
	for _, s := range site412Senders {
		check := func(kind, want, method, path, body string, extra map[string]string, okStatus int) {
			t.Helper()
			st, b := e.do(method, path, s.host, body, site412With(s.headers, extra))
			if got := site412Refused(st, b); got != want || want == "" && st != okStatus {
				t.Errorf("%s: %s = %d %q, want %q (or %d): %.200s", s.name, kind, st, got, want, okStatus, b)
			}
		}
		check("API write", s.write, "POST", "/api/saved-queries", `{"name":"`+s.name+`","query":{"q":"","time_range":{"from":"now-1h","to":"now"}}}`, nil, 201)
		check("API POST that reads", s.write, "POST", "/api/parse-query", `{"q":"a"}`, nil, 200)
		check("UI form", s.write, "POST", "/ui/search-suggest", "", map[string]string{"Content-Type": "application/x-www-form-urlencoded", "HX-Request": "true"}, 200)
		check("API read", s.read, "GET", "/api/facet-sets", "", nil, 200)
		check("page", s.read, "GET", "/alerts", "", nil, 200)
		check("audit export", s.write, "GET", "/api/admin/audit/export", "", nil, 200)
		check("UI fragment", s.write, "GET", "/ui/admin/audit", "", map[string]string{"HX-Request": "true"}, 200)
		check("metrics", s.read, "GET", "/metrics", "", nil, 200)
		check("live tail, JSON", s.tail, "GET", "/api/query/stream", "", site412Upgrade, 101)
		check("live tail, UI", s.tail, "GET", "/ui/query/stream", "", site412Upgrade, 101)
		check("health check", "", "GET", "/healthz", "", nil, 200)

		// A log shipper sends neither header, so its host isn't checked.
		ingest := s.write
		if s.headers == nil {
			ingest = ""
		}
		check("ingest", ingest, "POST", "/ingest/open", `{"message":"hi"}`, nil, 202)
		check("ingest, unknown source", ingest, "POST", "/ingest/nope", `{"message":"hi"}`, nil, 404)
		check("ingest with a token", "", "POST", "/ingest/locked", `{"message":"hi"}`, map[string]string{"Authorization": "Bearer " + site412Token}, 202)
		check("ingest without the token it needs", "", "POST", "/ingest/locked", `{"message":"hi"}`, nil, 401)
	}
}

// TestCrossSite412_SignInOn: the host isn't checked. Without a session a
// request learns nothing whatever its headers say, and with one, writes
// and the live tail are refused from another site, as before #412.
// Ingest from another site is refused as with sign-in off.
func TestCrossSite412_SignInOn(t *testing.T) {
	e := site412NewEnv(t, true)
	for _, s := range site412Senders {
		check := func(kind string, want int, method, path, body string, extra map[string]string) {
			t.Helper()
			if st, b := e.do(method, path, s.host, body, site412With(s.headers, extra)); st != want {
				t.Errorf("%s: %s = %d, want %d: %.200s", s.name, kind, st, want, b)
			}
		}
		check("API write", 401, "POST", "/api/saved-queries", `{}`, nil)
		check("API read", 401, "GET", "/api/facet-sets", "", nil)
		check("live tail", 401, "GET", "/api/query/stream", "", site412Upgrade)
		session := map[string]string{"Cookie": e.cookie}
		want := func(refused string, ok int) int {
			if refused == "cross_origin" {
				return 403
			}
			return ok
		}
		check("API write, signed in", want(s.write, 201), "POST", "/api/saved-queries", `{"name":"`+s.name+`","query":{"q":"","time_range":{"from":"now-1h","to":"now"}}}`, session)
		check("UI form, signed in", want(s.write, 200), "POST", "/ui/search-suggest", "", site412With(session, map[string]string{"Content-Type": "application/x-www-form-urlencoded", "HX-Request": "true"}))
		check("API read, signed in", 200, "GET", "/api/facet-sets", "", session)
		check("audit export", 401, "GET", "/api/admin/audit/export", "", nil)
		check("audit export, signed in", want(s.write, 200), "GET", "/api/admin/audit/export", "", session)
		check("UI fragment, signed in", want(s.write, 200), "GET", "/ui/admin/audit", "", site412With(session, map[string]string{"HX-Request": "true"}))
		check("live tail, signed in", want(s.tail, 101), "GET", "/ui/query/stream", "", site412With(session, site412Upgrade))
		check("sign-in page", 200, "GET", "/login", "", nil)
		check("ingest", want(s.write, 202), "POST", "/ingest/open", `{"message":"hi"}`, nil)
		check("ingest with a token", 202, "POST", "/ingest/locked", `{"message":"hi"}`, map[string]string{"Authorization": "Bearer " + site412Token})
	}
}

var site412Param = regexp.MustCompile(`\{[^}]*\}|\*$`)

// TestCrossSite412_EveryRoute walks the routes main serves, so a new one
// is covered too: with sign-in off, each refuses a name that isn't
// listed, and each that isn't a plain read refuses another site, as do
// the reads that write or cost a search and the UI's fragments.
func TestCrossSite412_EveryRoute(t *testing.T) {
	e := site412NewEnv(t, false)
	n := 0
	err := chi.Walk(e.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		if pattern == "/healthz" || method == http.MethodConnect {
			return nil
		}
		n++
		path := site412Param.ReplaceAllString(pattern, "open")
		send := func(host string, headers map[string]string) (int, string) {
			req := httptest.NewRequest(method, path, nil)
			req.Host = host
			for k, v := range headers {
				req.Header.Set(k, v)
			}
			rr := httptest.NewRecorder()
			e.router.ServeHTTP(rr, req)
			return rr.Code, rr.Body.String()
		}
		if st, b := send("evil.example", map[string]string{"Origin": "http://evil.example"}); site412Refused(st, b) != "host_not_allowed" {
			t.Errorf("%s %s with a rebound host = %d %.200s", method, pattern, st, b)
		}
		want := "cross_origin"
		switch method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			if !site412CheckedGets[pattern] && !strings.HasPrefix(pattern, "/ui/") {
				want = ""
			}
		}
		for _, h := range []map[string]string{{"Origin": "http://evil.example"}, {"Sec-Fetch-Site": "same-site"}} {
			if st, b := send("localhost", h); site412Refused(st, b) != want {
				t.Errorf("%s %s with %v = %d %.200s, want %q", method, pattern, h, st, b, want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n < 100 {
		t.Errorf("walked %d routes", n)
	}
}

// TestCrossSite412_Pages: another site can link to every page but not
// load it any other way, with sign-in off and on.
func TestCrossSite412_Pages(t *testing.T) {
	for _, signIn := range []bool{false, true} {
		e := site412NewEnv(t, signIn)
		n := 0
		err := chi.Walk(e.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
			if method != http.MethodGet || strings.HasPrefix(pattern, "/api/") || strings.HasPrefix(pattern, "/ui/") ||
				pattern == "/healthz" || pattern == "/metrics" || pattern == "/static/*" || pattern == "/login" {
				return nil
			}
			n++
			for _, c := range []struct {
				site, mode, dest string
				refused          bool
			}{
				{"cross-site", "navigate", "document", false},
				{"same-site", "navigate", "document", false},
				{"cross-site", "navigate", "", false},
				{"cross-site", "", "", false},
				{"none", "navigate", "document", false},
				{"same-origin", "cors", "empty", false},
				{"same-origin", "navigate", "iframe", false},
				{"cross-site", "no-cors", "image", true},
				{"same-site", "no-cors", "empty", true},
				{"cross-site", "cors", "empty", true},
				{"cross-site", "navigate", "iframe", true},
				{"cross-site", "navigate", "object", true},
			} {
				req := httptest.NewRequest(method, pattern, nil)
				req.Host = "localhost"
				for k, v := range map[string]string{"Sec-Fetch-Site": c.site, "Sec-Fetch-Mode": c.mode, "Sec-Fetch-Dest": c.dest, "Cookie": e.cookie} {
					if v != "" {
						req.Header.Set(k, v)
					}
				}
				rr := httptest.NewRecorder()
				e.router.ServeHTTP(rr, req)
				if got := site412Refused(rr.Code, rr.Body.String()) == "cross_origin"; got != c.refused || !got && rr.Code >= 400 && (signIn || !strings.HasPrefix(pattern, "/account")) {
					t.Errorf("sign-in %v: %s with %+v = %d", signIn, pattern, c, rr.Code)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if n < 10 {
			t.Errorf("checked %d pages", n)
		}
	}
}

var site412CheckedGets = map[string]bool{
	"/api/query/export": true, "/api/admin/audit": true, "/api/admin/audit/export": true,
	"/api/admin/promoted-attributes/suggest-type": true, "/api/admin/retention/policy/preview": true,
}

// TestCrossSite412_Frames: every answer keeps other sites from framing
// it, whatever answers and with sign-in off and on.
func TestCrossSite412_Frames(t *testing.T) {
	for _, signIn := range []bool{false, true} {
		e := site412NewEnv(t, signIn)
		check := func(name string, rr *httptest.ResponseRecorder) {
			t.Helper()
			h := rr.Header()
			if x, c := h.Values("X-Frame-Options"), h.Values("Content-Security-Policy"); len(x) != 1 || x[0] != "SAMEORIGIN" || len(c) != 1 || !strings.Contains(c[0], "frame-ancestors 'self'") {
				t.Errorf("sign-in %v: %s = %d with X-Frame-Options %q, Content-Security-Policy %q", signIn, name, rr.Code, x, c)
			}
		}
		send := func(method, path, host, cookie string) *httptest.ResponseRecorder {
			req := httptest.NewRequest(method, path, nil)
			req.Host = host
			if cookie != "" {
				req.Header.Set("Cookie", cookie)
			}
			rr := httptest.NewRecorder()
			e.router.ServeHTTP(rr, req)
			return rr
		}
		e.router.Get("/panic412", func(http.ResponseWriter, *http.Request) { panic("412") })
		if rr := send("GET", "/panic412", "localhost", e.cookie); rr.Code != http.StatusInternalServerError {
			t.Errorf("panic = %d", rr.Code)
		}
		err := chi.Walk(e.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
			if method == http.MethodConnect {
				return nil
			}
			path := site412Param.ReplaceAllString(pattern, "open")
			check(method+" "+pattern, send(method, path, "localhost", ""))
			check(method+" "+pattern+", unlisted host", send(method, path, "evil.example", ""))
			if e.cookie != "" && method == http.MethodGet {
				check(method+" "+pattern+", signed in", send(method, path, "localhost", e.cookie))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		check("sign-in page", send("GET", "/login", "localhost", ""))
		check("static file", send("GET", "/static/js/app.js", "localhost", ""))
		check("no such page", send("GET", "/nope", "localhost", e.cookie))
		check("wrong method", send("PUT", "/healthz", "localhost", e.cookie))
	}
}

// TestCrossSite412_AuditExportEntries: exports in quick succession can't
// fill the audit log, and it still says who exported and how often.
func TestCrossSite412_AuditExportEntries(t *testing.T) {
	e := site412NewEnv(t, false)
	for range 30 {
		if st, b := e.do("GET", "/api/admin/audit/export?q=action:x", "", "", nil); st != 200 {
			t.Fatalf("export = %d %s", st, b)
		}
	}
	if n := len(e.rec.Rows()); n != 5 {
		t.Errorf("%d rows before the window ends, want the first 5 written at once", n)
	}
	e.rec.Flush()
	rows, total := e.rec.Rows(), 0
	for _, r := range rows {
		total += r.RepeatCount
		if r.Action != "audit.export" || r.Outcome != "success" || r.ClientIP == "" || !strings.Contains(r.DetailsJSON, "action:x") {
			t.Errorf("row = %+v", r)
		}
	}
	if len(rows) != 6 || total != 30 {
		t.Errorf("%d rows for %d exports, want 6 for 30", len(rows), total)
	}
}

// TestCrossSite412_AuditAndMetric: refused writes are in the audit log,
// a burst of them merged however many host names it uses; refused ingest
// is counted instead, like the rest of ingest.
func TestCrossSite412_AuditAndMetric(t *testing.T) {
	e := site412NewEnv(t, false)
	for i := range 50 {
		e.do("POST", "/api/facets", "", `{}`, map[string]string{"Origin": "http://evil.example"})
		e.do("POST", "/api/facets", strings.Repeat("a", i+1)+".evil.example", `{}`, nil)
		e.do("POST", "/ingest/open", "", `{}`, map[string]string{"Origin": "http://evil.example"})
	}
	e.rec.Flush()
	got := map[string]int{}
	repeats := 0
	for _, r := range e.rec.Rows() {
		got[r.ErrorCode]++
		repeats += r.RepeatCount
		if r.Outcome != "failure" || r.Status != 403 || r.Request != "POST /api/facets" || !strings.Contains(r.DetailsJSON, "evil.example") {
			t.Errorf("row = %+v", r)
		}
	}
	if repeats != 100 || got["cross_origin"] > 2 || got["host_not_allowed"] > 2 || len(got) != 2 {
		t.Errorf("rows by code = %v holding %d refusals, want 100 merged", got, repeats)
	}
	_, body := e.do("GET", "/metrics", "", "", nil)
	if want := `logpond_ingest_refused_total{reason="cross_origin"} 50`; !strings.Contains(body, want) {
		t.Errorf("metrics lack %s", want)
	}
}

func TestWarnAuth412_AllowedHosts(t *testing.T) {
	for _, c := range []struct {
		name   string
		hosts  []string
		listen string
		signIn bool
		want   string
	}{
		{"none listed", nil, "0.0.0.0", false, "LOGPOND_AUTH_ALLOWED_HOSTS"},
		{"listed", []string{site412Listed}, "[::]", false, "allowed_hosts=[" + site412Listed + "]"},
		{"none listed, listens on a name", nil, "logpond.internal", false, "listen_address=logpond.internal"},
		{"listed, listens on a name", []string{site412Listed}, "logpond.internal", false, `allowed_hosts="[` + site412Listed + ` logpond.internal]"`},
		{"any", []string{"*"}, "logpond.internal", false, "auth.allowed_hosts has *"},
		{"sign-in on", nil, "logpond.internal", true, ""},
	} {
		cfg := config.Defaults()
		cfg.Auth.Enabled = c.signIn
		cfg.Auth.AllowedHosts = c.hosts
		cfg.ListenAddress = c.listen
		var buf bytes.Buffer
		warnAuth(cfg, slog.New(slog.NewTextHandler(&buf, nil)))
		if c.want == "" && strings.Contains(buf.String(), "allowed_hosts") || !strings.Contains(buf.String(), c.want) {
			t.Errorf("%s: log = %s", c.name, buf.String())
		}
	}
}

// TestCrossSite412_AuditExportClients: a session and two tokens with the
// same name, all of one user, each have a merged entry of their own.
func TestCrossSite412_AuditExportClients(t *testing.T) {
	rec := audittest.New(t)
	for i := range 5 + 6 {
		a := audit.Actor{UserID: "u1", Name: "ann", Kind: audit.KindPerson, Method: audit.MethodSession, ClientIP: "192.0.2.1"}
		if c := i % 3; i >= 5 && c > 0 {
			a.Method, a.TokenName, a.TokenID = audit.MethodToken, "ci", []string{"", "t1", "t2"}[c]
		}
		rec.Recorder.Record(context.Background(), audit.Event{Actor: &a, Action: "audit.export", MergeRepeats: true, Details: map[string]any{"q": a.Method + a.TokenID}})
	}
	rec.Flush()
	rows := rec.Rows()
	if len(rows) != 5+3 {
		t.Fatalf("%d rows, want 5 and one for each client", len(rows))
	}
	for _, r := range rows[5:] {
		if r.RepeatCount != 2 || !strings.HasPrefix(r.DetailsJSON, `{"queries":["`+r.AuthMethod) || strings.Contains(r.DetailsJSON, ",") {
			t.Errorf("row = %+v", r)
		}
	}
}

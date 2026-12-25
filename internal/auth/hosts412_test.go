package auth

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

func TestHosts412_Match(t *testing.T) {
	l := newHostList([]string{"Logs.Example.com.", "*.apps.example.com", "logpond.web"}, "Logpond.Internal")
	for host, want := range map[string]bool{
		"localhost":                 true,
		"LOCALHOST:8080":            true,
		"localhost.":                true,
		"127.0.0.1:8080":            true,
		"192.168.1.20":              true,
		"[::1]:8080":                true,
		"[fe80::1%25en0]":           true,
		"logs.example.com":          true,
		"LOGS.example.com:8443":     true,
		"logs.example.com.:80":      true,
		"a.apps.example.com":        true,
		"a.b.apps.example.com":      true,
		"logpond.web:8080":          true,
		"logpond.internal:8080":     true,
		"apps.example.com":          false,
		"..apps.example.com":        false,
		"a..apps.example.com":       false,
		"[::1]":                     true,
		"[::1]evil.example":         false,
		"[127.0.0.1].evil.example":  false,
		"[::1]:80a":                 false,
		"[::1":                      false,
		"evilapps.example.com":      false,
		".apps.example.com":         false,
		"x.logs.example.com":        false,
		"example.com":               false,
		"evil.example":              false,
		"127.0.0.1.evil.example":    false,
		"localhost.evil.example":    false,
		"evil.localhost":            false,
		"logs.example.com.evil.com": false,
		"2130706433":                false,
		"[evil.example]":            false,
	} {
		if got := l.allows(hostName(host)); got != want {
			t.Errorf("%q allowed = %v, want %v", host, got, want)
		}
	}
	if l := newHostList(nil, "*"); l.any || l.allows("evil.example") || newHostList(nil, "").allows("") {
		t.Error("listen_address allows more than its own name")
	}
	if !newHostList([]string{"*"}, "").allows("evil.example") {
		t.Error("* does not turn the check off")
	}
}

// hosts412Handler serves one read, one write, the health check and a
// page behind the real middleware order.
func hosts412Handler(t *testing.T, log *bytes.Buffer, mutate func(*config.Auth)) http.Handler {
	t.Helper()
	c := config.Defaults().Auth
	if mutate != nil {
		mutate(&c)
	}
	logger := slog.New(slog.NewTextHandler(log, nil))
	s, err := New(context.Background(), Options{Config: c, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Use(CapturePeer(s.PeerOptions(logger)), middleware.RealIP)
	r.Use(Access(AccessOptions{Service: s, Router: r, Logger: logger}))
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	r.Get("/", ok)
	r.Get("/api/segments", ok)
	r.Post("/api/facets", ok)
	r.Get("/healthz", ok)
	return r
}

func hosts412Do(h http.Handler, method, path, host, peer string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.Host = host
	req.RemoteAddr = peer
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

// Behind a proxy, X-Forwarded-Host counts only from a trusted peer, and
// can refuse a host but never let one in.
func TestHosts412_Proxy(t *testing.T) {
	const proxy, public = "172.17.0.1:5000", "203.0.113.9:5000"
	h := hosts412Handler(t, &bytes.Buffer{}, func(a *config.Auth) { a.AllowedHosts = []string{"logs.example.com"} })
	for _, c := range []struct {
		name, method, host, peer string
		headers                  map[string]string
		want                     string
	}{
		{"Host passed on", "GET", "logs.example.com", proxy, nil, ""},
		{"rewritten Host, listed name forwarded", "GET", "127.0.0.1:8080", proxy, map[string]string{"X-Forwarded-Host": "logs.example.com"}, ""},
		{"rewritten Host, rebound name forwarded", "GET", "127.0.0.1:8080", proxy, map[string]string{"X-Forwarded-Host": "evil.example"}, "host_not_allowed"},
		{"a proxy that appends to the visitor's header", "GET", "127.0.0.1:8080", proxy, map[string]string{"X-Forwarded-Host": "localhost, evil.example"}, "host_not_allowed"},
		{"a rebound page that sets the header itself", "GET", "evil.example", proxy, map[string]string{"X-Forwarded-Host": "logs.example.com"}, "host_not_allowed"},
		{"the header from an untrusted peer is ignored", "GET", "logs.example.com", public, map[string]string{"X-Forwarded-Host": "evil.example"}, ""},
		{"an untrusted peer can't use it", "GET", "evil.example", public, map[string]string{"X-Forwarded-Host": "logs.example.com"}, "host_not_allowed"},
		{"no Host", "GET", "", proxy, nil, ""},
		{"write, rewritten Host, name forwarded", "POST", "127.0.0.1:8080", proxy, map[string]string{"Origin": "http://logs.example.com", "X-Forwarded-Host": "logs.example.com"}, ""},
		{"write, rewritten Host, name not forwarded", "POST", "127.0.0.1:8080", proxy, map[string]string{"Origin": "http://logs.example.com"}, "cross_origin"},
		{"write, forwarded by an untrusted peer", "POST", "127.0.0.1:8080", public, map[string]string{"Origin": "http://logs.example.com", "X-Forwarded-Host": "logs.example.com"}, "cross_origin"},
		{"write, the proxy adds the default port", "POST", "logs.example.com:80", proxy, map[string]string{"Origin": "http://logs.example.com"}, ""},
		{"write from another port", "POST", "logs.example.com:8080", proxy, map[string]string{"Origin": "http://logs.example.com:3000"}, "cross_origin"},
	} {
		path := "/api/segments"
		if c.method == "POST" {
			path = "/api/facets"
		}
		rr := hosts412Do(h, c.method, path, c.host, c.peer, c.headers)
		if c.want == "" && rr.Code != 204 || c.want != "" && (rr.Code != 403 || !strings.Contains(rr.Body.String(), `"`+c.want+`"`)) {
			t.Errorf("%s = %d %s, want %q", c.name, rr.Code, rr.Body, c.want)
		}
	}
}

// The refusal says how to fix it, escapes the host, and is logged once a
// minute.
func TestHosts412_RefusalText(t *testing.T) {
	var log bytes.Buffer
	h := hosts412Handler(t, &log, nil)
	const peer = "10.0.0.9:1"

	page := hosts412Do(h, "GET", "/", "127.0.0.1", peer, map[string]string{"X-Forwarded-Host": `<img src=x>"\n`})
	body := page.Body.String()
	if page.Code != 403 || !strings.HasPrefix(page.Header().Get("Content-Type"), "text/html") || page.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("page = %d %v", page.Code, page.Header())
	}
	if strings.Contains(body, "<img") || !strings.Contains(body, "&lt;img src=x&gt;") ||
		!strings.Contains(body, "auth.allowed_hosts") || !strings.Contains(body, "LOGPOND_AUTH_ALLOWED_HOSTS") {
		t.Errorf("page body = %s", body)
	}

	api := hosts412Do(h, "GET", "/api/segments", "logs.example.com:8080", peer, nil)
	if b := api.Body.String(); api.Code != 403 || !strings.Contains(b, `"host_not_allowed"`) || !strings.Contains(b, "logs.example.com") || !strings.Contains(b, "auth.allowed_hosts") {
		t.Errorf("api = %d %s", api.Code, b)
	}
	if rr := hosts412Do(h, "GET", "/nope", "evil.example", peer, nil); rr.Code != 403 {
		t.Errorf("unknown path = %d", rr.Code)
	}
	if rr := hosts412Do(h, "GET", "/healthz", "evil.example", peer, nil); rr.Code != 204 {
		t.Errorf("health check = %d", rr.Code)
	}
	if long := hosts412Do(h, "GET", "/api/segments", strings.Repeat("a", 100_000)+".example", peer, nil); long.Body.Len() > 1000 {
		t.Errorf("a long host is echoed in %d bytes", long.Body.Len())
	}
	out := log.String()
	if n := strings.Count(out, "level=WARN"); n != 1 || !strings.Contains(out, "auth.allowed_hosts") || !strings.Contains(out, `<img`) {
		t.Errorf("%d warnings for 5 refusals in a minute: %s", n, out)
	}
}

// Ingest from another site gets advice of its own, not the proxy's.
func TestHosts412_IngestText(t *testing.T) {
	var log bytes.Buffer
	s, err := New(context.Background(), Options{Config: config.Defaults().Auth, Logger: slog.New(slog.NewTextHandler(&log, nil))})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/ingest/web", nil)
	req.Header.Set("Origin", "https://app.example.com")
	for range 2 {
		rr := httptest.NewRecorder()
		code, b := s.RefuseIngest(rr, req), rr.Body.String()
		if code != "cross_origin" || rr.Code != 403 || !strings.Contains(b, "require one on the source") || !strings.Contains(b, "#ingest-from-a-browser") || strings.Contains(b, "proxy") {
			t.Errorf("refusal = %q %d %s", code, rr.Code, b)
		}
	}
	if out := log.String(); strings.Count(out, "level=WARN") != 1 || !strings.Contains(out, "require a token") || strings.Contains(out, "proxy") {
		t.Errorf("log = %s", out)
	}
}

func TestHosts412_ListenAddress(t *testing.T) {
	s, err := New(context.Background(), Options{Config: config.Defaults().Auth, ListenAddress: "logpond.internal"})
	if err != nil {
		t.Fatal(err)
	}
	for host, want := range map[string]bool{"logpond.internal:8080": true, "other.internal:8080": false} {
		req := httptest.NewRequest("POST", "/api/admin/segments/seal", nil)
		req.Host = host
		if _, ok := s.refusedHost(req); ok != want {
			t.Errorf("%s allowed = %v", host, ok)
		}
	}
}

func TestHosts412_LogsAgainAfterAMinute(t *testing.T) {
	now := time.Now()
	var log bytes.Buffer
	s, err := New(context.Background(), Options{Config: config.Defaults().Auth, Logger: slog.New(slog.NewTextHandler(&log, nil)), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []time.Duration{0, time.Second, time.Minute} {
		now = now.Add(step)
		s.refuseHost(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil), "logs.example.com")
	}
	if n := strings.Count(log.String(), "host=logs.example.com"); n != 2 {
		t.Errorf("%d log lines, want 2: %s", n, log.String())
	}
}

func TestHosts412_ActorTokenID(t *testing.T) {
	p := &Principal{Method: "token", TokenID: "t1", TokenName: "ci"}
	if a := p.Actor(httptest.NewRequest("GET", "/", nil)); a.TokenID != "t1" {
		t.Errorf("actor = %+v", a)
	}
}

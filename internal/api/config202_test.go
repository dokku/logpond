package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
)

func getAdminConfig(t *testing.T, srv *Server) (int, []byte) {
	t.Helper()
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/admin/config", nil))
	return rr.Code, rr.Body.Bytes()
}

type adminConfigBody struct {
	Config map[string]any `json:"config"`
	Limits *struct {
		ExpectedLoad struct {
			EventSize       int64 `json:"event_size"`
			EventsPerSecond int64 `json:"events_per_second"`
		} `json:"expected_load"`
		Host struct {
			MemoryBytes *int64   `json:"memory_bytes"`
			CPUs        *float64 `json:"cpus"`
		} `json:"host"`
		Values map[string]struct {
			Value   int64  `json:"value"`
			Unit    string `json:"unit"`
			Source  string `json:"source"`
			Setting string `json:"setting"`
		} `json:"values"`
		Lowered  []map[string]any `json:"lowered"`
		Short    []string         `json:"short"`
		Warnings []string         `json:"warnings"`
	} `json:"limits"`
}

func newConfigServer(t *testing.T, cfg *config.Config, lim *limits.Result) *Server {
	t.Helper()
	return New(Options{Buffer: ingest.NewBuffer(1 << 20), Extractors: map[string]*ingest.Extractor{}, Config: cfg, Limits: lim})
}

// TestAdminConfig_RouteExists: GET /api/admin/config is documented
// (docs/api-reference.md, docs/configuration.md) and must be served (#202).
func TestAdminConfig_RouteExists(t *testing.T) {
	srv, _ := newTestServer(t, 1<<20)
	code, body := getAdminConfig(t, srv)
	if code != http.StatusOK {
		t.Fatalf("GET /api/admin/config = %d, want 200; body %s", code, body)
	}
}

func TestAdminConfig_RedactsSecrets(t *testing.T) {
	cfg := config.Defaults()
	cfg.DataDir = "/data-shown"
	cfg.Archive.S3.Bucket = "bucket-shown"
	cfg.Archive.S3.AccessKeyID = "AKIA-ID-1"
	cfg.Archive.S3.SecretAccessKey = "s3-key-2"
	cfg.Archive.S3.Endpoint = "minio-user-3:endpoint-pass-4@minio:9000"
	cfg.Archive.Script.Env = map[string]string{"RESTIC_PASSWORD": "restic-5"}
	cfg.Auth.BootstrapAdmin = "root:bootstrap-pass-6"
	cfg.Auth.Session.Secret = "session-secret-7"
	cfg.Sources = []config.Source{{Name: "web", IngestTokens: []string{"token-8"}, Extract: map[string][]string{}}}
	srv := newConfigServer(t, cfg, nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/admin/config", nil))
	code, body := rr.Code, rr.Body.Bytes()
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, body)
	}
	if got := rr.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	for _, s := range []string{"AKIA-ID-1", "s3-key-2", "minio-user-3", "endpoint-pass-4", "restic-5", "bootstrap-pass-6", "session-secret-7", "token-8"} {
		if bytes.Contains(body, []byte(s)) {
			t.Errorf("response shows %q", s)
		}
	}
	for _, s := range []string{`"data_dir":"/data-shown"`, `"bucket":"bucket-shown"`, `"bootstrap_admin":"root:***"`,
		`"endpoint":"***@minio:9000"`, `"ingest_tokens":["***"]`, `"name":"web"`, `"limits":null`} {
		if !bytes.Contains(body, []byte(s)) {
			t.Errorf("response lacks %s: %s", s, body)
		}
	}
}

func TestAdminConfig_LimitSources(t *testing.T) {
	cfg := config.Defaults()
	cfg.MemoryLimits.IngestRequests = "64MB"
	load, o, err := limits.FromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	load.Rate = 10000
	lim := limits.Derive(load, o, limits.GoMem{}, limits.Host{MemoryBytes: 1 << 30, CPUs: 1}, limits.Stopgap)
	srv := newConfigServer(t, cfg, &lim)
	code, raw := getAdminConfig(t, srv)
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, raw)
	}
	var body adminConfigBody
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body.Limits == nil {
		t.Fatalf("no limits: %s", raw)
	}
	l := body.Limits
	if l.ExpectedLoad.EventSize != 1024 || l.ExpectedLoad.EventsPerSecond != 10000 {
		t.Errorf("expected_load = %+v", l.ExpectedLoad)
	}
	if l.Host.MemoryBytes == nil || *l.Host.MemoryBytes != 1<<30 || l.Host.CPUs == nil || *l.Host.CPUs != 1 {
		t.Errorf("host = %s", raw)
	}
	for _, n := range lim.Named() {
		v, ok := l.Values[n.Name]
		if !ok {
			t.Errorf("values lacks %s", n.Name)
			continue
		}
		if v.Value != n.Value || v.Unit != n.Unit || v.Source != string(n.Source) || v.Setting != n.Setting {
			t.Errorf("%s = %+v, want %+v", n.Name, v, n)
		}
	}
	for name, want := range map[string]string{
		"memory_limits.ingest_requests": "explicit",
		"memory_limits.ring_buffer":     "capped",
		"memory_limits.duckdb":          "derived",
		"duckdb.open_threads":           "capped",
	} {
		if got := l.Values[name].Source; got != want {
			t.Errorf("%s source = %q, want %q", name, got, want)
		}
	}
	if len(l.Lowered) == 0 || l.Lowered[0]["name"] != "memory_limits.ring_buffer" {
		t.Errorf("lowered = %v", l.Lowered)
	}
	if l.Short == nil || l.Warnings == nil {
		t.Errorf("short and warnings must be lists: %s", raw)
	}
}

func TestAdminConfig_UnknownHostIsNull(t *testing.T) {
	lim := limits.Derive(limits.Load{EventSize: 1024, Rate: 1000}, limits.Overrides{}, limits.GoMem{Mode: limits.GoMemOff}, limits.Host{}, limits.Stopgap)
	srv := newConfigServer(t, config.Defaults(), &lim)
	_, raw := getAdminConfig(t, srv)
	for _, s := range []string{`"host":{"memory_bytes":null,"cpus":null}`, `"GOMEMLIMIT":{"value":0,"unit":"bytes","source":"explicit","setting":"off"}`} {
		if !bytes.Contains(raw, []byte(s)) {
			t.Errorf("response lacks %s: %s", s, raw)
		}
	}
}

// TestAdminConfig_SetConfig: a reload's config replaces the one shown,
// with GETs running meanwhile (run with -race).
func TestAdminConfig_SetConfig(t *testing.T) {
	cfg := config.Defaults()
	cfg.Retention.MaxAge = "7d"
	srv := newConfigServer(t, cfg, nil)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if code, _ := getAdminConfig(t, srv); code != http.StatusOK {
					t.Errorf("status %d", code)
				}
			}
		}()
	}
	next := config.Defaults()
	next.Retention.MaxAge = "30d"
	srv.SetConfig(next)
	wg.Wait()
	_, raw := getAdminConfig(t, srv)
	if !bytes.Contains(raw, []byte(`"max_age":"30d"`)) {
		t.Errorf("after SetConfig: %s", raw)
	}
}

func TestAdminConfig_AdminOnly(t *testing.T) {
	e := auth157NewServer(t, nil)
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/config"}); st != 401 {
		t.Errorf("anonymous = %d %s", st, body)
	}
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/config", cookie: admin}); st != 200 {
		t.Errorf("admin = %d %s", st, body)
	}
	st, body, _ := e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: `{"name":"ro","read_only":true}`, cookie: admin})
	if st != 201 {
		t.Fatalf("create token = %d %s", st, body)
	}
	var tok TokenDTO
	_ = json.Unmarshal([]byte(body), &tok)
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/config", token: tok.Token}); st != 200 {
		t.Errorf("read-only admin token = %d %s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/users", cookie: admin,
		body: `{"username":"vee","kind":"person","role":"viewer","password":"temporary-pass-1"}`}); st != 201 {
		t.Fatalf("create viewer = %d %s", st, body)
	}
	e.clearMustChange("vee")
	viewer := e.auth157SignIn("vee", "temporary-pass-1")
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/config", cookie: viewer}); st != 403 || auth157Code(body) != "forbidden" {
		t.Errorf("viewer = %d %s", st, body)
	}
}

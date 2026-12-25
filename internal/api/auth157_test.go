package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
)

const auth157AdminPW = "correct horse battery"

type auth157Env struct {
	t    *testing.T
	srv  *Server
	ts   *httptest.Server
	svc  *auth.Service
	cat  *catalog.Catalog
	rec  *audittest.Rec
	cfg  config.Auth
	meta *metrics.Metrics
}

// auth157NewServer builds an API server with sign-in on and a bootstrap
// admin, behind a real HTTP server.
func auth157NewServer(t *testing.T, mutate func(*config.Auth)) *auth157Env {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	c := config.Defaults()
	c.Auth.Enabled = true
	c.Auth.BootstrapAdmin = "admin:" + auth157AdminPW
	if mutate != nil {
		mutate(&c.Auth)
	}
	rec := audittest.NewWithCatalog(t, cat)
	buf := ingest.NewBuffer(1 << 20)
	m := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	svc, err := auth.New(ctx, auth.Options{Config: c.Auth, Catalog: cat, Audit: rec.Recorder, Failures: m.AuthFailuresTotal})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Bootstrap(ctx); err != nil {
		t.Fatal(err)
	}
	srv := New(Options{Buffer: buf, Metrics: m, Extractors: map[string]*ingest.Extractor{}, Catalog: cat, Auth: svc, Audit: rec.Recorder})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &auth157Env{t: t, srv: srv, ts: ts, svc: svc, cat: cat, rec: rec, cfg: c.Auth, meta: m}
}

// auth157SignIn signs in and returns the session cookie. The admin's
// forced change is cleared directly in the catalog.
func (e *auth157Env) auth157SignIn(name, pw string) *http.Cookie {
	e.t.Helper()
	rr := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/login", nil)
	if _, err := e.svc.SignIn(rr, r, name, pw); err != nil {
		e.t.Fatalf("SignIn %s: %v", name, err)
	}
	for _, c := range rr.Result().Cookies() {
		if c.Name == "logpond_session" {
			return c
		}
	}
	e.t.Fatal("no session cookie")
	return nil
}

func (e *auth157Env) clearMustChange(name string) {
	e.t.Helper()
	if _, err := e.cat.DB().Exec(`UPDATE users SET must_change_password = 0 WHERE username = ?`, name); err != nil {
		e.t.Fatal(err)
	}
}

type auth157Req struct {
	method, path, body string
	cookie             *http.Cookie
	token              string
	headers            map[string]string
}

func (e *auth157Env) do(q auth157Req) (int, string, http.Header) {
	e.t.Helper()
	var body io.Reader
	if q.body != "" {
		body = bytes.NewBufferString(q.body)
	}
	req, _ := http.NewRequest(q.method, e.ts.URL+q.path, body)
	if q.body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if q.cookie != nil {
		req.AddCookie(q.cookie)
	}
	if q.token != "" {
		req.Header.Set("Authorization", "Bearer "+q.token)
	}
	for k, v := range q.headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func auth157Code(body string) string {
	var env struct {
		Error struct{ Code string } `json:"error"`
	}
	_ = json.Unmarshal([]byte(body), &env)
	return env.Error.Code
}

func TestAuth157_AnonymousIsRefused(t *testing.T) {
	e := auth157NewServer(t, nil)
	st, body, h := e.do(auth157Req{method: "GET", path: "/api/saved-queries"})
	if st != 401 || auth157Code(body) != "unauthorized" || h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("anonymous = %d %s %v", st, body, h)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/healthz"}); st != 200 {
		t.Errorf("/healthz = %d", st)
	}
	// A made-up path is 401 with auth on and not recorded.
	if st, _, _ := e.do(auth157Req{method: "POST", path: "/api/no-such-thing"}); st != 401 {
		t.Errorf("unknown route = %d", st)
	}
	e.rec.Flush()
	for _, r := range e.rec.Rows() {
		if strings.Contains(r.Request, "no-such-thing") {
			t.Errorf("unknown route recorded: %+v", r)
		}
	}
}

func TestAuth157_TokensRolesAndReadOnly(t *testing.T) {
	e := auth157NewServer(t, nil)
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)

	// Token creation needs a browser principal.
	st, body, _ := e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: `{"name":"ci","read_only":true}`, cookie: admin})
	if st != 201 {
		t.Fatalf("create token = %d %s", st, body)
	}
	var tok TokenDTO
	_ = json.Unmarshal([]byte(body), &tok)
	if !auth.IsTokenShaped(tok.Token) || !tok.ReadOnly {
		t.Fatalf("token = %+v", tok)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: `{"name":"x"}`, token: tok.Token}); st != 403 || auth157Code(body) != "session_required" && auth157Code(body) != "forbidden" {
		t.Errorf("bearer token create = %d %s", st, body)
	}
	// Read-only: reads work, writes don't.
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", token: tok.Token}); st != 200 {
		t.Errorf("read with read-only token = %d", st)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/saved-queries", body: `{}`, token: tok.Token}); st != 403 || auth157Code(body) != "forbidden" {
		t.Errorf("write with read-only token = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "POST", path: "/api/query", body: `{}`, token: tok.Token}); st == 403 || st == 401 {
		t.Errorf("POST /api/query with read-only token = %d", st)
	}
	// The event fetch is a viewer read (#142): a read-only token gets
	// past auth to the handler, which refuses the bad id; no token is 401.
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/events/x", token: tok.Token}); st == 403 || st == 401 {
		t.Errorf("GET /api/events with read-only token = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/events/x"}); st != 401 {
		t.Errorf("GET /api/events signed out = %d", st)
	}
	// /metrics takes a token only.
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/metrics", cookie: admin}); st != 401 {
		t.Errorf("/metrics with a session = %d", st)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/metrics", token: tok.Token}); st != 200 {
		t.Errorf("/metrics with a token = %d", st)
	}
	// A non-lp_ bearer value is ignored and falls through to the cookie.
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", token: "eyJhbGciOi.jwt.value", cookie: admin}); st != 200 {
		t.Errorf("JWT bearer plus cookie = %d", st)
	}
	// An lp_-shaped token that doesn't match is a 401 with no fallback.
	bad := "lp_" + strings.Repeat("0", 48)
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", token: bad, cookie: admin}); st != 401 {
		t.Errorf("bad lp_ token plus cookie = %d", st)
	}
}

func TestAuth157_ViewerAndUserManagement(t *testing.T) {
	e := auth157NewServer(t, nil)
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/users", cookie: admin,
		body: `{"username":"vee","kind":"person","role":"viewer","password":"temporary-pass-1"}`})
	if st != 201 {
		t.Fatalf("create user = %d %s", st, body)
	}
	var u UserDTO
	_ = json.Unmarshal([]byte(body), &u)
	if u.Status != "must_change_password" || u.CreatedBy == nil || u.CreatedBy.Name != "admin" {
		t.Fatalf("user = %+v", u)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/users", cookie: admin,
		body: `{"username":"VEE","kind":"person","role":"viewer","password":"temporary-pass-1"}`}); st != 409 || auth157Code(body) != "user_conflict" {
		t.Errorf("duplicate = %d %s", st, body)
	}
	viewer := e.auth157SignIn("vee", "temporary-pass-1")
	// Must change first: API answers password_change_required, GET /api/account works.
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", cookie: viewer}); st != 403 || auth157Code(body) != "password_change_required" {
		t.Errorf("must change = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/account", cookie: viewer}); st != 200 {
		t.Errorf("GET /api/account while must change = %d", st)
	}
	st, body, h := e.do(auth157Req{method: "POST", path: "/api/account/password", cookie: viewer, body: `{"new_password":"my-own-password-1"}`})
	if st != 204 {
		t.Fatalf("change password = %d %s", st, body)
	}
	viewer = nil
	for _, c := range (&http.Response{Header: h}).Cookies() {
		if c.Name == "logpond_session" {
			viewer = c
		}
	}
	if viewer == nil {
		t.Fatal("no rotated cookie")
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", cookie: viewer}); st != 200 {
		t.Errorf("viewer read = %d", st)
	}
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/users", cookie: viewer}); st != 403 || auth157Code(body) != "forbidden" {
		t.Errorf("viewer on admin = %d %s", st, body)
	}
	// #155: changing a built-in facet's cap is for admins.
	if st, body, _ := e.do(auth157Req{method: "PATCH", path: "/api/facets/level", cookie: viewer, body: `{"cardinality_cap":5}`}); st != 403 || auth157Code(body) != "forbidden" {
		t.Errorf("viewer facet cap = %d %s", st, body)
	}
	// Viewer-level writes work.
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/saved-queries", cookie: viewer,
		body: `{"name":"mine","query":{"q":"level:error","time_range":{"from":"now-1h","to":"now"}}}`}); st != 201 || !strings.Contains(body, `"name":"vee"`) {
		t.Errorf("viewer save = %d %s", st, body)
	}
	// Cross-site cookie write is refused.
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/saved-queries", cookie: viewer, body: `{}`,
		headers: map[string]string{"Sec-Fetch-Site": "cross-site"}}); st != 403 || auth157Code(body) != "cross_origin" {
		t.Errorf("cross-site = %d %s", st, body)
	}
	// Admin can't disable themselves; the last admin can't be demoted.
	adminID := ""
	if uu, err := e.cat.GetUserByName(context.Background(), "admin"); err == nil {
		adminID = uu.ID
	}
	if st, body, _ := e.do(auth157Req{method: "PATCH", path: "/api/admin/users/" + adminID, cookie: admin, body: `{"disabled":true}`}); st != 403 {
		t.Errorf("disable self = %d %s", st, body)
	}
	// Delete needs the exact name.
	if st, _, _ := e.do(auth157Req{method: "DELETE", path: "/api/admin/users/" + u.ID, cookie: admin, body: `{"confirm_username":"VEE"}`}); st != 400 {
		t.Errorf("delete with wrong case = %d", st)
	}
	if st, body, _ := e.do(auth157Req{method: "DELETE", path: "/api/admin/users/" + u.ID, cookie: admin, body: `{"confirm_username":"vee"}`}); st != 204 {
		t.Fatalf("delete = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", cookie: viewer}); st != 401 {
		t.Errorf("deleted user's session = %d", st)
	}
	_, body, _ = e.do(auth157Req{method: "GET", path: "/api/saved-queries", cookie: admin})
	if !strings.Contains(body, `"deleted user"`) {
		t.Errorf("creator after delete: %s", body)
	}

	e.rec.Flush()
	seen := map[string]bool{}
	for _, r := range e.rec.Rows() {
		seen[r.Action+"/"+r.Outcome] = true
	}
	for _, want := range []string{"user.create/success", "user.create/failure", "saved_query.create/success", "user.delete/success",
		"user.delete/failure", "auth.password_change/success", "auth.sign_in/success", "auth.bootstrap/success"} {
		if !seen[want] {
			t.Errorf("missing row %s: %v", want, seen)
		}
	}
}

func TestAuth157_UserManagementNeedsBrowser(t *testing.T) {
	e := auth157NewServer(t, nil)
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	_, body, _ := e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: `{"name":"admin-token"}`, cookie: admin})
	var tok TokenDTO
	_ = json.Unmarshal([]byte(body), &tok)
	for _, q := range []auth157Req{
		{method: "POST", path: "/api/admin/users", body: `{"username":"x","kind":"service","role":"viewer"}`},
		{method: "PATCH", path: "/api/admin/users/abc", body: `{"role":"admin"}`},
		{method: "POST", path: "/api/admin/users/abc/password", body: `{"password":"whatever-long-1"}`},
		{method: "DELETE", path: "/api/admin/users/abc", body: `{"confirm_username":"x"}`},
	} {
		q.token = tok.Token
		if st, body, _ := e.do(q); st != 403 || auth157Code(body) != "session_required" {
			t.Errorf("%s %s with a token = %d %s", q.method, q.path, st, body)
		}
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/admin/users", token: tok.Token}); st != 200 {
		t.Errorf("admin token read = %d", st)
	}
}

func TestAuth157_AuthOffManagementIsDisabled(t *testing.T) {
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "c.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	rec := audittest.NewWithCatalog(t, cat)
	off := config.Defaults().Auth
	off.AllowedHosts = []string{"example.com"} // httptest.NewRequest's host
	svc, _ := auth.New(context.Background(), auth.Options{Config: off, Catalog: cat})
	srv := New(Options{Buffer: ingest.NewBuffer(1 << 10), Extractors: map[string]*ingest.Extractor{}, Catalog: cat, Auth: svc, Audit: rec.Recorder})
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest("GET", "/api/admin/users", nil))
	if rr.Code != 404 || auth157Code(rr.Body.String()) != "auth_disabled" {
		t.Fatalf("auth off = %d %s", rr.Code, rr.Body)
	}
	// A refused account write is still recorded, as a failure.
	rr = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest("POST", "/api/account/password", strings.NewReader(`{}`)))
	if rr.Code != 404 || auth157Code(rr.Body.String()) != "auth_disabled" {
		t.Fatalf("password change auth off = %d %s", rr.Code, rr.Body)
	}
	rec.Flush()
	if rows := rec.Rows(); len(rows) != 1 || rows[0].Outcome != "failure" || rows[0].ErrorCode != "auth_disabled" || rows[0].ActorKind != audit.KindAnonymous {
		t.Fatalf("auth-off password change rows = %+v", rows)
	}
	// Writes are still recorded, as anonymous.
	rr = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest("POST", "/api/saved-queries", strings.NewReader(`{"name":"n","query":{"q":"","time_range":{"from":"now-1h","to":"now"}}}`)))
	if rr.Code != 201 {
		t.Fatalf("save = %d %s", rr.Code, rr.Body)
	}
	rows := rec.Rows()
	if len(rows) == 0 || rows[len(rows)-1].Action != "saved_query.create" || rows[len(rows)-1].ActorKind != audit.KindAnonymous {
		t.Fatalf("rows = %+v", rows)
	}
}

func TestAuth157_CrossSiteAndMustChange(t *testing.T) {
	e := auth157NewServer(t, nil)
	admin := e.auth157SignIn("admin", auth157AdminPW)
	// The bootstrap admin must change the password first: reads and
	// writes outside the allow-list are refused.
	if st, body, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", cookie: admin}); st != 403 || auth157Code(body) != "password_change_required" {
		t.Fatalf("must-change read = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/account", cookie: admin}); st != 200 {
		t.Errorf("must-change GET /api/account = %d", st)
	}
	// A cross-site browser write is refused before the handler.
	st, body, _ := e.do(auth157Req{method: "POST", path: "/api/account/password", cookie: admin,
		body:    `{"new_password":"a much better password"}`,
		headers: map[string]string{"Sec-Fetch-Site": "cross-site"}})
	if st != 403 || auth157Code(body) != "cross_origin" {
		t.Fatalf("cross-site write = %d %s", st, body)
	}
	st, body, h := e.do(auth157Req{method: "POST", path: "/api/account/password", cookie: admin,
		body: `{"new_password":"a much better password"}`})
	if st != 204 {
		t.Fatalf("forced change = %d %s", st, body)
	}
	// The change rotates the session: the old cookie is gone and the
	// new one works.
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", cookie: admin}); st != 401 {
		t.Errorf("old cookie after the change = %d", st)
	}
	var fresh *http.Cookie
	for _, c := range (&http.Response{Header: h}).Cookies() {
		if c.Name == "logpond_session" && c.Value != "" {
			fresh = c
		}
	}
	if fresh == nil {
		t.Fatal("no new session cookie after the change")
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/saved-queries", cookie: fresh}); st != 200 {
		t.Errorf("read with the new cookie = %d", st)
	}
}

func TestAuth157_ProxyHeader(t *testing.T) {
	e := auth157NewServer(t, func(a *config.Auth) {
		a.Proxy.UserHeader = "X-Forwarded-User"
		a.Proxy.GroupsHeader = "X-Forwarded-Groups"
		a.Proxy.AdminGroup = "ops"
		a.Proxy.TrustedProxies = []string{"127.0.0.1/32", "::1/128"}
		a.Proxy.TrustedProxiesExplicit = true
	})
	// A proxy user is created as a viewer.
	st, body, _ := e.do(auth157Req{method: "GET", path: "/api/account", headers: map[string]string{"X-Forwarded-User": "pat"}})
	if st != 200 || !strings.Contains(body, `"role":"viewer"`) || !strings.Contains(body, `"source":"proxy"`) {
		t.Fatalf("proxy viewer = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/admin/users", headers: map[string]string{"X-Forwarded-User": "pat"}}); st != 403 {
		t.Errorf("proxy viewer on admin route = %d", st)
	}
	// The admin group grants admin for that request.
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/admin/users",
		headers: map[string]string{"X-Forwarded-User": "pat", "X-Forwarded-Groups": "dev, ops"}}); st != 200 {
		t.Errorf("proxy admin via group = %d", st)
	}
	// A service-account name through the proxy is refused.
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/users", cookie: admin,
		body: `{"username":"robot","kind":"service","role":"viewer"}`}); st != 201 {
		t.Fatalf("create service account = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "GET", path: "/api/account", headers: map[string]string{"X-Forwarded-User": "robot"}}); st != 401 && st != 403 {
		t.Errorf("service account via proxy = %d", st)
	}
}

func TestAuth157_ProxyHeaderFromUntrustedPeerIgnored(t *testing.T) {
	e := auth157NewServer(t, func(a *config.Auth) {
		a.Proxy.UserHeader = "X-Forwarded-User"
		a.Proxy.TrustedProxies = []string{"10.9.9.9/32"}
		a.Proxy.TrustedProxiesExplicit = true
	})
	st, _, _ := e.do(auth157Req{method: "GET", path: "/api/account", headers: map[string]string{
		"X-Forwarded-User": "admin", "X-Forwarded-For": "10.9.9.9"}})
	if st != 401 {
		t.Fatalf("header from an untrusted peer = %d, want 401", st)
	}
}

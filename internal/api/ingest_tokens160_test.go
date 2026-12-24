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

	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
)

type ingest160Env struct {
	*auth157Env
	reg *ingesttoken.Registry
}

// ingest160NewServer builds an API server with the ingest token
// registry over sources default (open) and locked (a config token).
// authOn turns sign-in on with a bootstrap admin.
func ingest160NewServer(t *testing.T, authOn bool) *ingest160Env {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	c := config.Defaults()
	c.Sources = []config.Source{
		{Name: "default", Extract: map[string][]string{"message": {"message"}}},
		{Name: "locked", IngestTokens: []string{"cfg-secret"}, Extract: map[string][]string{"message": {"message"}}},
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
	extractors := map[string]*ingest.Extractor{}
	for _, s := range c.Sources {
		extractors[s.Name] = ingest.NewExtractor(ingest.SourceSpec{Name: s.Name, Extract: s.Extract})
	}
	reg := ingesttoken.NewRegistry(cat, nil, nil)
	if err := reg.Load(ctx, c, extractors); err != nil {
		t.Fatal(err)
	}
	srv := New(Options{Buffer: buf, Metrics: m, IngestAuth: reg.Published(), IngestTokens: reg, Catalog: cat,
		Auth: svc, Audit: rec.Recorder})
	reg.SetSink(srv.SetSources)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &ingest160Env{auth157Env: &auth157Env{t: t, srv: srv, ts: ts, svc: svc, cat: cat, rec: rec, cfg: c.Auth, meta: m}, reg: reg}
}

func (e *ingest160Env) ingest(source, bearer string) int {
	e.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, e.ts.URL+"/ingest/"+source, bytes.NewBufferString(`{"message":"hi"}`))
	req.Header.Set("Content-Type", "application/x-ndjson")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func decode160[T any](t *testing.T, body string) T {
	t.Helper()
	var v T
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatalf("decoding %s: %v", body, err)
	}
	return v
}

func TestIngestTokens160_AuthOffFlow(t *testing.T) {
	e := ingest160NewServer(t, false)
	st, body, hdr := e.do(auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"fluent-bit"}`})
	if st != 201 || hdr.Get("Cache-Control") != "no-store" {
		t.Fatalf("create = %d %s %v", st, body, hdr)
	}
	created := decode160[createdIngestTokenDTO](t, body)
	if !strings.HasPrefix(created.Token, "lpk_live_") || created.Prefix != created.Token[:13] || created.CreatedBy != nil {
		t.Fatalf("created = %+v", created)
	}
	if strings.Contains(body, "hash") {
		t.Fatalf("create body leaks a hash: %s", body)
	}

	// Open source: no token passes, a matching one is touched.
	if st := e.ingest("default", ""); st != 202 {
		t.Fatalf("open ingest = %d", st)
	}
	if st := e.ingest("default", created.Token); st != 202 {
		t.Fatalf("ingest with token = %d", st)
	}
	st, body, _ = e.do(auth157Req{method: "GET", path: "/api/admin/sources/default"})
	src := decode160[sourceDTO](t, body)
	if st != 200 || len(src.Tokens) != 1 || src.Tokens[0].LastUsedAt == nil || src.RequireToken {
		t.Fatalf("source = %d %s", st, body)
	}
	if strings.Contains(body, created.Token) {
		t.Fatal("GET returns the secret")
	}

	// Require a token.
	if st, body, _ := e.do(auth157Req{method: "PATCH", path: "/api/admin/sources/default", body: `{"require_token":true}`}); st != 200 || !decode160[sourceDTO](t, body).RequireToken {
		t.Fatalf("patch = %d %s", st, body)
	}
	if st := e.ingest("default", ""); st != 401 {
		t.Fatalf("required, no token = %d", st)
	}
	if st := e.ingest("default", created.Token); st != 202 {
		t.Fatalf("required, token = %d", st)
	}

	id := created.ID
	base := "/api/admin/sources/default/ingest-tokens/" + id
	if st, body, _ := e.do(auth157Req{method: "PATCH", path: base, body: `{"label":"vector"}`}); st != 200 || decode160[ingestTokenDTO](t, body).Label != "vector" {
		t.Fatalf("rename = %d %s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "DELETE", path: base}); st != 409 || auth157Code(body) != "token_active" {
		t.Fatalf("delete active = %d %s", st, body)
	}
	st, body, _ = e.do(auth157Req{method: "POST", path: base + "/revoke"})
	if rv := decode160[ingestTokenDTO](t, body); st != 200 || rv.RevokedAt == nil || rv.DeletesAt == nil {
		t.Fatalf("revoke = %d %s", st, body)
	}
	if st := e.ingest("default", created.Token); st != 401 {
		t.Fatalf("revoked token = %d", st)
	}
	if st, body, _ := e.do(auth157Req{method: "PATCH", path: base, body: `{"label":"x"}`}); st != 400 {
		t.Fatalf("rename revoked = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "POST", path: base + "/restore"}); st != 200 {
		t.Fatalf("restore = %d", st)
	}
	_, _, _ = e.do(auth157Req{method: "POST", path: base + "/revoke"})
	if st, _, _ := e.do(auth157Req{method: "DELETE", path: base}); st != 204 {
		t.Fatalf("delete revoked = %d", st)
	}
	if st, body, _ := e.do(auth157Req{method: "DELETE", path: base}); st != 404 || auth157Code(body) != "not_found" {
		t.Fatalf("delete again = %d %s", st, body)
	}
	e.rec.Flush()
	seen := 0
	for _, r := range e.rec.Rows() {
		if !strings.HasPrefix(r.Action, "ingest_token.") {
			continue
		}
		seen++
		if strings.Contains(r.DetailsJSON, created.Token) {
			t.Fatalf("%s details leak the secret: %s", r.Action, r.DetailsJSON)
		}
	}
	if seen < 6 {
		t.Fatalf("recorded %d ingest_token rows, want at least 6", seen)
	}

	for _, q := range []auth157Req{
		{method: "GET", path: "/api/admin/sources/ghost"},
		{method: "PATCH", path: "/api/admin/sources/ghost", body: `{"require_token":true}`},
		{method: "POST", path: "/api/admin/sources/ghost/ingest-tokens", body: `{"label":"x"}`},
	} {
		if st, body, _ := e.do(q); st != 404 || auth157Code(body) != "unknown_source" {
			t.Errorf("%s %s = %d %s", q.method, q.path, st, body)
		}
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":""}`}); st != 400 {
		t.Errorf("empty label = %d %s", st, body)
	}
	if st, body, _ := e.do(auth157Req{method: "PATCH", path: "/api/admin/sources/default", body: `{}`}); st != 400 {
		t.Errorf("patch without require_token = %d %s", st, body)
	}

	st, body, _ = e.do(auth157Req{method: "GET", path: "/api/admin/sources"})
	list := decode160[struct{ Sources []sourceDTO }](t, body)
	if st != 200 || len(list.Sources) != 2 || list.Sources[0].Name != "default" || list.Sources[1].Name != "locked" {
		t.Fatalf("list = %d %s", st, body)
	}
	locked := list.Sources[1]
	if !locked.RequireLocked || len(locked.ConfigTokens) != 1 || locked.ConfigTokens[0].Fingerprint != ingesttoken.Fingerprint("cfg-secret") {
		t.Fatalf("locked = %+v", locked)
	}
	if strings.Contains(body, "cfg-secret") {
		t.Fatal("list leaks a config secret")
	}
}

func TestIngestTokens160_AutoOnRecordedInOneChange(t *testing.T) {
	e := ingest160NewServer(t, false)
	st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/locked/ingest-tokens", body: `{"label":"ui"}`})
	if st != 201 {
		t.Fatalf("create = %d %s", st, body)
	}
	created := decode160[createdIngestTokenDTO](t, body)
	e.rec.Flush()
	var row *catalog.AuditEvent
	for _, r := range e.rec.Rows() {
		if r.Action == "ingest_token.create" {
			r := r
			row = &r
		}
	}
	if row == nil {
		t.Fatal("no ingest_token.create row")
	}
	d := decode160[map[string]any](t, row.DetailsJSON)
	before, _ := d["before"].(map[string]any)
	after, _ := d["after"].(map[string]any)
	if before["require_token"] != false || after["require_token"] != true || after["label"] != "ui" || d["source"] != "locked" {
		t.Fatalf("details = %s", row.DetailsJSON)
	}
	if created.Token == "" || strings.Contains(row.DetailsJSON, created.Token) {
		t.Fatalf("details leak the secret: %s", row.DetailsJSON)
	}
	if row.TargetType != "ingest_token" || row.TargetName != "ui" {
		t.Fatalf("target = %+v", row)
	}
}

func TestIngestTokens160_WritesNeedBrowser(t *testing.T) {
	e := ingest160NewServer(t, true)
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"by-session"}`, cookie: admin})
	if st != 201 {
		t.Fatalf("session create = %d %s", st, body)
	}
	created := decode160[createdIngestTokenDTO](t, body)
	if created.CreatedBy == nil || created.CreatedBy.Name != "admin" {
		t.Fatalf("created_by = %+v", created.CreatedBy)
	}
	_, body, _ = e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: `{"name":"admin-token"}`, cookie: admin})
	tok := decode160[TokenDTO](t, body)

	for _, path := range []string{"/api/admin/sources", "/api/admin/sources/default"} {
		if st, body, _ := e.do(auth157Req{method: "GET", path: path, token: tok.Token}); st != 200 {
			t.Errorf("GET %s with an admin token = %d %s", path, st, body)
		}
	}
	tokBase := "/api/admin/sources/default/ingest-tokens/" + created.ID
	for _, q := range []auth157Req{
		{method: "PATCH", path: "/api/admin/sources/default", body: `{"require_token":true}`},
		{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"x"}`},
		{method: "PATCH", path: tokBase, body: `{"label":"y"}`},
		{method: "POST", path: tokBase + "/revoke"},
		{method: "POST", path: tokBase + "/restore"},
		{method: "DELETE", path: tokBase},
	} {
		q.token = tok.Token
		if st, body, _ := e.do(q); st != 403 || auth157Code(body) != "session_required" {
			t.Errorf("%s %s with a token = %d %s", q.method, q.path, st, body)
		}
	}
	e.rec.Flush()
	refused := 0
	for _, r := range e.rec.Rows() {
		if r.Outcome == "failure" && r.ErrorCode == "session_required" {
			refused += max(r.RepeatCount, 1)
		}
	}
	if refused < 6 {
		t.Errorf("recorded %d session_required failures, want 6", refused)
	}
}

// A secret created on default and also put in public's config: revoking
// it on default turns it away there, while public's config keeps
// accepting it.
func TestIngestTokens160_CrossSourceRevoke(t *testing.T) {
	e := ingest160NewServer(t, false)
	_, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"shared"}`})
	created := decode160[createdIngestTokenDTO](t, body)
	if st, body, _ := e.do(auth157Req{method: "PATCH", path: "/api/admin/sources/default", body: `{"require_token":true}`}); st != 200 {
		t.Fatalf("require = %d %s", st, body)
	}
	c := config.Defaults()
	c.Sources = []config.Source{
		{Name: "default", Extract: map[string][]string{"message": {"message"}}},
		{Name: "public", IngestTokens: []string{created.Token}, Extract: map[string][]string{"message": {"message"}}},
	}
	extractors := map[string]*ingest.Extractor{}
	for _, s := range c.Sources {
		extractors[s.Name] = ingest.NewExtractor(ingest.SourceSpec{Name: s.Name, Extract: s.Extract})
	}
	e.reg.ApplyConfig(c, extractors)
	if st := e.ingest("default", created.Token); st != 202 {
		t.Fatalf("default before revoke = %d", st)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens/" + created.ID + "/revoke"}); st != 200 {
		t.Fatalf("revoke = %d %s", st, body)
	}
	if st := e.ingest("default", created.Token); st != 401 {
		t.Fatalf("default after revoke = %d", st)
	}
	if st := e.ingest("public", created.Token); st != 202 {
		t.Fatalf("public after revoke = %d", st)
	}
	if st := e.ingest("public", ""); st != 401 {
		t.Fatalf("public without a token = %d", st)
	}
}

func TestIngestTokens160_ViewerForbidden(t *testing.T) {
	e := ingest160NewServer(t, true)
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/users", cookie: admin,
		body: `{"username":"vee","kind":"person","role":"viewer","password":"temporary-pass-1"}`}); st != 201 {
		t.Fatalf("create viewer = %d %s", st, body)
	}
	e.clearMustChange("vee")
	viewer := e.auth157SignIn("vee", "temporary-pass-1")
	for _, q := range []auth157Req{
		{method: "GET", path: "/api/admin/sources"},
		{method: "GET", path: "/api/admin/sources/default"},
		{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"x"}`},
	} {
		q.cookie = viewer
		if st, body, _ := e.do(q); st != 403 || auth157Code(body) != "forbidden" {
			t.Errorf("viewer %s %s = %d %s", q.method, q.path, st, body)
		}
	}
}

// Each write names its action before the write, so a refused one is
// recorded under the action and its error code, not the route.
func TestIngestTokens160_FailedWritesRecordTheAction(t *testing.T) {
	e := ingest160NewServer(t, false)
	_, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"a"}`})
	a := decode160[createdIngestTokenDTO](t, body)
	_, body, _ = e.do(auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"b"}`})
	b := decode160[createdIngestTokenDTO](t, body)
	tokBase := "/api/admin/sources/default/ingest-tokens/"
	cases := []struct {
		q      auth157Req
		status int
		action string
		code   string
	}{
		{auth157Req{method: "POST", path: "/api/admin/sources/default/ingest-tokens", body: `{"label":"a"}`}, 409, "ingest_token.create", "token_conflict"},
		{auth157Req{method: "POST", path: tokBase + a.ID + "/restore"}, 404, "ingest_token.restore", "not_found"},
		{auth157Req{method: "PATCH", path: "/api/admin/sources/ghost", body: `{"require_token":true}`}, 404, "source.update", "unknown_source"},
		{auth157Req{method: "PATCH", path: tokBase + b.ID, body: `{"label":"a"}`}, 409, "ingest_token.update", "token_conflict"},
	}
	for _, c := range cases {
		if st, body, _ := e.do(c.q); st != c.status {
			t.Fatalf("%s %s = %d %s", c.q.method, c.q.path, st, body)
		}
	}
	// A failed auto-on answers 500 and is recorded as a failed create.
	if _, err := e.cat.DB().ExecContext(context.Background(), `CREATE TRIGGER fail_require BEFORE INSERT ON ingest_source_settings BEGIN SELECT RAISE(FAIL, 'x'); END`); err != nil {
		t.Fatal(err)
	}
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/sources/locked/ingest-tokens", body: `{"label":"ui"}`}); st != 500 {
		t.Fatalf("create with a failed auto-on = %d %s", st, body)
	}
	e.rec.Flush()
	found := map[string]bool{}
	var serverError bool
	for _, r := range e.rec.Rows() {
		if strings.Contains(r.Action, "/") {
			t.Errorf("recorded under the route: %+v", r)
		}
		if r.Outcome == "success" {
			continue
		}
		found[r.Action+" "+r.ErrorCode] = true
		if r.Action == "ingest_token.create" && r.Status == 500 {
			serverError = true
		}
	}
	for _, c := range cases {
		if !found[c.action+" "+c.code] {
			t.Errorf("no failure row %s %s in %+v", c.action, c.code, e.rec.Rows())
		}
	}
	if !serverError {
		t.Errorf("no 500 ingest_token.create row in %+v", e.rec.Rows())
	}
}

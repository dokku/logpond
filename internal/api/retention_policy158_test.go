package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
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
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/retention"
)

// #158: the retention policy routes.

var retention158Now = time.Date(2026, 12, 25, 9, 12, 40, 0, time.UTC)

type retention158Env struct {
	t   *testing.T
	srv *Server
	cat *catalog.Catalog
	rec *audittest.Rec
	mgr *retention.Manager
}

// retention158Server is an API server with a policy manager on a fixed
// clock, ten sealed segments of 60MB (d10 is ten days old, d01 one),
// and an audit recorder. Sign-in is off.
func retention158Server(t *testing.T, layer retention.ConfigLayer, backendActive bool) *retention158Env {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	retention158Seed(t, cat)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	layer.Interval = 5 * time.Minute
	mgr, eval, err := retention.BuildManager(ctx, retention.ManagerOptions{Catalog: cat, Config: layer},
		retention.Options{BackendActive: backendActive, Now: func() time.Time { return retention158Now }, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	rec := audittest.NewWithCatalog(t, cat)
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer:          buf,
		Metrics:         metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors:      map[string]*ingest.Extractor{},
		Catalog:         cat,
		Retention:       eval,
		RetentionPolicy: mgr,
		Audit:           rec.Recorder,
	})
	return &retention158Env{t: t, srv: srv, cat: cat, rec: rec, mgr: mgr}
}

func retention158Seed(t *testing.T, cat *catalog.Catalog) {
	t.Helper()
	for i := 10; i >= 1; i-- {
		start := retention158Now.Add(time.Duration(-i) * 24 * time.Hour)
		if err := cat.InsertSegment(context.Background(), catalog.Segment{
			ID: fmt.Sprintf("d%02d", i), State: catalog.StateSealed, TimeStart: start, TimeEnd: start.Add(time.Hour),
			RowCount: 10, SizeBytes: 60 << 20, CreatedAt: start,
			LocalPath: sql.NullString{String: "/tmp/x", Valid: true},
			SealedAt:  sql.NullTime{Time: start.Add(time.Hour), Valid: true},
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func (e *retention158Env) do(method, path, body string) *httptest.ResponseRecorder {
	e.t.Helper()
	return promote154Do(e.t, e.srv, method, path, body)
}

func (e *retention158Env) json(rr *httptest.ResponseRecorder, status int) map[string]any {
	e.t.Helper()
	if rr.Code != status {
		e.t.Fatalf("status %d, want %d; body=%s", rr.Code, status, rr.Body)
	}
	var out map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		e.t.Fatalf("decoding %s: %v", rr.Body, err)
	}
	return out
}

// at walks nested maps: at(m, "fields", "max_age", "value").
func at158(m map[string]any, path ...string) any {
	var cur any = m
	for _, p := range path {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[p]
	}
	return cur
}

func TestRetentionPolicy158_GetShape(t *testing.T) {
	e := retention158Server(t, retention.ConfigLayer{MaxAge: "36h30m", MaxAgeSource: retention.SourceFile, MaxSize: "1.5GiB", MaxSizeSource: retention.SourceEnv, Path: "/etc/logpond/config.yaml"}, false)
	got := e.json(e.do("GET", "/api/admin/retention/policy", ""), 200)
	for path, want := range map[string]any{
		"fields.max_age.value":                  "36h30m", // the config's own syntax
		"fields.max_age.source":                 "file",
		"fields.max_age.ui_value":               nil,
		"fields.max_age.ignored":                false,
		"fields.max_size.value":                 "1.5GiB",
		"fields.max_size.source":                "env",
		"fields.max_size.env_var":               "LOGPOND_RETENTION_MAX_SIZE",
		"fields.archive_before_delete.value":    true,
		"fields.archive_before_delete.source":   "default",
		"fields.archive_before_delete.ui_value": nil,
		"evaluation_interval":                   "5m",
		"config_path":                           "/etc/logpond/config.yaml",
		"no_limit":                              false,
	} {
		if v := at158(got, strings.Split(path, ".")...); v != want {
			t.Errorf("%s = %v, want %v", path, v, want)
		}
	}
	if b, _ := got["base"].(string); b == "" {
		t.Error("no base")
	}
	if _, ok := got["changed_by"]; ok {
		t.Errorf("changed_by on a policy never changed here: %v", got)
	}
	if _, ok := at158(got, "fields", "max_age").(map[string]any)["env_var"]; ok {
		t.Error("env_var on a file-set field")
	}
}

func TestRetentionPolicy158_PutReplacesTheWholeSet(t *testing.T) {
	e := retention158Server(t, retention.ConfigLayer{}, false)
	got := e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_age":"30d","archive_before_delete":false}`), 200)
	if at158(got, "policy", "fields", "max_age", "value") != "30d" || at158(got, "policy", "fields", "max_age", "source") != "ui" ||
		at158(got, "policy", "fields", "archive_before_delete", "value") != false || at158(got, "policy", "fields", "archive_before_delete", "ui_value") != false {
		t.Fatalf("policy = %v", got["policy"])
	}
	if at158(got, "preview", "confirmation") != "none" || at158(got, "policy", "changed_by") != "anonymous" || at158(got, "policy", "changed_at") != "2026-12-25T09:12:40Z" {
		t.Errorf("answer = %v", got)
	}
	// A missing key removes that value, and so does null.
	got = e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_size":"900GB","archive_before_delete":null}`), 200)
	if at158(got, "policy", "fields", "max_age", "value") != "" || at158(got, "policy", "fields", "max_age", "source") != "default" ||
		at158(got, "policy", "fields", "max_size", "value") != "900GB" || at158(got, "policy", "fields", "archive_before_delete", "source") != "default" {
		t.Fatalf("policy after replace = %v", got["policy"])
	}
	changes, _ := at158(got, "preview", "changes").([]any)
	if len(changes) != 3 {
		t.Errorf("changes = %v, want all three fields", changes)
	}

	e.rec.Flush()
	rows := e.rec.Rows()
	if len(rows) != 2 {
		t.Fatalf("audit rows = %d, want 2", len(rows))
	}
	r := rows[0]
	if r.Action != "retention.policy.update" || r.Outcome != "success" || r.TargetType != "retention_policy" || r.ActorName != "anonymous" {
		t.Errorf("audit row = %+v", r)
	}
	var details map[string]any
	_ = json.Unmarshal([]byte(r.DetailsJSON), &details)
	if at158(details, "after", "max_age", "value") != "30d" || at158(details, "before", "max_age", "source") != "default" ||
		at158(details, "preview", "confirmation") != "none" || at158(details, "preview", "totals", "segments") != float64(0) || at158(details, "preview", "added") == nil {
		t.Errorf("details = %s", r.DetailsJSON)
	}
	if _, ok := details["confirmed"]; ok {
		t.Errorf("confirmed recorded without confirm: %s", r.DetailsJSON)
	}
}

func TestRetentionPolicy158_PutErrors(t *testing.T) {
	e := retention158Server(t, retention.ConfigLayer{MaxSize: "20GB", MaxSizeSource: retention.SourceEnv}, false)
	cases := []struct {
		body         string
		status       int
		code, detail string
	}{
		{`{`, 400, "bad_request", ""},
		{`[]`, 400, "bad_request", ""},
		{`null`, 400, "bad_request", ""},
		{`{"max_age":"7d","evaluation_interval":"1m"}`, 400, "bad_request", ""},
		{`{"confirm":"yes"}`, 400, "bad_request", ""},
		{`{"max_age":"0h"}`, 400, "invalid_retention_value", "max_age"},
		{`{"max_age":"1.5d"}`, 400, "invalid_retention_value", "max_age"},
		{`{"max_age":7}`, 400, "invalid_retention_value", "max_age"},
		{`{"max_age":"3651d"}`, 400, "invalid_retention_value", "max_age"},
		{`{"archive_before_delete":"true"}`, 400, "invalid_retention_value", "archive_before_delete"},
		{`{"max_size":"35GB"}`, 409, "retention_conflict", "max_size"},
		{`{"max_age":"` + strings.Repeat("9", 5000) + `d"}`, 400, "bad_request", ""},
	}
	for _, c := range cases {
		rr := e.do("PUT", "/api/admin/retention/policy", c.body)
		body := promote154Err(t, rr, c.status, c.code)
		if c.detail != "" && body.Error.Details["field"] != c.detail {
			t.Errorf("%.40s: details = %v, want field %s", c.body, body.Error.Details, c.detail)
		}
		if c.code == "retention_conflict" && (body.Error.Details["source"] != "env" || body.Error.Details["env_var"] != "LOGPOND_RETENTION_MAX_SIZE") {
			t.Errorf("conflict details = %v", body.Error.Details)
		}
	}
	if v := e.mgr.View(); v.Field(retention.FieldMaxAge).UIValue != nil {
		t.Error("a refused PUT stored a value")
	}
	// null for the config-set field is accepted.
	e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_age":"30d","max_size":null}`), 200)

	e.rec.Flush()
	failures := 0
	for _, r := range e.rec.Rows() {
		if r.Outcome == "failure" {
			failures += max(r.RepeatCount, 1)
			if r.Action != "retention.policy.update" {
				t.Errorf("failure row action = %q", r.Action)
			}
		}
	}
	if failures != len(cases) {
		t.Errorf("recorded %d failures, want %d", failures, len(cases))
	}
}

func TestRetentionPolicy158_Confirm(t *testing.T) {
	e := retention158Server(t, retention.ConfigLayer{}, true)
	rr := e.do("PUT", "/api/admin/retention/policy", `{"max_age":"7d"}`)
	body := promote154Err(t, rr, 409, "confirmation_required")
	preview, _ := body.Error.Details["preview"].(map[string]any)
	if preview["confirmation"] != "confirm" || at158(preview, "totals", "archived_first", "segments") != float64(3) {
		t.Fatalf("preview = %v", preview)
	}
	if e.mgr.View().Field(retention.FieldMaxAge).UIValue != nil {
		t.Fatal("a save without confirm stored a value")
	}
	got := e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_age":"7d","confirm":true}`), 200)
	if at158(got, "policy", "fields", "max_age", "value") != "7d" || at158(got, "preview", "added", "segments") != float64(3) {
		t.Fatalf("answer = %v", got)
	}
	actions, _ := at158(got, "preview", "actions").([]any)
	if len(actions) != 3 || at158(actions[0].(map[string]any), "segment_id") != "d10" || at158(actions[0].(map[string]any), "action") != "archive_then_delete" {
		t.Errorf("actions = %v", actions)
	}

	// Turning archiving off with an active backend is acknowledge; the
	// API takes the one confirm flag for it too.
	promote154Err(t, e.do("PUT", "/api/admin/retention/policy", `{"max_age":"7d","archive_before_delete":false}`), 409, "confirmation_required")
	got = e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_age":"7d","archive_before_delete":false,"confirm":true}`), 200)
	if at158(got, "preview", "confirmation") != "acknowledge" || at158(got, "preview", "totals", "no_archive_copy", "segments") != float64(3) {
		t.Errorf("preview = %v", got["preview"])
	}

	// Reset can only loosen, so it needs no confirm; both ways of
	// sending one are accepted.
	got = e.json(e.do("DELETE", "/api/admin/retention/policy", ""), 200)
	if at158(got, "policy", "no_limit") != true || at158(got, "policy", "fields", "archive_before_delete", "value") != true {
		t.Errorf("reset = %v", got["policy"])
	}
	e.json(e.do("DELETE", "/api/admin/retention/policy?confirm=true", ""), 200)
	e.json(e.do("DELETE", "/api/admin/retention/policy", `{"confirm":true}`), 200)
	promote154Err(t, e.do("DELETE", "/api/admin/retention/policy?confirm=maybe", ""), 400, "bad_request")
	promote154Err(t, e.do("DELETE", "/api/admin/retention/policy", `{"max_age":"7d"}`), 400, "bad_request")

	e.rec.Flush()
	var confirmed, resets int
	for _, r := range e.rec.Rows() {
		var details map[string]any
		_ = json.Unmarshal([]byte(r.DetailsJSON), &details)
		if r.Outcome == "success" && details["confirmed"] == true && r.Action == "retention.policy.update" {
			confirmed++
		}
		if r.Action == "retention.policy.reset" {
			resets += max(r.RepeatCount, 1)
		}
	}
	// The two resets that changed nothing are not recorded.
	if confirmed != 2 || resets != 3 {
		t.Errorf("confirmed updates = %d (want 2), reset rows = %d (want 3)", confirmed, resets)
	}
}

func TestRetentionPolicy158_Preview(t *testing.T) {
	e := retention158Server(t, retention.ConfigLayer{MaxSize: "20GB", MaxSizeSource: retention.SourceFile}, true)
	e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_age":"30d"}`), 200)
	e.rec.Flush()
	rowsBefore := len(e.rec.Rows())

	rr := e.do("GET", "/api/admin/retention/policy/preview?max_age=7d", "")
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q", cc)
	}
	p := e.json(rr, 200)
	if p["confirmation"] != "confirm" || at158(p, "totals", "segments") != float64(3) || p["evaluated"] != float64(10) ||
		p["generated_at"] != "2026-12-25T09:12:40Z" || p["oldest_local_before"] != "2026-12-15T09:12:40Z" || p["oldest_local_after"] != "2026-12-18T09:12:40Z" {
		t.Errorf("preview = %v", p)
	}
	changes, _ := p["changes"].([]any)
	if len(changes) != 1 || at158(changes[0].(map[string]any), "from") != "30d" || at158(changes[0].(map[string]any), "to") != "7d" || at158(changes[0].(map[string]any), "effective") != true {
		t.Errorf("changes = %v", changes)
	}
	if p["base"] != e.mgr.View().Base {
		t.Errorf("base = %v, want %s", p["base"], e.mgr.View().Base)
	}

	// Absent and empty both propose removing the stored value, as a PUT
	// without the key does.
	for _, q := range []string{"", "?max_age="} {
		p = e.json(e.do("GET", "/api/admin/retention/policy/preview"+q, ""), 200)
		changes, _ = p["changes"].([]any)
		if len(changes) != 1 || at158(changes[0].(map[string]any), "to") != "" {
			t.Errorf("preview%s changes = %v", q, changes)
		}
	}
	p = e.json(e.do("GET", "/api/admin/retention/policy/preview?reset=true", ""), 200)
	if changes, _ = p["changes"].([]any); len(changes) != 1 || p["confirmation"] != "none" {
		t.Errorf("reset preview = %v", p)
	}
	// An empty catalog answer still lists actions as an array.
	if _, ok := p["actions"].([]any); !ok {
		t.Errorf("actions = %v, want an array", p["actions"])
	}

	promote154Err(t, e.do("GET", "/api/admin/retention/policy/preview?archive_before_delete=yes", ""), 400, "invalid_retention_value")
	promote154Err(t, e.do("GET", "/api/admin/retention/policy/preview?max_age=7d&dry_run=true", ""), 400, "bad_request")
	promote154Err(t, e.do("GET", "/api/admin/retention/policy/preview?reset=true&max_age=7d", ""), 400, "bad_request")
	promote154Err(t, e.do("GET", "/api/admin/retention/policy/preview?reset=1", ""), 400, "bad_request")
	promote154Err(t, e.do("GET", "/api/admin/retention/policy/preview?max_size=35GB", ""), 409, "retention_conflict")

	// Nothing was stored and nothing was recorded.
	if v := e.mgr.View().Field(retention.FieldMaxAge); v.Value != "30d" {
		t.Errorf("a preview changed the policy: %+v", v)
	}
	e.rec.Flush()
	if n := len(e.rec.Rows()); n != rowsBefore {
		t.Errorf("previews wrote %d audit rows", n-rowsBefore)
	}
}

func TestRetentionPolicy158_NoManager(t *testing.T) {
	srv, _ := newTestServer(t, 1<<20)
	for _, q := range [][2]string{
		{"GET", "/api/admin/retention/policy"},
		{"GET", "/api/admin/retention/policy/preview"},
		{"PUT", "/api/admin/retention/policy"},
		{"DELETE", "/api/admin/retention/policy"},
	} {
		promote154Err(t, promote154Do(t, srv, q[0], q[1], `{}`), http.StatusServiceUnavailable, "retention_unavailable")
	}
}

// With sign-in on, saves and resets need a browser session; reading
// and previewing work with a token, a read-only one included; a viewer
// gets nothing.
func TestRetentionPolicy158_Access(t *testing.T) {
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	c := config.Defaults()
	c.Auth.Enabled = true
	c.Auth.BootstrapAdmin = "admin:" + auth157AdminPW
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
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr, _, err := retention.BuildManager(ctx, retention.ManagerOptions{Catalog: cat}, retention.Options{Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Options{Buffer: buf, Metrics: m, Extractors: map[string]*ingest.Extractor{}, Catalog: cat, Auth: svc, Audit: rec.Recorder, RetentionPolicy: mgr})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	e := &auth157Env{t: t, srv: srv, ts: ts, svc: svc, cat: cat, rec: rec, cfg: c.Auth, meta: m}
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)

	token := func(body string) string {
		st, out, _ := e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: body, cookie: admin})
		if st != 201 {
			t.Fatalf("create token = %d %s", st, out)
		}
		var tok TokenDTO
		_ = json.Unmarshal([]byte(out), &tok)
		return tok.Token
	}
	full, readOnly := token(`{"name":"full"}`), token(`{"name":"ro","read_only":true}`)
	writes := []auth157Req{
		{method: "PUT", path: "/api/admin/retention/policy", body: `{"max_age":"30d"}`},
		{method: "DELETE", path: "/api/admin/retention/policy"},
	}
	reads := []string{"/api/admin/retention/policy", "/api/admin/retention/policy/preview?max_age=7d"}
	for _, tok := range []string{full, readOnly} {
		for _, path := range reads {
			if st, body, _ := e.do(auth157Req{method: "GET", path: path, token: tok}); st != 200 {
				t.Errorf("GET %s with a token = %d %s", path, st, body)
			}
		}
	}
	for _, q := range writes {
		q.token = full
		if st, body, _ := e.do(q); st != 403 || auth157Code(body) != "session_required" {
			t.Errorf("%s %s with a token = %d %s", q.method, q.path, st, body)
		}
		q.token = readOnly
		if st, _, _ := e.do(q); st != 403 {
			t.Errorf("%s %s with a read-only token = %d", q.method, q.path, st)
		}
	}
	if mgr.View().Field(retention.FieldMaxAge).UIValue != nil {
		t.Fatal("a token changed the policy")
	}

	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/users", cookie: admin,
		body: `{"username":"vee","kind":"person","role":"viewer","password":"temporary-pass-1"}`}); st != 201 {
		t.Fatalf("create viewer = %d %s", st, body)
	}
	e.clearMustChange("vee")
	viewer := e.auth157SignIn("vee", "temporary-pass-1")
	for _, path := range reads {
		if st, _, _ := e.do(auth157Req{method: "GET", path: path, cookie: viewer}); st != 403 {
			t.Errorf("GET %s as a viewer = %d", path, st)
		}
	}
	for _, q := range writes {
		q.cookie = viewer
		if st, _, _ := e.do(q); st != 403 {
			t.Errorf("%s %s as a viewer = %d", q.method, q.path, st)
		}
	}

	// The admin's session saves, and the row names them.
	writes[0].cookie = admin
	writes[0].headers = map[string]string{"Origin": ts.URL}
	st, body, _ := e.do(writes[0])
	if st != 200 || !strings.Contains(body, `"changed_by":"admin"`) {
		t.Fatalf("session save = %d %s", st, body)
	}
}

// A client that reads the policy and writes every ui_value back, with
// one field changed, is not refused for the stored value config
// overrides (#158).
func TestRetentionPolicy158_PutEchoesAnIgnoredValue(t *testing.T) {
	e := retention158Server(t, retention.ConfigLayer{}, false)
	e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_size":"35GB"}`), 200)
	e.mgr.SetConfig(retention.ConfigLayer{MaxSize: "20GB", MaxSizeSource: retention.SourceEnv, Interval: 5 * time.Minute})

	got := e.json(e.do("GET", "/api/admin/retention/policy", ""), 200)
	if at158(got, "fields", "max_size", "ui_value") != "35GB" || at158(got, "fields", "max_size", "ignored") != true {
		t.Fatalf("policy = %v", got)
	}
	got = e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_age":"30d","max_size":"35GB"}`), 200)
	if at158(got, "policy", "fields", "max_age", "value") != "30d" || at158(got, "policy", "fields", "max_size", "value") != "20GB" ||
		at158(got, "policy", "fields", "max_size", "ui_value") != "35GB" {
		t.Errorf("policy after the round trip = %v", got["policy"])
	}
	// Another value for the same field is a conflict.
	got = e.json(e.do("PUT", "/api/admin/retention/policy", `{"max_age":"30d","max_size":"36GB"}`), 409)
	if at158(got, "error", "code") != "retention_conflict" || at158(got, "error", "details", "env_var") != "LOGPOND_RETENTION_MAX_SIZE" {
		t.Errorf("error = %v", got)
	}
}

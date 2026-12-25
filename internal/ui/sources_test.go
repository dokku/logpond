package ui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingesttoken"
)

// sources160Server builds a UI server with the ingest token registry
// over the given config.
func sources160Server(t *testing.T, cfg *config.Config) (*Server, *ingesttoken.Registry, http.Handler) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := ingesttoken.NewRegistry(cat, nil, nil)
	if err := reg.Load(context.Background(), cfg, nil); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Catalog: cat, IngestTokens: reg})
	if err != nil {
		t.Fatal(err)
	}
	return s, reg, mountAdmin(t, s)
}

func sources160Do(t *testing.T, h http.Handler, method, path string, form url.Values) *httptest.ResponseRecorder {
	t.Helper()
	var req *http.Request
	if form != nil {
		req = httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		req = httptest.NewRequest(method, path, nil)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func cfg160(sources ...config.Source) *config.Config { return &config.Config{Sources: sources} }

func TestSources160_TabRendersStates(t *testing.T) {
	ctx := context.Background()
	_, reg, h := sources160Server(t, cfg160(
		config.Source{Name: "default"},
		config.Source{Name: "locked", IngestTokens: []string{"cfg-a"}},
		config.Source{Name: "staging"},
	))
	shared, _ := reg.Create(ctx, "", "default", "shared")
	_, _ = reg.Create(ctx, "", "staging", "ci")
	// default's token secret is also in public's config; staging leaves.
	reg.ApplyConfig(cfg160(
		config.Source{Name: "default"},
		config.Source{Name: "locked", IngestTokens: []string{"cfg-a"}},
		config.Source{Name: "public", IngestTokens: []string{shared.Secret}},
	), nil)

	rr := sources160Do(t, h, "GET", "/admin/sources", nil)
	if rr.Code != 200 || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("tab = %d %v", rr.Code, rr.Header())
	}
	html := rr.Body.String()
	for _, want := range []string{
		`<title>Sources · Admin · Logpond</title>`,
		`<a href="/admin/sources" aria-current="page"`,
		`id="sources-pane"`,
		"open · 1 token",
		"token required · 1 active",
		"Not in config",
		"1 inactive token",
		"1 conflict",
		"also in config on public",
		"This secret also works on public through its config.",
		"Open: anyone who can reach this endpoint can send events.",
		`href="/admin/sources?source=locked"`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("tab missing %q", want)
		}
	}
	if strings.Contains(html, shared.Secret) {
		t.Fatal("the tab shows a secret")
	}

	rr = sources160Do(t, h, "GET", "/ui/admin/sources/locked", nil)
	html = rr.Body.String()
	for _, want := range []string{"Always on: the config has tokens for this source.", "Turns off if the config tokens are removed.",
		"#" + ingesttoken.Fingerprint("cfg-a"), "config file", "Edit <code>sources[].ingest_tokens</code>, then reload",
		"No tokens. With Require a token on, every request gets 401."} {
		if !strings.Contains(html, want) {
			t.Errorf("locked pane missing %q", want)
		}
	}
	if rr.Header().Get("HX-Replace-Url") != "/admin/sources?source=locked" || rr.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("headers = %v", rr.Header())
	}

	rr = sources160Do(t, h, "GET", "/ui/admin/sources/staging", nil)
	html = rr.Body.String()
	for _, want := range []string{"not in config", "Its tokens don't work while the source isn't configured.", `hx-delete="/ui/admin/sources/staging/tokens/`} {
		if !strings.Contains(html, want) {
			t.Errorf("staging pane missing %q", want)
		}
	}

	rr = sources160Do(t, h, "GET", "/admin/sources?source=ghost", nil)
	if !strings.Contains(rr.Body.String(), "No source named ghost.") {
		t.Error("unknown source notice missing")
	}
}

var secret160 = regexp.MustCompile(`lpk_live_[A-Za-z0-9_-]{32}`)

func TestSources160_CreateShowsSecretOnce(t *testing.T) {
	_, _, h := sources160Server(t, cfg160(config.Source{Name: "default"}))
	rr := sources160Do(t, h, "POST", "/ui/admin/sources/default/tokens", url.Values{"label": {"fluent-bit"}})
	if rr.Code != 200 || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("create = %d %v %s", rr.Code, rr.Header(), rr.Body)
	}
	html := rr.Body.String()
	sec := secret160.FindString(html)
	if sec == "" || !strings.Contains(html, "fluent-bit is ready") || !strings.Contains(html, `sourcesPane(true)`) {
		t.Fatalf("create pane = %s", html)
	}
	rr = sources160Do(t, h, "GET", "/ui/admin/sources/default", nil)
	if strings.Contains(rr.Body.String(), sec) {
		t.Fatal("the secret is shown again")
	}
	if !strings.Contains(rr.Body.String(), "fluent-bit") {
		t.Fatal("token not listed")
	}

	rr = sources160Do(t, h, "POST", "/ui/admin/sources/default/tokens", url.Values{"label": {"fluent-bit"}})
	if rr.Code != 409 || !strings.Contains(rr.Body.String(), "already has that label") {
		t.Fatalf("duplicate = %d %s", rr.Code, rr.Body)
	}
	rr = sources160Do(t, h, "POST", "/ui/admin/sources/ghost/tokens", url.Values{"label": {"x"}})
	if rr.Code != 404 {
		t.Fatalf("unknown source = %d", rr.Code)
	}
}

func TestSources160_WritesAnswerWithThePane(t *testing.T) {
	ctx := context.Background()
	_, reg, h := sources160Server(t, cfg160(config.Source{Name: "default"}))
	c, _ := reg.Create(ctx, "", "default", "a")
	base := "/ui/admin/sources/default/tokens/" + c.Token.ID

	if rr := sources160Do(t, h, "PATCH", "/ui/admin/sources/default", url.Values{"require_token": {"true"}}); rr.Code != 200 || !strings.Contains(rr.Body.String(), "Requests without a valid token get 401.") {
		t.Fatalf("require on = %d %s", rr.Code, rr.Body)
	}
	if rr := sources160Do(t, h, "PATCH", base, url.Values{"label": {"b"}}); rr.Code != 200 || !strings.Contains(rr.Body.String(), ">b<") {
		t.Fatalf("rename = %d", rr.Code)
	}
	rr := sources160Do(t, h, "GET", "/ui/admin/sources/default", nil)
	if !strings.Contains(rr.Body.String(), "the last token on default") || !strings.Contains(rr.Body.String(), `data-last="true"`) {
		t.Error("last-token warning missing")
	}
	rr = sources160Do(t, h, "POST", base+"/revoke", url.Values{})
	html := rr.Body.String()
	if rr.Code != 200 || !strings.Contains(html, "Revoked b.") || !strings.Contains(html, "7 days left") || !strings.Contains(html, "deleted 7 days after revoking") {
		t.Fatalf("revoke = %d %s", rr.Code, html)
	}
	if rr := sources160Do(t, h, "POST", base+"/restore", url.Values{}); rr.Code != 200 || !strings.Contains(rr.Body.String(), "Restored b.") {
		t.Fatalf("restore = %d", rr.Code)
	}
	if rr := sources160Do(t, h, "DELETE", base, nil); rr.Code != 409 {
		t.Fatalf("delete active = %d", rr.Code)
	}
}

func TestSources160_RelativeTimeAndDaysLeft(t *testing.T) {
	now := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	cases := map[time.Duration]string{
		30 * time.Second:    "less than a minute ago",
		4 * time.Minute:     "4 min ago",
		90 * time.Minute:    "1 hour ago",
		2 * time.Hour:       "2 hours ago",
		6 * 24 * time.Hour:  "6 days ago",
		40 * 24 * time.Hour: "Jan 29, 2026",
	}
	for ago, want := range cases {
		if got := relativeTime(now.Add(-ago), now); got.Text != want || !strings.HasSuffix(got.Title, " UTC") {
			t.Errorf("%v ago = %+v, want %q", ago, got, want)
		}
	}
	at := now.Add(5*24*time.Hour + time.Hour)
	if got := daysLeft(&at, now); got != "6 days left" {
		t.Errorf("daysLeft = %q", got)
	}
	soon := now.Add(3 * time.Hour)
	if got := daysLeft(&soon, now); got != "less than a day left" {
		t.Errorf("last day = %q", got)
	}
}

// sources160AuditEnv mounts the UI server behind auth.Access with an
// audit recorder, as main does.
func sources160AuditEnv(t *testing.T, cfg *config.Config) (*ingesttoken.Registry, *audittest.Rec, http.Handler) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := ingesttoken.NewRegistry(cat, nil, nil)
	if err := reg.Load(context.Background(), cfg, nil); err != nil {
		t.Fatal(err)
	}
	rec := audittest.NewWithCatalog(t, cat)
	s, err := New(Options{Catalog: cat, IngestTokens: reg, Audit: rec.Recorder})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Use(auth.Access(auth.AccessOptions{Audit: rec.Recorder, Router: r}))
	s.Register(r)
	return reg, rec, r
}

func TestSources160_FailedWritesRecordTheAction(t *testing.T) {
	ctx := context.Background()
	reg, rec, h := sources160AuditEnv(t, cfg160(config.Source{Name: "default"}))
	c, _ := reg.Create(ctx, "", "default", "taken")
	other, _ := reg.Create(ctx, "", "default", "other")
	if rr := sources160Do(t, h, "PATCH", "/ui/admin/sources/default/tokens/"+other.Token.ID, url.Values{"label": {"taken"}}); rr.Code != 409 {
		t.Fatalf("rename to a taken label = %d", rr.Code)
	}
	if rr := sources160Do(t, h, "POST", "/ui/admin/sources/default/tokens", url.Values{"label": {"taken"}}); rr.Code != 409 {
		t.Fatalf("duplicate = %d", rr.Code)
	}
	if rr := sources160Do(t, h, "POST", "/ui/admin/sources/default/tokens/"+c.Token.ID+"/restore", url.Values{}); rr.Code != 404 {
		t.Fatalf("restore active = %d", rr.Code)
	}
	if rr := sources160Do(t, h, "PATCH", "/ui/admin/sources/ghost", url.Values{"require_token": {"true"}}); rr.Code != 404 {
		t.Fatalf("require on ghost = %d", rr.Code)
	}
	rec.Flush()
	want := map[string]bool{"ingest_token.create": false, "ingest_token.update": false, "ingest_token.restore": false, "source.update": false}
	for _, row := range rec.Rows() {
		if strings.Contains(row.Action, "/") {
			t.Errorf("failure recorded under the route: %+v", row)
		}
		if _, ok := want[row.Action]; ok && row.Outcome != "success" {
			want[row.Action] = true
		}
	}
	for action, seen := range want {
		if !seen {
			t.Errorf("no failure row for %s in %+v", action, rec.Rows())
		}
	}
}

func TestSources160_NoOpWritesRecordNothing(t *testing.T) {
	ctx := context.Background()
	reg, rec, h := sources160AuditEnv(t, cfg160(config.Source{Name: "default"}))
	c, _ := reg.Create(ctx, "", "default", "same")
	if rr := sources160Do(t, h, "PATCH", "/ui/admin/sources/default", url.Values{"require_token": {"false"}}); rr.Code != 200 {
		t.Fatalf("require off again = %d", rr.Code)
	}
	if rr := sources160Do(t, h, "PATCH", "/ui/admin/sources/default/tokens/"+c.Token.ID, url.Values{"label": {"same"}}); rr.Code != 200 {
		t.Fatalf("rename to same = %d", rr.Code)
	}
	rec.Flush()
	if rows := rec.Rows(); len(rows) != 0 {
		t.Fatalf("no-op writes recorded: %+v", rows)
	}
	if rr := sources160Do(t, h, "PATCH", "/ui/admin/sources/default", url.Values{"require_token": {"true"}}); rr.Code != 200 {
		t.Fatalf("require on = %d", rr.Code)
	}
	rec.Flush()
	if rows := rec.Rows(); len(rows) != 1 || rows[0].Action != "source.update" {
		t.Fatalf("change not recorded once: %+v", rows)
	}
}

func TestSources160_DeletingTheLastOrphanTokenShowsAnotherSource(t *testing.T) {
	ctx := context.Background()
	_, reg, h := sources160Server(t, cfg160(config.Source{Name: "default"}, config.Source{Name: "staging"}))
	c, _ := reg.Create(ctx, "", "staging", "ci-runner")
	reg.ApplyConfig(cfg160(config.Source{Name: "default"}), nil)
	rr := sources160Do(t, h, "DELETE", "/ui/admin/sources/staging/tokens/"+c.Token.ID, nil)
	html := rr.Body.String()
	if rr.Code != 200 || !strings.Contains(html, "Deleted ci-runner.") || strings.Contains(html, "No source named") {
		t.Fatalf("delete = %d %s", rr.Code, html)
	}
	if !strings.Contains(html, `data-source="default"`) || rr.Header().Get("HX-Replace-Url") != "/admin/sources?source=default" {
		t.Fatalf("pane after delete = %v %s", rr.Header(), html)
	}
}

func TestSources160_SameSourceConfigSecret(t *testing.T) {
	ctx := context.Background()
	_, reg, h := sources160Server(t, cfg160(config.Source{Name: "default"}))
	active, _ := reg.Create(ctx, "", "default", "kept")
	revoked, _ := reg.Create(ctx, "", "default", "gone")
	if _, err := reg.Revoke(ctx, "", "default", revoked.Token.ID); err != nil {
		t.Fatal(err)
	}
	reg.ApplyConfig(cfg160(config.Source{Name: "default", IngestTokens: []string{active.Secret, revoked.Secret}}), nil)
	html := sources160Do(t, h, "GET", "/ui/admin/sources/default", nil).Body.String()
	for _, want := range []string{
		"also in config</span>",
		"Revoking it here doesn't stop it while the config has it.",
		"still valid: in config",
		"It keeps working on this source while the config has it. Restorable for 7 days.",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("pane missing %q", want)
		}
	}
	if strings.Contains(html, "Senders using it will get 401") || strings.Contains(html, `data-last="true"`) {
		t.Error("the revoke confirm says senders will get 401 for a secret the config still accepts")
	}
}

func TestSources160_ExpiredRevokedTokenHasNoRestore(t *testing.T) {
	ctx := context.Background()
	_, reg, h := sources160Server(t, cfg160(config.Source{Name: "default"}))
	reg.SetNow(func() time.Time { return time.Now().Add(-8 * 24 * time.Hour) })
	old, _ := reg.Create(ctx, "", "default", "old")
	_, _ = reg.Revoke(ctx, "", "default", old.Token.ID)
	reg.SetNow(time.Now)
	recent, _ := reg.Create(ctx, "", "default", "recent")
	_, _ = reg.Revoke(ctx, "", "default", recent.Token.ID)
	html := sources160Do(t, h, "GET", "/ui/admin/sources/default", nil).Body.String()
	if !strings.Contains(html, "deleting soon") {
		t.Error("expired token not marked deleting soon")
	}
	if strings.Contains(html, "/tokens/"+old.Token.ID+"/restore") {
		t.Error("expired token still offers Restore")
	}
	if !strings.Contains(html, "/tokens/"+recent.Token.ID+"/restore") {
		t.Error("recent revoked token lost Restore")
	}
}

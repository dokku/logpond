package ui

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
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
	"github.com/dokku/logpond/internal/retention"
)

// retention158Manager builds a retention policy manager on cat for a
// test server. opts may set the clock and whether a backend is active.
func retention158Manager(tb testing.TB, cat *catalog.Catalog, layer retention.ConfigLayer, opts *retention.Options) *retention.Manager {
	tb.Helper()
	o := retention.Options{}
	if opts != nil {
		o = *opts
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	o.Logger = logger
	if layer.Interval == 0 {
		layer.Interval = 5 * time.Minute
	}
	m, _, err := retention.BuildManager(context.Background(), retention.ManagerOptions{Catalog: cat, Config: layer}, o)
	if err != nil {
		tb.Fatalf("retention.BuildManager: %v", err)
	}
	return m
}

// #158: the Retention policy section's states, as the design's variant
// C draws them, and its saves.

var retention158Now = time.Date(2026, 12, 25, 9, 12, 40, 0, time.UTC)

type retention158Env struct {
	t   *testing.T
	s   *Server
	cat *catalog.Catalog
	mgr *retention.Manager
	rec *audittest.Rec
	h   http.Handler
}

// retention158UI is a UI server behind auth.Access with an audit
// recorder, a policy manager on a fixed clock and ten sealed segments
// of 60MB (d10 is ten days old, d01 one). sealedNow seals them just
// now, inside the protected hour.
func retention158UI(t *testing.T, layer retention.ConfigLayer, backend bool, sealedNow bool) *retention158Env {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	for i := 10; i >= 1; i-- {
		start := retention158Now.Add(time.Duration(-i) * 24 * time.Hour)
		sealed := start.Add(time.Hour)
		if sealedNow {
			sealed = retention158Now.Add(-5 * time.Minute)
		}
		if err := cat.InsertSegment(context.Background(), catalog.Segment{
			ID: fmt.Sprintf("d%02d", i), State: catalog.StateSealed, TimeStart: start, TimeEnd: start.Add(time.Hour),
			RowCount: 10, SizeBytes: 60 << 20, CreatedAt: start,
			LocalPath: sql.NullString{String: "/tmp/x", Valid: true},
			SealedAt:  sql.NullTime{Time: sealed, Valid: true},
		}); err != nil {
			t.Fatal(err)
		}
	}
	mgr := retention158Manager(t, cat, layer, &retention.Options{BackendActive: backend, Now: func() time.Time { return retention158Now }})
	rec := audittest.NewWithCatalog(t, cat)
	info := ArchiveInfo{Kind: "none"}
	if backend {
		info = ArchiveInfo{Kind: "s3", Bucket: "logs"}
	}
	s, err := New(Options{Catalog: cat, RetentionPolicy: mgr, Audit: rec.Recorder, Archive: info})
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return retention158Now }
	r := chi.NewRouter()
	r.Use(auth.Access(auth.AccessOptions{Audit: rec.Recorder, Router: r}))
	s.Register(r)
	return &retention158Env{t: t, s: s, cat: cat, mgr: mgr, rec: rec, h: r}
}

// do sends a request; a PUT's values go in the body and every other
// method's in the query, as htmx sends them.
func (e *retention158Env) do(method, path string, vals url.Values) *httptest.ResponseRecorder {
	e.t.Helper()
	if method != http.MethodPut && vals != nil {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		path += sep + vals.Encode()
		vals = nil
	}
	return sources160Do(e.t, e.h, method, path, vals)
}

func (e *retention158Env) html(rr *httptest.ResponseRecorder) string {
	e.t.Helper()
	if rr.Code != http.StatusOK {
		e.t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	return rr.Body.String()
}

func (e *retention158Env) store(ch retention.Change) {
	e.t.Helper()
	if _, _, err := apply158(e.mgr, context.Background(), ch, true, retention.Reviewed{}, "alice"); err != nil {
		e.t.Fatal(err)
	}
}

func str158(s string) *string { return &s }

// hidden reads a hidden input's value out of a fragment.
func hidden158(t *testing.T, html, name string) string {
	t.Helper()
	m := regexp.MustCompile(`<input type="hidden" name="` + name + `" value="([^"]*)">`).FindStringSubmatch(html)
	if m == nil {
		t.Fatalf("no hidden input %s in %s", name, html)
	}
	return m[1]
}

func wantAll158(t *testing.T, html string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(html, w) {
			t.Errorf("missing %q", w)
		}
	}
	if t.Failed() && len(html) < 6000 {
		t.Logf("in: %s", html)
	}
}

func wantNone158(t *testing.T, html string, nots ...string) {
	t.Helper()
	for _, n := range nots {
		if strings.Contains(html, n) {
			t.Errorf("unexpected %q", n)
		}
	}
}

// row158 cuts one row of the settings table out of the fragment.
func row158(t *testing.T, html, field string) string {
	t.Helper()
	i := strings.Index(html, `data-r158-row="`+field+`"`)
	if i < 0 {
		t.Fatalf("no row %s", field)
	}
	rest := html[i:]
	return rest[:strings.Index(rest, "</tr>")]
}

func TestRetention158_ViewStates(t *testing.T) {
	t.Run("view", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{MaxSize: "50GB", MaxSizeSource: retention.SourceFile, Path: "/etc/logpond/config.yaml"}, true, false)
		e.store(retention.Change{retention.FieldMaxAge: str158("30d")})
		html := e.html(e.do("GET", "/admin", nil))
		wantAll158(t, html, `id="retention-policy" data-auth-form`, `hx-post="/ui/admin/retention/run?dry_run=true"`,
			"Reset to config", "Changed by alice", `<a href="/admin/audit">Audit log</a>`,
			"Checked every 5m (<code>retention.evaluation_interval</code>, config only)")
		age := row158(t, html, retention.FieldMaxAge)
		wantAll158(t, age, ">30d</strong>", "set here", "data-r158-edit", `name="value" min="1" step="1" inputmode="numeric" aria-label="Max age" value="30"`,
			`<option value="d" selected>days</option>`, `hx-get="/ui/admin/retention/policy/preview" hx-include="closest tr"`)
		size := row158(t, html, retention.FieldMaxSize)
		wantAll158(t, size, ">50GB</strong>", "set in config file", "Change <code>retention.max_size</code> in the config file (<code>/etc/logpond/config.yaml</code>), then reload.")
		wantNone158(t, size, "data-r158-edit", "Remove UI value", `name="value"`)
		arch := row158(t, html, retention.FieldArchiveBeforeDelete)
		wantAll158(t, arch, ">yes</strong>", ">default</span>", `<input type="checkbox" name="value" value="true" checked>`, "Archive each segment before deleting it")
		wantNone158(t, html, "No limit set.", "Policy saved", "Nothing was saved", "data-r158-review-panel")
		// The Storage card's cap follows the effective max_size.
		wantAll158(t, html, "of 50GB cap")
	})

	t.Run("clash", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, false, false)
		e.store(retention.Change{retention.FieldMaxSize: str158("35GB"), retention.FieldArchiveBeforeDelete: str158("false")})
		e.mgr.SetConfig(retention.ConfigLayer{MaxSize: "20GB", MaxSizeSource: retention.SourceEnv,
			ArchiveBeforeDelete: true, ArchiveBeforeDeleteSource: retention.SourceFile, Interval: time.Hour})
		html := e.html(e.do("GET", "/ui/admin/retention/policy", nil))
		size := row158(t, html, retention.FieldMaxSize)
		wantAll158(t, size, ">20GB</strong>", "set in env var", "env var wins, UI 35GB ignored",
			"Set by <code>LOGPOND_RETENTION_MAX_SIZE</code>. Unset it and restart to use the UI value.",
			`hx-delete="/ui/admin/retention/policy/max_size"`, "Remove UI value", `"base":"`+e.mgr.View().Base+`"`)
		wantNone158(t, size, "data-r158-edit")
		arch := row158(t, html, retention.FieldArchiveBeforeDelete)
		wantAll158(t, arch, ">yes</strong>", "config file wins, UI no ignored", "Change <code>retention.archive_before_delete</code> in the config file, then reload.")
		wantAll158(t, html, "Checked every 1h (")
	})

	t.Run("no limit", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, false, false)
		html := e.html(e.do("GET", "/ui/admin/retention/policy", nil))
		wantAll158(t, html, "<strong>No limit set.</strong> Nothing is archived or deleted, so local disk use grows until the disk fills. Set a max age or a max disk size.",
			"Never changed here")
		wantNone158(t, html, "Reset to config", "Changed by")
		age := row158(t, html, retention.FieldMaxAge)
		// The editor opens on No limit, with the number and unit off.
		wantAll158(t, age, ">No limit</strong>", `aria-label="Max age" value=""`, `data-r158-number disabled`, `data-r158-no-limit-box checked`)
	})

	t.Run("no manager", func(t *testing.T) {
		s, err := New(Options{})
		if err != nil {
			t.Fatal(err)
		}
		r := mountAdmin(t, s)
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, httptest.NewRequest("GET", "/admin", nil))
		html := rr.Body.String()
		wantAll158(t, html, "No limit set.", ">default</span>")
		wantNone158(t, html, "data-r158-edit", "Reset to config")
		for _, q := range [][2]string{
			{"GET", "/ui/admin/retention/policy/preview?field=max_age&value=7&unit=d"},
			{"PUT", "/ui/admin/retention/policy/max_age"},
			{"DELETE", "/ui/admin/retention/policy/max_age"},
			{"DELETE", "/ui/admin/retention/policy"},
		} {
			rr := httptest.NewRecorder()
			r.ServeHTTP(rr, httptest.NewRequest(q[0], q[1], nil))
			if rr.Code != http.StatusServiceUnavailable {
				t.Errorf("%s %s = %d, want 503", q[0], q[1], rr.Code)
			}
		}
	})
}

func TestRetention158_ReviewDegrees(t *testing.T) {
	age := func(n string) url.Values { return url.Values{"field": {"max_age"}, "value": {n}, "unit": {"d"}} }

	t.Run("none", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, true, false)
		rr := e.do("GET", "/ui/admin/retention/policy/preview", age("45"))
		if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
			t.Errorf("Cache-Control = %q", cc)
		}
		html := e.html(rr)
		wantAll158(t, html, `data-r158-locked="true"`, `data-r158-focus="review"`, "What changes at the next pass",
			"This change archives and deletes nothing at the next pass.", `data-degree="none"`,
			`hx-put="/ui/admin/retention/policy/max_age" hx-include="closest form"`, "Estimate as of 09:12:40Z.", "within 5m",
			`hx-get="/ui/admin/retention/policy?focus=max_age"`)
		wantAll158(t, row158(t, html, retention.FieldMaxAge), "<s>No limit</s>", "<strong>45d</strong>", "In review", "<s>default</s>", "<span>set here</span>")
		wantAll158(t, row158(t, html, retention.FieldMaxSize), "data-r158-edit", " disabled>Edit")
		wantNone158(t, html, "data-r158-confirm", "r158-segments")
		if hidden158(t, html, "value") != "45d" || hidden158(t, html, "degree") != "none" || hidden158(t, html, "base") != e.mgr.View().Base ||
			hidden158(t, html, "generated_at") != "2026-12-25T09:12:40Z" {
			t.Errorf("hidden inputs wrong in %s", html)
		}
	})

	t.Run("confirm, archived first", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, true, false)
		e.store(retention.Change{retention.FieldMaxAge: str158("30d")})
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", age("7")))
		wantAll158(t, html, `data-degree="confirm"`, `<span class="r158-n">3</span><span class="r158-sub">segments · 180.0 MB</span>`,
			"Oldest data on local disk moves from Dec 15 09:12 to Dec 18 09:12 UTC.",
			"<code>d10</code>", "Dec 15 09:12-10:12", "60.0 MB", "archive, then delete",
			"Save this policy?", "At the next retention pass, within 5m, Logpond archives 3 segments (180.0 MB) to s3 and then deletes them from local disk. You can rehydrate them later.",
			`class="r158-confirm r158-confirm-confirm"`, `hx-vals='{"confirm":"true"}'`, `@click="confirm()"`)
		wantAll158(t, row158(t, html, retention.FieldMaxAge), "<s>30d</s>", "<strong>7d</strong>")
		wantNone158(t, html, "data-r158-ack", "deletes nothing", "would be removed by the current policy")
	})

	t.Run("acknowledge, deleted for good", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, false, false)
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", age("7")))
		wantAll158(t, html, `data-degree="acknowledge"`, `r158-tile r158-tile-bad"><span class="r158-cap">Deleted, no archive copy</span><span class="r158-n">3</span>`,
			"Save this policy and delete data for good?",
			"At the next retention pass, within 5m, Logpond deletes 3 segments (180.0 MB) with no archive copy. No archive backend is configured, so nothing is archived first. This can&#39;t be undone.",
			"I understand 3 segments (180.0 MB) will be deleted for good", `:disabled="!ack"`, "Delete and save policy", "r158-danger-fill", ">delete</td>")
	})

	t.Run("acknowledge, archiving turned off", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, true, false)
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", url.Values{"field": {"archive_before_delete"}}))
		wantAll158(t, html, `data-degree="acknowledge"`, "I understand later passes delete segments without archiving them",
			"Archive before delete is being turned off, so later passes delete segments without archiving them.")
		wantAll158(t, row158(t, html, retention.FieldArchiveBeforeDelete), "<s>yes</s>", "<strong>no</strong>")
		if hidden158(t, html, "value") != "false" {
			t.Error("the review does not carry value=false")
		}
		// Checked, it stays on, which changes nothing.
		html = e.html(e.do("GET", "/ui/admin/retention/policy/preview", url.Values{"field": {"archive_before_delete"}, "value": {"true"}}))
		wantAll158(t, html, `data-degree="none"`)
	})

	t.Run("already planned and adds nothing", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, false, false)
		e.store(retention.Change{retention.FieldMaxAge: str158("7d")})
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", url.Values{"field": {"max_size"}, "value": {"300"}, "unit": {"MB"}}))
		wantAll158(t, html, "3 of these would be removed by the current policy at its next pass anyway.", `<span class="r158-n">5</span>`)
		html = e.html(e.do("GET", "/ui/admin/retention/policy/preview", url.Values{"field": {"max_size"}, "value": {"900"}, "unit": {"MB"}}))
		wantAll158(t, html, "This change adds nothing to what the current policy removes.", `data-degree="none"`)
		wantNone158(t, html, "deletes nothing at the next pass")
	})

	t.Run("protected later", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, false, true)
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", age("7")))
		wantAll158(t, html, `data-degree="acknowledge"`, "3 more segments (180.0 MB) sealed in the last hour follow once their hour is up, 3 with no archive copy.",
			"I understand 3 segments (180.0 MB) will be deleted for good",
			"Once their hour is up, Logpond deletes 3 segments (180.0 MB) sealed in the last hour with no archive copy.")
		wantNone158(t, html, "deletes nothing at the next pass", "r158-segments")
	})

	t.Run("more than fifty", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{}, true, false)
		for i := 0; i < 60; i++ {
			start := retention158Now.Add(-40*24*time.Hour + time.Duration(i)*time.Hour)
			if err := e.cat.InsertSegment(context.Background(), catalog.Segment{
				ID: fmt.Sprintf("x%02d", i), State: catalog.StateSealed, TimeStart: start, TimeEnd: start.Add(time.Hour), RowCount: 1, SizeBytes: 1 << 20, CreatedAt: start,
				LocalPath: sql.NullString{String: "/tmp/x", Valid: true}, SealedAt: sql.NullTime{Time: start.Add(time.Hour), Valid: true},
			}); err != nil {
				t.Fatal(err)
			}
		}
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", age("7")))
		wantAll158(t, html, "Showing the 50 oldest of 63. The API returns all of them.", "<code>x49</code>")
		wantNone158(t, html, "<code>x50</code>")
	})

	t.Run("reset", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{MaxSize: "50GB", MaxSizeSource: retention.SourceFile}, true, false)
		e.mgr.SetConfig(retention.ConfigLayer{Interval: 5 * time.Minute})
		e.store(retention.Change{retention.FieldMaxAge: str158("30d"), retention.FieldArchiveBeforeDelete: str158("false")})
		e.mgr.SetConfig(retention.ConfigLayer{MaxSize: "50GB", MaxSizeSource: retention.SourceFile, Interval: 5 * time.Minute})
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview?reset=1", nil))
		wantAll158(t, html, "Reset to config: what changes at the next pass", "Removes the 2 values set here. Max disk size stays 50GB from the config file.",
			`data-degree="none"`, `hx-delete="/ui/admin/retention/policy" hx-include="closest form"`, ">Reset to config</button>", `hx-get="/ui/admin/retention/policy"`)
		wantAll158(t, row158(t, html, retention.FieldMaxAge), "<s>30d</s>", "<strong>No limit</strong>", "<s>set here</s>", "<span>default</span>", "In review")
		wantAll158(t, row158(t, html, retention.FieldArchiveBeforeDelete), "<s>no</s>", "<strong>yes</strong>")
		wantNone158(t, row158(t, html, retention.FieldMaxSize), "In review")
		wantNone158(t, html, `type="hidden" name="value"`, `type="hidden" name="no_limit"`)
	})

	t.Run("refusals", func(t *testing.T) {
		e := retention158UI(t, retention.ConfigLayer{MaxSize: "50GB", MaxSizeSource: retention.SourceFile}, true, false)
		for _, c := range []struct {
			vals url.Values
			want string
		}{
			{url.Values{"field": {"max_age"}, "value": {"0"}, "unit": {"h"}}, "Max age must be at least 1 hour. To keep data until the disk size limit, choose No limit."},
			{url.Values{"field": {"max_age"}, "value": {""}, "unit": {"d"}}, "Max age must be a whole number of hours or days"},
			{url.Values{"field": {"max_age"}, "value": {"4000"}, "unit": {"d"}}, "Max age must be at most 3650 days."},
			{url.Values{"field": {"evaluation_interval"}, "value": {"1"}, "unit": {"m"}}, "Unknown retention field."},
		} {
			rr := e.do("GET", "/ui/admin/retention/policy/preview", c.vals)
			if rr.Code != 400 || !strings.Contains(rr.Body.String(), c.want) {
				t.Errorf("%v = %d %q, want 400 %q", c.vals, rr.Code, rr.Body.String(), c.want)
			}
		}
		// A field config sets shows the refused line, not a 4xx.
		html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", url.Values{"field": {"max_size"}, "value": {"35"}, "unit": {"GB"}}))
		wantAll158(t, html, "<strong>Nothing was saved.</strong> Max disk size is now set in the config file, so it can&#39;t be changed here.", `data-r158-focus="message"`)
		e.rec.Flush()
		if rows := e.rec.Rows(); len(rows) != 0 {
			t.Errorf("previews wrote audit rows: %+v", rows)
		}
	})
}

// reviewed158 reviews a change and returns the form a save sends.
func (e *retention158Env) reviewed158(vals url.Values) url.Values {
	e.t.Helper()
	html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", vals))
	out := url.Values{}
	for _, k := range []string{"degree", "base", "generated_at"} {
		out.Set(k, hidden158(e.t, html, k))
	}
	if strings.Contains(html, `<input type="hidden" name="no_limit"`) {
		out.Set("no_limit", "on")
	} else if !vals.Has("reset") {
		out.Set("value", hidden158(e.t, html, "value"))
	}
	return out
}

func details158(t *testing.T, row catalog.AuditEvent) map[string]any {
	t.Helper()
	var d map[string]any
	if err := json.Unmarshal([]byte(row.DetailsJSON), &d); err != nil {
		t.Fatalf("details %q: %v", row.DetailsJSON, err)
	}
	return d
}

func TestRetention158_SaveAndAudit(t *testing.T) {
	e := retention158UI(t, retention.ConfigLayer{}, true, false)
	form := e.reviewed158(url.Values{"field": {"max_age"}, "value": {"30"}, "unit": {"d"}})
	html := e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form))
	wantAll158(t, html, "Policy saved. It applies at the next retention pass, within 5m.", `data-r158-focus="message"`, "Changed by anonymous", "just now", "Reset to config")
	wantAll158(t, row158(t, html, retention.FieldMaxAge), ">30d</strong>", "set here")
	wantNone158(t, html, "data-r158-review-panel", `data-r158-locked="true"`)

	// A confirm-degree save without confirm comes back for review.
	form = e.reviewed158(url.Values{"field": {"max_age"}, "value": {"7"}, "unit": {"d"}})
	if form.Get("degree") != "confirm" {
		t.Fatalf("degree = %q", form.Get("degree"))
	}
	html = e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form))
	wantAll158(t, html, "What changes at the next pass", `data-degree="confirm"`)
	wantNone158(t, html, "Review again.")
	if e.mgr.View().Field(retention.FieldMaxAge).Value != "30d" {
		t.Fatal("saved without confirm")
	}
	form.Set("confirm", "true")
	html = e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form))
	wantAll158(t, html, "Policy saved.")
	wantAll158(t, row158(t, html, retention.FieldMaxAge), ">7d</strong>")

	// No limit removes the stored value.
	form = e.reviewed158(url.Values{"field": {"max_age"}, "no_limit": {"on"}})
	if form.Get("no_limit") != "on" || form.Has("value") {
		t.Fatalf("form = %v", form)
	}
	html = e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form))
	wantAll158(t, html, "No limit set.", "Policy saved.")

	// Failures are written by the recorder's own writer, so they are
	// told apart by outcome, not by position.
	e.rec.Flush()
	var ok, failed []catalog.AuditEvent
	for _, r := range e.rec.Rows() {
		if r.Outcome == "success" {
			ok = append(ok, r)
		} else {
			failed = append(failed, r)
		}
	}
	if len(ok) != 3 || len(failed) != 1 {
		t.Fatalf("audit rows: %d successes and %d failures, want 3 and 1", len(ok), len(failed))
	}
	first := details158(t, ok[0])
	if ok[0].Action != "retention.policy.update" || ok[0].TargetType != "retention_policy" || ok[0].TargetID != "max_age" ||
		first["reviewed_degree"] != "none" || first["after"] == nil {
		t.Errorf("first row = %+v", ok[0])
	}
	// The refusal is a failure with the API's code, though it answered 200.
	if details158(t, failed[0])["error"] != "confirmation_required" || failed[0].Status != 200 || failed[0].Action != "retention.policy.update" {
		t.Errorf("refusal row = %+v", failed[0])
	}
	second := details158(t, ok[1])
	preview, _ := second["preview"].(map[string]any)
	if second["confirmed"] != true || second["reviewed_degree"] != "confirm" || preview["confirmation"] != "confirm" || preview["totals"] == nil || preview["added"] == nil || preview["protected_later"] == nil {
		t.Errorf("confirmed row details = %s", ok[1].DetailsJSON)
	}
}

func TestRetention158_SaveNeedsAReview(t *testing.T) {
	e := retention158UI(t, retention.ConfigLayer{}, false, false)
	good := e.reviewed158(url.Values{"field": {"max_age"}, "value": {"30"}, "unit": {"d"}})
	without := func(k, v string) url.Values {
		out := url.Values{}
		for key, vals := range good {
			out[key] = vals
		}
		if v == "" {
			out.Del(k)
		} else {
			out.Set(k, v)
		}
		out.Set("confirm", "true")
		return out
	}
	for name, form := range map[string]url.Values{
		"no degree":      without("degree", ""),
		"unknown degree": without("degree", "sure"),
		"no base":        without("base", ""),
		"bad time":       without("generated_at", "yesterday"),
		"no time":        without("generated_at", ""),
	} {
		for _, q := range [][2]string{{"PUT", "/ui/admin/retention/policy/max_age"}, {"DELETE", "/ui/admin/retention/policy"}} {
			if rr := e.do(q[0], q[1], form); rr.Code != 400 || !strings.Contains(rr.Body.String(), "Review the change before saving it.") {
				t.Errorf("%s: %s = %d %q, want 400", name, q[0], rr.Code, rr.Body.String())
			}
		}
	}
	if rr := e.do("PUT", "/ui/admin/retention/policy/evaluation_interval", good); rr.Code != 400 {
		t.Errorf("unknown field = %d", rr.Code)
	}
	if rr := e.do("DELETE", "/ui/admin/retention/policy/max_age", nil); rr.Code != 400 {
		t.Errorf("remove with no base = %d", rr.Code)
	}
	if e.mgr.View().Field(retention.FieldMaxAge).UIValue != nil {
		t.Fatal("a save with no review stored a value")
	}
	// A value the row's check missed answers 400 with its sentence.
	bad := without("value", "0h")
	if rr := e.do("PUT", "/ui/admin/retention/policy/max_age", bad); rr.Code != 400 || !strings.Contains(rr.Body.String(), "at least 1 hour") {
		t.Errorf("floor = %d %q", rr.Code, rr.Body.String())
	}
}

func TestRetention158_StaleReviewsAndConflicts(t *testing.T) {
	e := retention158UI(t, retention.ConfigLayer{}, false, false)
	// Another admin saves a field between the review and the save.
	form := e.reviewed158(url.Values{"field": {"max_age"}, "value": {"30"}, "unit": {"d"}})
	e.store(retention.Change{retention.FieldMaxSize: str158("900GB")})
	html := e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form))
	wantAll158(t, html, "Review again.", `data-r158-focus="review"`)
	if hidden158(t, html, "base") != e.mgr.View().Base || hidden158(t, html, "value") != "30d" {
		t.Error("the new review does not carry the current base and the value")
	}

	// A review left open for more than ten minutes is made again.
	form = e.reviewed158(url.Values{"field": {"max_age"}, "value": {"30"}, "unit": {"d"}})
	form.Set("generated_at", retention158Now.Add(-11*time.Minute).Format(time.RFC3339Nano))
	wantAll158(t, e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form)), "Review again.")

	// Config takes the field over: the save is refused in the section.
	e.rec.Flush()
	form = e.reviewed158(url.Values{"field": {"max_age"}, "value": {"30"}, "unit": {"d"}})
	e.mgr.SetConfig(retention.ConfigLayer{MaxAge: "14d", MaxAgeSource: retention.SourceFile, Interval: 5 * time.Minute})
	html = e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form))
	wantAll158(t, html, "<strong>Nothing was saved.</strong> Max age is now set in the config file, so it can&#39;t be changed here.")
	wantAll158(t, row158(t, html, retention.FieldMaxAge), ">14d</strong>", "set in config file")
	e.rec.Flush()

	// Remove UI value with a stale base shows the review; with the
	// current one it removes the value.
	e.mgr.SetConfig(retention.ConfigLayer{MaxSize: "20GB", MaxSizeSource: retention.SourceEnv, Interval: 5 * time.Minute})
	html = e.html(e.do("DELETE", "/ui/admin/retention/policy/max_size", url.Values{"base": {"stale"}}))
	wantAll158(t, html, "Review again.", "Removes the value 900GB set here, which is ignored. Max disk size stays 20GB from an env var.", `name="no_limit" value="on"`)
	if e.mgr.View().Field(retention.FieldMaxSize).UIValue == nil {
		t.Fatal("a stale Remove UI value removed the value")
	}
	html = e.html(e.do("DELETE", "/ui/admin/retention/policy/max_size", url.Values{"base": {e.mgr.View().Base}}))
	wantAll158(t, html, "Policy saved.")
	wantNone158(t, row158(t, html, retention.FieldMaxSize), "ignored", "Remove UI value")

	e.rec.Flush()
	codes := map[string]int{}
	for _, r := range e.rec.Rows() {
		if r.Outcome == "failure" {
			codes[fmt.Sprint(details158(t, r)["error"])] += max(r.RepeatCount, 1)
			if r.Status != 200 {
				t.Errorf("refusal status = %d, want 200", r.Status)
			}
		}
	}
	if codes["confirmation_required"] != 3 || codes["retention_conflict"] != 1 {
		t.Errorf("failure rows by code = %v", codes)
	}
}

func TestRetention158_Reset(t *testing.T) {
	e := retention158UI(t, retention.ConfigLayer{}, true, false)
	e.store(retention.Change{retention.FieldMaxAge: str158("30d"), retention.FieldArchiveBeforeDelete: str158("false")})
	form := e.reviewed158(url.Values{"reset": {"1"}})
	html := e.html(e.do("DELETE", "/ui/admin/retention/policy", form))
	wantAll158(t, html, "Policy saved.", "No limit set.")
	wantNone158(t, html, "Reset to config</button>")
	e.rec.Flush()
	rows := e.rec.Rows()
	if len(rows) != 1 || rows[0].Action != "retention.policy.reset" || rows[0].Outcome != "success" {
		t.Fatalf("rows = %+v", rows)
	}
}

// Back from a review names the row whose Edit takes focus.
func TestRetention158_BackFocus(t *testing.T) {
	e := retention158UI(t, retention.ConfigLayer{}, false, false)
	wantAll158(t, e.html(e.do("GET", "/ui/admin/retention/policy?focus=max_size", nil)), `data-r158-focus="edit:max_size"`)
	wantNone158(t, e.html(e.do("GET", "/ui/admin/retention/policy?focus=nope", nil)), "data-r158-focus")
}

// apply158 saves ch and returns the preview and the view after it.
func apply158(m *retention.Manager, ctx context.Context, ch retention.Change, confirm bool, reviewed retention.Reviewed, actor string) (retention.Preview, retention.View, error) {
	saved, err := m.Apply(ctx, ch, confirm, reviewed, actor)
	return saved.Preview, saved.After, err
}

// A save with a current review and no confirm comes back to the review
// without the line that says the policy changed since.
func TestRetention158_UnconfirmedSaveIsNotStale(t *testing.T) {
	e := retention158UI(t, retention.ConfigLayer{}, false, false)
	form := e.reviewed158(url.Values{"field": {"max_age"}, "value": {"7"}, "unit": {"d"}})
	if form.Get("degree") != retention.ConfirmAcknowledge {
		t.Fatalf("degree = %q", form.Get("degree"))
	}
	html := e.html(e.do("PUT", "/ui/admin/retention/policy/max_age", form))
	wantAll158(t, html, `data-r158-focus="review"`, "What changes at the next pass")
	wantNone158(t, html, "Review again.", "Policy saved.")
	if e.mgr.View().Field(retention.FieldMaxAge).UIValue != nil {
		t.Error("a save without confirm stored the value")
	}
}

// Reviewing the value a row already has answers the plain section with
// a line saying so, and no review to save.
func TestRetention158_UnchangedReview(t *testing.T) {
	e := retention158UI(t, retention.ConfigLayer{}, false, false)
	e.store(retention.Change{retention.FieldMaxAge: str158("30d")})
	html := e.html(e.do("GET", "/ui/admin/retention/policy/preview", url.Values{"field": {"max_age"}, "value": {"30"}, "unit": {"d"}}))
	wantAll158(t, html, "No change. That is the value already in effect.", `data-r158-focus="message"`, `data-r158-locked="false"`)
	wantNone158(t, html, "What changes at the next pass", "In review", "Save policy")
	// No limit on a field with no limit is the same.
	html = e.html(e.do("GET", "/ui/admin/retention/policy/preview", url.Values{"field": {"max_size"}, "no_limit": {"on"}}))
	wantAll158(t, html, "No change.")
}

package ui

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/go-chi/chi/v5"
)

// newAdminServer builds a Server backed by an in-temp-dir catalog and a
// freshly-loaded facets registry. No archive backend is wired so the
// archive HTMX endpoints return their guard-path responses.
func newAdminServer(t *testing.T) (*Server, *catalog.Catalog) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(context.Background(), config.Defaults()); err != nil {
		t.Fatalf("load facets: %v", err)
	}
	s, err := New(Options{
		Catalog: cat,
		Facets:  reg,
		Archive: ArchiveInfo{Kind: "s3", Detail: "s3://logs", Bucket: "logs"},
		RetentionInfo: RetentionInfo{
			MaxAge: "30d", MaxSize: "20GB", ArchiveBeforeDelete: true,
		},
		FacetSampleSize: 24,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, cat
}

// mountAdmin builds a chi router with the server attached and returns
// it. Lets tests fire requests against /admin and /ui/admin/* with
// real routing semantics.
func mountAdmin(t *testing.T, s *Server) http.Handler {
	t.Helper()
	r := chi.NewRouter()
	s.Register(r)
	return r
}

// TestAdminTabs_EachRouteRendersItsSections checks every Admin tab
// (#124) has its own URL, renders only its own sections and marks its
// tab as the current page.
func TestAdminTabs_EachRouteRendersItsSections(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)

	// Markers of every section, by the tab that owns them.
	sections := map[string][]string{
		"/admin": {
			`id="storage-pane"`, `hx-get="/ui/admin/storage"`,
			`id="retention-pane"`, `hx-post="/ui/admin/retention/run?dry_run=true"`, `hx-post="/ui/admin/retention/run?dry_run=false"`,
			`id="archive-pane"`, `hx-post="/ui/admin/archive/verify"`,
		},
		"/admin/alerts":   {`id="alerts-pane"`, `x-data="alertsAdmin()"`, "Send test to all"},
		"/admin/segments": {`id="segments-pane"`, `hx-get="/ui/admin/segments"`, "+ Import segment", `hx-post="/ui/admin/import"`},
		"/admin/facets":   {`id="facets-pane"`, "+ Add facet", `hx-post="/ui/admin/facets"`, "Segment sample size: 24"},
	}
	titles := map[string]string{
		"/admin":          "<title>Admin · Logpond</title>",
		"/admin/alerts":   "<title>Alerts · Admin · Logpond</title>",
		"/admin/segments": "<title>Segments · Admin · Logpond</title>",
		"/admin/facets":   "<title>Facets · Admin · Logpond</title>",
	}
	for path, own := range sections {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: status %d body=%s", path, rr.Code, rr.Body.String())
		}
		html := rr.Body.String()
		for _, want := range append(own, "adminView()", titles[path], `<nav class="admin-tabs" aria-label="Admin sections">`) {
			if !strings.Contains(html, want) {
				t.Errorf("%s: missing %q", path, want)
			}
		}
		for other, markers := range sections {
			if other == path {
				continue
			}
			for _, m := range markers {
				if strings.Contains(html, m) {
					t.Errorf("%s: has %q, which belongs to %s", path, m, other)
				}
			}
		}
		// Every tab is a link; only this one is the current page.
		for tab := range sections {
			link := `<a href="` + tab + `"`
			if !strings.Contains(html, link) {
				t.Errorf("%s: no tab link to %s", path, tab)
			}
			current := link + ` aria-current="page"`
			if got := strings.Contains(html, current); got != (tab == path) {
				t.Errorf("%s: tab %s aria-current=%v", path, tab, got)
			}
		}
		if n := strings.Count(html, `aria-current="page"`); n != 1 {
			t.Errorf("%s: %d tabs marked current, want 1", path, n)
		}
	}
	// S3 variant: no script-only Test invocation button.
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if strings.Contains(rr.Body.String(), "Test invocation") {
		t.Errorf("S3 variant should not show Test invocation button")
	}
}

// TestAdminTabs_UnknownTabIs404 checks a mistyped tab URL is not served
// as some other tab.
func TestAdminTabs_UnknownTabIs404(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/admin/nope", nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("status %d, want 404", rr.Code)
	}
}

// TestAdminTabs_AlertsTabCountsTriggered checks the Alerts tab shows
// the number of enabled alerts whose rule is true, and no badge when
// none is.
func TestAdminTabs_AlertsTabCountsTriggered(t *testing.T) {
	t.Parallel()
	s, cat := newAdminServer(t)
	r := mountAdmin(t, s)
	ctx := context.Background()
	now := time.Now().UTC()

	get := func() string {
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/admin/segments", nil))
		return rr.Body.String()
	}
	if html := get(); strings.Contains(html, `class="admin-tab-count"`) {
		t.Fatalf("badge shown with no alerts")
	}

	for i, name := range []string{"a", "b", "c"} {
		id := "sq-" + name
		if err := cat.InsertSavedQuery(ctx, catalog.SavedQuery{ID: id, Name: name, QueryJSON: `{}`}); err != nil {
			t.Fatal(err)
		}
		rule := catalog.AlertRule{SavedQueryID: id, Enabled: true, Comparator: "above", Threshold: 1, Window: "5m", Delivery: "webhook", Target: "http://example.test"}
		if err := cat.UpsertAlert(ctx, rule, now); err != nil {
			t.Fatal(err)
		}
		// a and b trigger, c stays ok.
		if i < 2 {
			chk := catalog.AlertCheck{CheckedAt: now, Count: 5, Exact: true, State: catalog.AlertStateTriggered, TriggeredAt: sql.NullTime{Time: now, Valid: true}}
			if err := cat.RecordAlertCheck(ctx, id, chk); err != nil {
				t.Fatal(err)
			}
		}
	}
	want := `>Alerts<span class="admin-tab-count" title="2 triggered">2<span class="admin-tab-count-label"> triggered</span></span>`
	if html := get(); !strings.Contains(html, want) {
		t.Fatalf("Alerts tab badge missing; want %q in\n%s", want, html)
	}
}

func TestAdminPage_ScriptBackendVariant(t *testing.T) {
	t.Parallel()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := facets.New(facets.Options{Catalog: cat})
	_ = reg.Load(context.Background(), config.Defaults())
	s, err := New(Options{
		Catalog:       cat,
		Facets:        reg,
		Archive:       ArchiveInfo{Kind: "script", Detail: "/etc/logpond/archive.sh", Path: "/etc/logpond/archive.sh", Timeout: "10m"},
		RetentionInfo: RetentionInfo{MaxAge: "30d"},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r := mountAdmin(t, s)

	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	html := rr.Body.String()
	for _, want := range []string{
		"/etc/logpond/archive.sh",
		`hx-post="/ui/admin/archive/test"`,
		"Test invocation",
		"Capabilities",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("script variant missing %q", want)
		}
	}
}

func TestAdminFacets_AddDeleteFlow(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)

	// Add a new ui-source facet via the form endpoint.
	form := url.Values{}
	form.Set("name", "user_id")
	form.Set("field", "attributes.user.id")
	form.Set("display_label", "User ID")
	form.Set("cardinality_cap", "25")
	form.Set("value_type", "string")
	req := httptest.NewRequest(http.MethodPost, "/ui/admin/facets", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("create status %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "user_id") {
		t.Errorf("create response missing new facet; got %s", rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), `hx-delete="/ui/admin/facets/user_id"`) {
		t.Errorf("response missing delete affordance")
	}

	// Delete the same facet — should return the table without it.
	req = httptest.NewRequest(http.MethodDelete, "/ui/admin/facets/user_id", nil)
	rr = httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("delete status %d body=%s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "user_id") {
		t.Errorf("delete response still mentions user_id")
	}
}

func TestAdminFacets_DeleteBuiltinReturnsConflict(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)
	req := httptest.NewRequest(http.MethodDelete, "/ui/admin/facets/service", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict {
		t.Errorf("delete builtin status %d, want 409", rr.Code)
	}
}

func TestAdminStorage_FragmentRenders(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)
	req := httptest.NewRequest(http.MethodGet, "/ui/admin/storage", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	for _, want := range []string{"Total local", "Sealed (local)", "Archived (off-host)"} {
		if !strings.Contains(rr.Body.String(), want) {
			t.Errorf("storage fragment missing %q", want)
		}
	}
}

func TestAdminSegments_EmptyState(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)
	req := httptest.NewRequest(http.MethodGet, "/ui/admin/segments", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "No segments match") {
		t.Errorf("empty-state copy missing; got %s", rr.Body.String())
	}
}

func TestAdminArchiveVerify_RendersFragmentWithoutBackend(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)
	req := httptest.NewRequest(http.MethodPost, "/ui/admin/archive/verify", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "archive backend not configured") {
		t.Errorf("expected guard message; got %s", rr.Body.String())
	}
}

func TestAdminRetentionRun_GuardWhenUnconfigured(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)
	req := httptest.NewRequest(http.MethodPost, "/ui/admin/retention/run?dry_run=true", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "retention evaluator not configured") {
		t.Errorf("expected guard message; got %s", rr.Body.String())
	}
}

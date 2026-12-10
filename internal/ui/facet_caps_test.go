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

	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/go-chi/chi/v5"
)

// fc155Env is a UI server whose config sets level's cap to 10, behind
// the access middleware so writes are audited.
type fc155Env struct {
	reg *facets.Registry
	rec *audittest.Rec
	h   http.Handler
}

func newFC155(t *testing.T) fc155Env {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	cfg := config.Defaults()
	cfg.Facets.Builtin.Level.Cap = 10
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	rec := audittest.NewWithCatalog(t, cat)
	s, err := New(Options{Catalog: cat, Facets: reg, Audit: rec.Recorder})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Use(auth.Access(auth.AccessOptions{Audit: rec.Recorder, Router: r}))
	s.Register(r)
	return fc155Env{reg: reg, rec: rec, h: r}
}

func (e fc155Env) do(method, path string, form url.Values) *httptest.ResponseRecorder {
	var req *http.Request
	if form != nil {
		req = httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		req = httptest.NewRequest(method, path, nil)
	}
	req.Header.Set("HX-Request", "true")
	rr := httptest.NewRecorder()
	e.h.ServeHTTP(rr, req)
	return rr
}

// fc155Row returns the table row for name.
func fc155Row(t *testing.T, html, name string) string {
	t.Helper()
	re := regexp.MustCompile(`(?s)<tr[^>]*data-facet-name="` + regexp.QuoteMeta(name) + `".*?</tr>`)
	m := re.FindString(html)
	if m == "" {
		t.Fatalf("row %s missing in %s", name, html)
	}
	return m
}

func TestFacetCaps155_TableRendering(t *testing.T) {
	e := newFC155(t)
	if _, _, err := e.reg.UpdateBuiltinCap(context.Background(), "host", 7); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.reg.UpdateBuiltinCap(context.Background(), "level", 25); err != nil {
		t.Fatal(err)
	}
	if _, err := e.reg.CreateUI(context.Background(), facets.CreateInput{Name: "rid", Field: "attributes.rid", CardinalityCap: 9}); err != nil {
		t.Fatal(err)
	}
	rr := e.do(http.MethodGet, "/ui/admin/facets", nil)
	html := rr.Body.String()

	service := fc155Row(t, html, "service")
	for _, want := range []string{`placeholder="default 100"`, `value=""`, `aria-label="Edit cap for service"`, ">built-in<", "data-auth-form", "data-auth-error"} {
		if !strings.Contains(service, want) {
			t.Errorf("service row missing %q: %s", want, service)
		}
	}
	for _, not := range []string{"fc155-badge", "fc155-hint", `name="display_label"`, "after-request"} {
		if strings.Contains(service, not) {
			t.Errorf("service row has %q", not)
		}
	}

	host := fc155Row(t, html, "host")
	if !strings.Contains(host, `value="7"`) || !strings.Contains(host, `placeholder="default 50"`) || strings.Contains(host, "fc155-badge") {
		t.Errorf("host row: %s", host)
	}

	level := fc155Row(t, html, "level")
	for _, want := range []string{`<span class="fc155-cap-value">10</span>`, "config wins, UI 25 ignored", `placeholder="config 10"`,
		`value="25"`, `aria-describedby="fc155-hint-level"`, "Config sets 10 and wins. Your value applies once that's removed."} {
		if !strings.Contains(level, want) {
			t.Errorf("level row missing %q: %s", want, level)
		}
	}

	rid := fc155Row(t, html, "rid")
	if !strings.Contains(rid, `name="display_label"`) || !strings.Contains(rid, "data-auth-error") || strings.Contains(rid, "after-request") {
		t.Errorf("custom row: %s", rid)
	}
}

// A config cap with no UI cap stored shows no badge; the hint is there
// for the editor.
func TestFacetCaps155_ConfigCapWithoutUICapHasNoBadge(t *testing.T) {
	e := newFC155(t)
	level := fc155Row(t, e.do(http.MethodGet, "/ui/admin/facets", nil).Body.String(), "level")
	if strings.Contains(level, "fc155-badge") || !strings.Contains(level, "fc155-hint") || !strings.Contains(level, `value=""`) {
		t.Errorf("level row: %s", level)
	}
}

func TestFacetCaps155_PatchRoute(t *testing.T) {
	e := newFC155(t)
	patch := func(name, v string) *httptest.ResponseRecorder {
		return e.do(http.MethodPatch, "/ui/admin/facets/"+name, url.Values{"cardinality_cap": {v}})
	}
	// An untouched Save with no UI cap sends an empty value: nothing stored.
	if rr := patch("host", ""); rr.Code != 200 {
		t.Fatalf("empty = %d %s", rr.Code, rr.Body)
	}
	if d, _ := e.reg.Get("host"); d.UICap != 0 || d.CapSource != facets.CapSourceDefault {
		t.Fatalf("empty save stored a cap: %+v", d)
	}
	e.rec.Flush()
	if rows := e.rec.Rows(); len(rows) != 1 || rows[0].Action != "facet.update" || strings.Contains(rows[0].DetailsJSON, "before") {
		t.Fatalf("no-op audit rows = %+v", rows)
	}

	if rr := patch("host", "7"); rr.Code != 200 || !strings.Contains(fc155Row(t, rr.Body.String(), "host"), `<span class="fc155-cap-value">7</span>`) {
		t.Fatalf("set = %d %s", rr.Code, rr.Body)
	}
	if rr := patch("host", ""); rr.Code != 200 {
		t.Fatal(rr.Body)
	}
	if d, _ := e.reg.Get("host"); d.UICap != 0 || d.CardinalityCap != 50 {
		t.Fatalf("clear: %+v", d)
	}
	for _, bad := range []string{"0", "1001", "abc", "7.5"} {
		rr := patch("host", bad)
		if rr.Code != 400 || !strings.Contains(rr.Body.String(), "Cap must be a whole number from 1 to 1000, or empty to remove it.") {
			t.Errorf("%q = %d %s", bad, rr.Code, rr.Body)
		}
	}
	// The label is fixed; the form doesn't send it, and one sent is ignored.
	if rr := e.do(http.MethodPatch, "/ui/admin/facets/level", url.Values{"cardinality_cap": {"25"}, "display_label": {"Severity"}}); rr.Code != 200 {
		t.Fatal(rr.Body)
	}
	if d, _ := e.reg.Get("level"); d.DisplayLabel != "Level" || d.UICap != 25 || d.CardinalityCap != 10 {
		t.Fatalf("level: %+v", d)
	}

	e.rec.Flush()
	var updates []catalog.AuditEvent
	for _, r := range e.rec.Rows() {
		if r.Action == "facet.update" && r.Outcome == "success" {
			updates = append(updates, r)
		}
	}
	last := updates[len(updates)-1]
	if last.TargetID != "level" || !strings.Contains(last.DetailsJSON, `"ui_cardinality_cap":25`) {
		t.Errorf("last update = %+v", last)
	}
}

func TestFacetCaps155_CustomRowMessagesAndAudit(t *testing.T) {
	e := newFC155(t)
	form := url.Values{"name": {"rid"}, "field": {"attributes.rid"}, "cardinality_cap": {"9"}}
	if rr := e.do(http.MethodPost, "/ui/admin/facets", form); rr.Code != 200 {
		t.Fatal(rr.Body)
	}
	if rr := e.do(http.MethodPost, "/ui/admin/facets", form); rr.Code != 409 || !strings.Contains(rr.Body.String(), `Facet "rid" already exists`) {
		t.Errorf("duplicate = %d %s", rr.Code, rr.Body)
	}
	if rr := e.do(http.MethodPatch, "/ui/admin/facets/rid", url.Values{"cardinality_cap": {"12"}}); rr.Code != 200 {
		t.Fatal(rr.Body)
	}
	if rr := e.do(http.MethodDelete, "/ui/admin/facets/rid", nil); rr.Code != 200 {
		t.Fatal(rr.Body)
	}
	if rr := e.do(http.MethodDelete, "/ui/admin/facets/rid", nil); rr.Code != 404 || !strings.Contains(rr.Body.String(), "no longer exists") {
		t.Errorf("second delete = %d %s", rr.Code, rr.Body)
	}
	if rr := e.do(http.MethodDelete, "/ui/admin/facets/level", nil); rr.Code != 409 || !strings.Contains(rr.Body.String(), `Facet "level" can't be changed or removed here`) {
		t.Errorf("built-in delete = %d %s", rr.Code, rr.Body)
	}
	// A form that doesn't parse is still recorded as facet.create.
	bad := httptest.NewRequest(http.MethodPost, "/ui/admin/facets", strings.NewReader("name=%zz"))
	bad.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	bad.Header.Set("HX-Request", "true")
	badRR := httptest.NewRecorder()
	e.h.ServeHTTP(badRR, bad)
	if badRR.Code != 400 {
		t.Errorf("bad form = %d %s", badRR.Code, badRR.Body)
	}
	e.rec.Flush()
	badCreate := false
	for _, r := range e.rec.Rows() {
		if r.Action == "facet.create" && r.Status == http.StatusBadRequest {
			badCreate = true
		}
	}
	if !badCreate {
		t.Errorf("bad form not recorded as facet.create: %+v", e.rec.Rows())
	}
	seen := map[string]bool{}
	for _, r := range e.rec.Rows() {
		if r.Outcome == "success" && r.TargetID == "rid" && strings.Contains(r.DetailsJSON, `"name":"rid"`) {
			seen[r.Action] = true
		}
	}
	for _, a := range []string{"facet.create", "facet.update", "facet.delete"} {
		if !seen[a] {
			t.Errorf("no %s row with details: %+v", a, e.rec.Rows())
		}
	}
}

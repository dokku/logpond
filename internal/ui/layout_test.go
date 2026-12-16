package ui

import (
	"html/template"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/go-chi/chi/v5"
)

// withFiles returns the embedded assets plus extra files, the way a
// feature adds files to the tree.
func withFiles(t *testing.T, extra map[string]string) fs.FS {
	t.Helper()
	m := fstest.MapFS{}
	err := fs.WalkDir(assets, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := fs.ReadFile(assets, p)
		if err != nil {
			return err
		}
		m[p] = &fstest.MapFile{Data: data}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for p, body := range extra {
		m[p] = &fstest.MapFile{Data: []byte(body)}
	}
	return m
}

func sampleEvent() eventView {
	return eventView{
		TimestampISO: "2026-05-12T14:55:33.882Z",
		Source:       "default",
		Host:         "app-1",
		HasHost:      true,
		Raw:          `{"msg":"hi"}`,
		Attributes:   map[string]any{"http": map[string]any{"status": "500"}},
	}
}

// TestSlots_EmptyRenderNothing checks every slot is defined and renders
// nothing when no feature has added a fragment.
func TestSlots_EmptyRenderNothing(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	for _, slot := range slotNames {
		// Only slots no feature has filled yet are expected to be empty.
		if frags, _ := fs.Glob(assets, "templates/slots/"+slot+"/*.html"); len(frags) > 0 {
			continue
		}
		body, err := tmpl.render("slot/"+slot, pageData{})
		if err != nil {
			t.Fatalf("slot %s: %v", slot, err)
		}
		if len(body) != 0 {
			t.Errorf("empty slot %s rendered %q", slot, body)
		}
	}
}

// TestSlots_EveryNameHasAHost keeps slotNames and the host templates in
// step: each slot must be rendered by at least one template.
func TestSlots_EveryNameHasAHost(t *testing.T) {
	t.Parallel()
	var all strings.Builder
	err := fs.WalkDir(assets, "templates", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := fs.ReadFile(assets, p)
		all.Write(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, slot := range slotNames {
		if !strings.Contains(all.String(), `{{template "slot/`+slot+`"`) &&
			!strings.Contains(all.String(), `{{- template "slot/`+slot+`"`) {
			t.Errorf("slot %s is not rendered by any template", slot)
		}
	}
}

// TestSlots_FragmentRendersInHost drops a fragment into each slot folder
// and checks it renders where the host template puts the slot, with the
// host's data.
func TestSlots_FragmentRendersInHost(t *testing.T) {
	t.Parallel()
	files := map[string]string{}
	for _, slot := range slotNames {
		files["templates/slots/"+slot+"/90-test.html"] = `<i data-slot="` + slot + `">{{printf "%T" .}}</i>`
	}
	// Fragments render in file name order.
	files["templates/slots/search-toolbar/10-first.html"] = `{{define "slots/search-toolbar/10-first.html"}}<i data-first></i>{{end}}`
	// Row attribute fragments see the event and the row's field.
	files["templates/slots/row-attr-actions/50-field.html"] = `<b>{{.Field}}={{.Value}}@{{.Event.Source}}</b>`
	tmpl, err := loadTemplates(withFiles(t, files))
	if err != nil {
		t.Fatal(err)
	}

	page := func(name, view string, body any) string {
		t.Helper()
		out, err := tmpl.render(name, pageData{Title: "T", View: view, Page: body})
		if err != nil {
			t.Fatalf("render %s: %v", name, err)
		}
		return string(out)
	}
	search := page("search.html", "search", searchPage{})
	results, err := tmpl.render("fragments/result_list.html", resultsView{Events: []eventView{sampleEvent()}})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		slot, html, after, before, data string
	}{
		{"topbar-controls", search, `class="status"`, `class="theme"`, "ui.pageData"},
		{"search-toolbar", search, `>Search</button>`, `id="facets"`, "ui.pageData"},
		{"search-more-menu", search, `Tail this query</a>`, `class="more-menu-status"`, "ui.pageData"},
		{"search-below-bar", search, `id="suggestions"`, `class="row submit-row"`, "ui.pageData"},
		{"search-time-row", search, `name="to"`, `class="row search-bar-row"`, "ui.pageData"},
		{"page-overlays", search, `</main>`, `</body>`, "ui.pageData"},
		{"results-header-actions", string(results), `rows scanned</span>`, `</header>`, "ui.resultsView"},
		{"results-above-list", string(results), `</header>`, `class="result-rows"`, "ui.resultsView"},
		{"row-detail-actions", string(results), `class="raw"`, `</li>`, "ui.eventView"},
		{"row-attr-actions", string(results), `<dt>source</dt>`, `</dl>`, "ui.attrSlotData"},
	}
	for _, c := range cases {
		marker := `<i data-slot="` + c.slot + `">` + c.data + `</i>`
		i := strings.Index(c.html, marker)
		if i < 0 {
			t.Errorf("slot %s: fragment %q not rendered", c.slot, marker)
			continue
		}
		if a := strings.Index(c.html, c.after); a < 0 || a > i {
			t.Errorf("slot %s: fragment not after %q", c.slot, c.after)
		}
		if b := strings.Index(c.html[i:], c.before); b < 0 {
			t.Errorf("slot %s: fragment not before %q", c.slot, c.before)
		}
	}

	if first, test := strings.Index(search, `<i data-first>`), strings.Index(search, `data-slot="search-toolbar"`); first < 0 || first > test {
		t.Errorf("search-toolbar fragments not in file name order")
	}
	for _, want := range []string{"<b>source=default@default</b>", "<b>host=app-1@default</b>", "<b>@http.status=500@default</b>"} {
		if !strings.Contains(string(results), want) {
			t.Errorf("row-attr-actions missing %q", want)
		}
	}
	for name, body := range map[string]any{"tail.html": tailPage{}, "admin.html": adminPage{}} {
		if !strings.Contains(page(name, strings.TrimSuffix(name, ".html"), body), `data-slot="page-overlays"`) {
			t.Errorf("%s does not render page-overlays", name)
		}
	}
}

func TestSlots_UnknownFolderFails(t *testing.T) {
	t.Parallel()
	_, err := loadTemplates(withFiles(t, map[string]string{
		"templates/slots/serach-toolbar/37-x.html": `<i></i>`,
	}))
	if err == nil || !strings.Contains(err.Error(), "unknown slot") {
		t.Fatalf("err = %v, want unknown slot", err)
	}
}

// TestStaticBundles_ConcatenateInNameOrder checks app.js and app.css are
// every source file of their folder, in name order.
func TestStaticBundles_ConcatenateInNameOrder(t *testing.T) {
	t.Parallel()
	f := fstest.MapFS{
		"js/10-b.js":           {Data: []byte("b();")},
		"js/00-a.js":           {Data: []byte("a();\n")},
		"js/37-feature.js":     {Data: []byte("feature();\n")},
		"js/notes.txt":         {Data: []byte("skip")},
		"css/00-base.css":      {Data: []byte("a { color: red; }\n")},
		"css/40-feature.css":   {Data: []byte("b { color: blue; }\n")},
		"vendor/alpine.min.js": {Data: []byte("alpine")},
	}
	h, err := newStaticHandler(f, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	get := func(p, etag string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/"+p, nil)
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	// The bundles are served minified.
	js := get("js/app.js", "")
	if got, want := js.Body.String(), "a(),b(),feature()"; got != want {
		t.Errorf("js bundle = %q, want %q", got, want)
	}
	if ct := js.Header().Get("Content-Type"); ct != "application/javascript; charset=utf-8" {
		t.Errorf("js content-type %q", ct)
	}
	if cc := js.Header().Get("Cache-Control"); cc != "public, max-age=300" {
		t.Errorf("js Cache-Control %q", cc)
	}
	if got, want := get("css/app.css", "").Body.String(), "a{color:red}b{color:blue}"; got != want {
		t.Errorf("css bundle = %q, want %q", got, want)
	}
	etag := js.Header().Get("ETag")
	if etag == "" || etag != etagFor([]byte("a(),b(),feature()")) {
		t.Errorf("js bundle etag %q does not match its content", etag)
	}
	if rr := get("js/app.js", etag); rr.Code != http.StatusNotModified {
		t.Errorf("conditional bundle request: status %d, want 304", rr.Code)
	}
	if rr := get("vendor/alpine.min.js", ""); rr.Body.String() != "alpine" {
		t.Errorf("vendor asset body %q", rr.Body.String())
	}
}

// TestStaticBundles_MatchSourceFiles checks the served bundles are the
// files on disk, concatenated and then minified, so the unit test loader
// (tests/ui/unit/load-app.mjs, which loads the readable concatenation)
// and the server agree on the order.
func TestStaticBundles_MatchSourceFiles(t *testing.T) {
	t.Parallel()
	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	for _, b := range assetBundles {
		entries, err := os.ReadDir("static/" + b.Dir)
		if err != nil {
			t.Fatal(err)
		}
		var want strings.Builder
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), b.Ext) {
				continue
			}
			data, err := os.ReadFile("static/" + b.Dir + "/" + e.Name())
			if err != nil {
				t.Fatal(err)
			}
			want.Write(data)
			if len(data) > 0 && data[len(data)-1] != '\n' {
				want.WriteByte('\n')
			}
		}
		minified, err := minifyBundle(b, []byte(want.String()))
		if err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/static/"+b.Path, nil))
		if rr.Code != http.StatusOK || rr.Body.String() != string(minified) {
			t.Errorf("%s: status %d, body does not match the minified concatenated sources", b.Path, rr.Code)
		}
	}
}

// TestFeatureRoutes_Registered checks a route added with registerRoutes
// is served next to the core routes. Not parallel: it changes the
// package-level registry.
func TestFeatureRoutes_Registered(t *testing.T) {
	saved := featureRoutes
	t.Cleanup(func() { featureRoutes = saved })
	registerRoutes(func(s *Server, r Router) {
		r.Get("/ui/test-feature", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("feature"))
		})
	})

	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	for path, want := range map[string]string{"/ui/test-feature": "feature", "/tail": `id="tail-events"`} {
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), want) {
			t.Errorf("%s: status %d, body missing %q", path, rr.Code, want)
		}
	}
}

// TestRegisterIcons is not parallel: it changes the package-level icon
// set.
func TestRegisterIcons(t *testing.T) {
	const name = "test-feature-icon"
	t.Cleanup(func() { delete(lucideIcons, name) })
	svg := lucide(`<path d="M5 12h14"/>`)
	registerIcons(map[string]template.HTML{name: svg})
	registerIcons(map[string]template.HTML{name: svg}) // same markup twice is fine
	if icon(name) != svg {
		t.Fatalf("icon %q not served", name)
	}
	if icon("search") == "" {
		t.Fatal("core icon missing")
	}
	defer func() {
		if recover() == nil {
			t.Error("conflicting icon markup did not panic")
		}
	}()
	registerIcons(map[string]template.HTML{name: lucide(`<path d="M12 5v14"/>`)})
}

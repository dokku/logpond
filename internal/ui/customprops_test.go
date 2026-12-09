package ui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestMissingCustomProps(t *testing.T) {
	t.Parallel()
	got := missingCustomProps([]string{
		":root{--accent:#ec6350}",
		".a{color:var(--accent);margin:var(--size-9);border:var(--maybe, 1px)}",
		`<div style="--local: 1px; width: var(--local)">`,
		`el.style.setProperty("--js", "1px"); x = "var(--js)";`,
	})
	if strings.Join(got, ",") != "--size-9" {
		t.Errorf("missing = %v, want only --size-9", got)
	}
}

func TestStaticHandler_UndefinedTokenFailsStartup(t *testing.T) {
	t.Parallel()
	f := fstest.MapFS{
		"css/00-base.css": {Data: []byte(":root{--size-px-1:4px}.a{padding:var(--size-px-1);margin:var(--size-99)}\n")},
		"js/00-a.js":      {Data: []byte("a();\n")},
	}
	if _, err := newStaticHandler(f, nil, nil); err == nil || !strings.Contains(err.Error(), "--size-99") {
		t.Errorf("err = %v, want one naming --size-99", err)
	}
	templates := fstest.MapFS{"page.html": {Data: []byte(`<p style="gap: var(--tpl-gap)">`)}}
	f["css/00-base.css"] = &fstest.MapFile{Data: []byte(":root{--size-px-1:4px}.a{padding:var(--size-px-1)}\n")}
	if _, err := newStaticHandler(f, templates, nil); err == nil || !strings.Contains(err.Error(), "--tpl-gap") {
		t.Errorf("err = %v, want one naming --tpl-gap", err)
	}
}

// The Plex Mono files are vendored, so they get the year-long max-age and
// a font content type.
func TestStaticHandler_ServesVendoredFonts(t *testing.T) {
	t.Parallel()
	f := fstest.MapFS{
		"css/00-base.css": {Data: []byte(".a{color:red}\n")},
		"js/00-a.js":      {Data: []byte("a();\n")},
		"vendor/ibm-plex-mono-latin-400-normal.woff2": {Data: []byte("wOF2")},
		"vendor/ibm-plex-mono-OFL.txt":                {Data: []byte("SIL OPEN FONT LICENSE")},
	}
	h, err := newStaticHandler(f, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for p, ct := range map[string]string{
		"vendor/ibm-plex-mono-latin-400-normal.woff2": "font/woff2",
		"vendor/ibm-plex-mono-OFL.txt":                "text/plain; charset=utf-8",
	} {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/"+p, nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: status %d", p, rr.Code)
		}
		if got := rr.Header().Get("Content-Type"); got != ct {
			t.Errorf("%s: content-type %q, want %q", p, got, ct)
		}
		if cc := rr.Header().Get("Cache-Control"); cc != "public, max-age=31536000, immutable" {
			t.Errorf("%s: Cache-Control %q", p, cc)
		}
	}
}

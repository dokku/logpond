package ui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

// A cut-down Open Props with the shapes the real file has: a token
// block, a token that refers to others, a dark-mode override, an
// @supports block, keyframes, a data URL with semicolons and quotes, and
// a dark-mode keyframes variant.
const fakeOpenProps = `:where(html){--size-1:.25rem;--size-2:.5rem;--gray-1:#f1f3f5;--shadow-color:220 3% 15%;--shadow-strength:1%;` +
	`--shadow-2:0 3px 5px -2px hsl(var(--shadow-color)/calc(var(--shadow-strength) + 3%));` +
	`--noise-1:url("data:image/svg+xml;charset=utf-8,%3Csvg viewBox='0 0 200 200'%3E;%3C/svg%3E");` +
	`--animation-spin:spin 2s linear infinite;--gradient-space: }` +
	`@media (prefers-color-scheme:dark){:where(html){--shadow-color:220 40% 2%;--shadow-strength:25%}}` +
	`@supports (background:linear-gradient(to right in oklab,#000,#fff)){:where(html){--gradient-space:in oklab}}` +
	`@keyframes spin{to{transform:rotate(1turn)}}@keyframes ping{90%,to{opacity:0}}` +
	`@media (prefers-color-scheme:dark){@keyframes ping{to{opacity:.5}}}`

func TestTrimOpenProps_KeepsUsedTokensAndDependencies(t *testing.T) {
	t.Parallel()
	got, err := trimOpenProps([]byte(fakeOpenProps), []string{
		".a{padding:var(--size-1);box-shadow:var(--shadow-2)}",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `:where(html){--size-1:.25rem;--shadow-color:220 3% 15%;--shadow-strength:1%;` +
		`--shadow-2:0 3px 5px -2px hsl(var(--shadow-color)/calc(var(--shadow-strength) + 3%))}` +
		`@media (prefers-color-scheme:dark){:where(html){--shadow-color:220 40% 2%;--shadow-strength:25%}}`
	if string(got) != want {
		t.Errorf("trimmed =\n%s\nwant\n%s", got, want)
	}
}

func TestTrimOpenProps_KeepsTokensNamedOutsideVar(t *testing.T) {
	t.Parallel()
	// A template sets a token in a style attribute, JS names one in a
	// string, and an animation token pulls in its keyframes.
	got, err := trimOpenProps([]byte(fakeOpenProps), []string{
		`<div style="gap: var(--size-2)">`,
		`el.style.setProperty("--x", "var(--gray-1)");`,
		`.spinner{animation:var(--animation-spin)}`,
		`.bg{background:var(--noise-1)}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"--size-2:", "--gray-1:", "--animation-spin:", "@keyframes spin{", `--noise-1:url("data:image/svg+xml;charset=utf-8,%3Csvg viewBox='0 0 200 200'%3E;%3C/svg%3E")`} {
		if !strings.Contains(string(got), want) {
			t.Errorf("trimmed output is missing %q:\n%s", want, got)
		}
	}
	for _, unwanted := range []string{"--size-1:", "ping", "--gradient-space", "@supports"} {
		if strings.Contains(string(got), unwanted) {
			t.Errorf("trimmed output keeps unused %q:\n%s", unwanted, got)
		}
	}
}

func TestTrimOpenProps_FailsOnUndefinedToken(t *testing.T) {
	t.Parallel()
	_, err := trimOpenProps([]byte(fakeOpenProps), []string{
		":root{--accent:var(--size-1)}",
		".a{color:var(--accent);margin:var(--size-9);border:var(--maybe, 1px)}",
		`<div style="--local: 1px; width: var(--local)">`,
	})
	if err == nil {
		t.Fatal("want an error for --size-9")
	}
	if !strings.Contains(err.Error(), "--size-9") {
		t.Errorf("error %q does not name --size-9", err)
	}
	for _, ok := range []string{"--accent", "--maybe", "--local"} {
		if strings.Contains(err.Error(), ok) {
			t.Errorf("error %q names %s, which is defined or has a fallback", err, ok)
		}
	}
}

func TestStaticHandler_ServesTrimmedOpenProps(t *testing.T) {
	t.Parallel()
	f := fstest.MapFS{
		"css/00-base.css":           {Data: []byte(".a{padding:var(--size-1)}\n")},
		"js/00-a.js":                {Data: []byte("a();\n")},
		"vendor/open-props.min.css": {Data: []byte(fakeOpenProps)},
		"vendor/htmx.min.js":        {Data: []byte("htmx")},
	}
	templates := fstest.MapFS{
		"page.html": {Data: []byte(`<p style="gap: var(--gray-1)">`)},
	}
	h, err := newStaticHandler(f, templates, nil)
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
	rr := get(openPropsPath, "")
	if got, want := rr.Body.String(), ":where(html){--size-1:.25rem;--gray-1:#f1f3f5}"; got != want {
		t.Errorf("open props = %q, want %q", got, want)
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "public, max-age=300" {
		t.Errorf("trimmed open props Cache-Control %q, want the short first-party max-age", cc)
	}
	if ct := rr.Header().Get("Content-Type"); ct != "text/css; charset=utf-8" {
		t.Errorf("open props content-type %q", ct)
	}
	etag := rr.Header().Get("ETag")
	if etag != etagFor(rr.Body.Bytes()) {
		t.Errorf("open props etag %q does not match the trimmed content", etag)
	}
	if rr := get(openPropsPath, etag); rr.Code != http.StatusNotModified {
		t.Errorf("conditional open props request: status %d, want 304", rr.Code)
	}
	if cc := get("vendor/htmx.min.js", "").Header().Get("Cache-Control"); cc != "public, max-age=31536000, immutable" {
		t.Errorf("vendor Cache-Control %q", cc)
	}
}

func TestStaticHandler_UndefinedTokenFailsStartup(t *testing.T) {
	t.Parallel()
	f := fstest.MapFS{
		"css/00-base.css":           {Data: []byte(".a{padding:var(--size-99)}\n")},
		"js/00-a.js":                {Data: []byte("a();\n")},
		"vendor/open-props.min.css": {Data: []byte(fakeOpenProps)},
	}
	if _, err := newStaticHandler(f, nil, nil); err == nil || !strings.Contains(err.Error(), "--size-99") {
		t.Errorf("err = %v, want one naming --size-99", err)
	}
}

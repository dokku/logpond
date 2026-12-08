//go:build spike76

package ui

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

// Spike #76: what each option to shrink the client payload would save.
// Not part of the normal test run (build tag spike76). Reproduce with:
//
//	bash scripts/vendor.sh
//	bash internal/ui/testdata/spike76/fetch.sh
//	go test -tags spike76 -run TestPayloadSpike -v ./internal/ui
//
// Sizes are gzipped at the default level, the way TestStaticPayload_
// UnderBudget measures them, and at the best level for comparison. Set
// SPIKE76_OUT to a directory to also write each scenario's assets there
// (for measuring brotli with testdata/spike76/brotli.sh).

const spikeDir = "testdata/spike76"

type spikeAsset struct {
	name string
	body []byte
}

func gzipAt(t *testing.T, data []byte, level int) int {
	t.Helper()
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Len()
}

func readSpike(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Skipf("%s missing (run testdata/spike76/fetch.sh): %v", p, err)
	}
	return b
}

// spikeBundle concatenates and minifies the named first-party sources,
// each a path relative to internal/ui, the way buildBundle and
// minifyBundle do for the real bundles.
func spikeBundle(t *testing.T, ext string, files ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	for _, f := range files {
		data := readSpike(t, f)
		buf.Write(data)
		if len(data) > 0 && data[len(data)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	out, err := minifyBundle(assetBundle{Path: "spike" + ext, Ext: ext}, buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// minJS minifies one JS file with the server's minifier.
func minJS(t *testing.T, p string) []byte {
	return spikeBundle(t, ".js", p)
}

func globSources(t *testing.T, dir, ext string, keep func(string) bool) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ext) && keep(e.Name()) {
			out = append(out, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(out)
	return out
}

func TestPayloadSpike(t *testing.T) {
	if _, err := os.Stat("static/vendor/alpine.min.js"); err != nil {
		t.Skip("run scripts/vendor.sh first")
	}
	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	served := func(p string) []byte {
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/static/"+p, nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("/static/%s: status %d", p, rr.Code)
		}
		return rr.Body.Bytes()
	}

	openProps := spikeAsset{"open-props", served("vendor/open-props.min.css")}
	appCSS := spikeAsset{"app.css", served("css/app.css")}
	htmx := spikeAsset{"htmx", served("vendor/htmx.min.js")}
	htmxWS := spikeAsset{"htmx-ws", served("vendor/htmx-ws.js")}
	appJS := spikeAsset{"app.js", served("js/app.js")}
	alpine := spikeAsset{"alpine", served("vendor/alpine.min.js")}

	dl := filepath.Join(spikeDir, "dl")
	miniAlpine := spikeAsset{"mini-alpine", minJS(t, filepath.Join(spikeDir, "mini-alpine.js"))}
	petiteVue := spikeAsset{"petite-vue", readSpike(t, filepath.Join(dl, "petite-vue.iife.js"))}
	htmx4 := spikeAsset{"htmx4", readSpike(t, filepath.Join(dl, "htmx4.min.js"))}
	htmx4WS := spikeAsset{"htmx4-ws", readSpike(t, filepath.Join(dl, "htmx4-ws.min.js"))}

	// The custom htmx build is minified by the server's minifier, which
	// does not shorten as much as upstream's; compare it against the full
	// source minified the same way and apply the difference.
	htmxFullMin := minJS(t, filepath.Join(dl, "htmx2.js"))
	htmxCustomMin := minJS(t, filepath.Join(dl, "htmx-custom.js"))
	htmxCut := gzipAt(t, htmxFullMin, gzip.DefaultCompression) - gzipAt(t, htmxCustomMin, gzip.DefaultCompression)

	// First-party bundles split by page and by feature.
	isCore := func(n string) bool { return n < "1" } // 00-09
	coreJS := func(skip ...string) []string {
		return globSources(t, "static/js", ".js", func(n string) bool {
			for _, s := range skip {
				if strings.HasPrefix(n, s) {
					return false
				}
			}
			return isCore(n)
		})
	}
	searchJS := spikeAsset{"app.js (search page)", spikeBundle(t, ".js", append(
		coreJS("04-", "05-"),
		globSources(t, "static/js", ".js", func(n string) bool { return !isCore(n) })...)...)}
	searchLazyJS := spikeAsset{"app.js (core + loader)", spikeBundle(t, ".js", append(coreJS("04-", "05-"), filepath.Join(spikeDir, "07-lazy.js"))...)}
	coreCSS := spikeAsset{"app.css (core)", spikeBundle(t, ".css", globSources(t, "static/css", ".css", isCore)...)}

	// The tail page with its own WebSocket instead of htmx-ws.
	tailNative := globSources(t, "static/js", ".js", func(n string) bool { return n != "04-tail.js" })
	tailNative = append(tailNative, filepath.Join(spikeDir, "04-tail-native-ws.js"))
	sort.Slice(tailNative, func(i, j int) bool { return filepath.Base(tailNative[i]) < filepath.Base(tailNative[j]) })
	appJSNativeWS := spikeAsset{"app.js (native ws)", spikeBundle(t, ".js", tailNative...)}

	sum := func(level int, as ...spikeAsset) int {
		n := 0
		for _, a := range as {
			n += gzipAt(t, a.body, level)
		}
		return n
	}
	baseline := sum(gzip.DefaultCompression, openProps, appCSS, htmx, htmxWS, appJS, alpine)
	outDir := os.Getenv("SPIKE76_OUT")
	report := func(name string, adjust int, as ...spikeAsset) {
		total := sum(gzip.DefaultCompression, as...) - adjust
		best := sum(gzip.BestCompression, as...) - adjust
		var parts []string
		for _, a := range as {
			parts = append(parts, fmt.Sprintf("%s %d", a.name, gzipAt(t, a.body, gzip.DefaultCompression)))
		}
		if adjust != 0 {
			parts = append(parts, fmt.Sprintf("htmx cut -%d", adjust))
		}
		t.Logf("%-46s %6d gz  %6d gz-9  saves %6d  [%s]", name, total, best, baseline-total, strings.Join(parts, ", "))
		if outDir != "" {
			dir := filepath.Join(outDir, regexp.MustCompile(`[^a-z0-9]+`).ReplaceAllString(strings.ToLower(name), "-"))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			for i, a := range as {
				if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d-%s", i, strings.ReplaceAll(a.name, " ", "_"))), a.body, 0o644); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	t.Log("Search page, first load (assets in <head>):")
	report("baseline", 0, openProps, appCSS, htmx, htmxWS, appJS, alpine)
	report("1 htmx-ws only on /tail", 0, openProps, appCSS, htmx, appJS, alpine)
	report("2 per-page app.js (no tail/admin JS)", 0, openProps, appCSS, htmx, htmxWS, searchJS, alpine)
	report("3 lazy features (JS+CSS), 1+2 included", 0, openProps, coreCSS, htmx, searchLazyJS, alpine)
	report("4a Alpine -> hand-written binding layer", 0, openProps, appCSS, htmx, htmxWS, appJS, miniAlpine)
	report("4b Alpine -> petite-vue (library only)", 0, openProps, appCSS, htmx, htmxWS, appJS, petiteVue)
	report("5a htmx 2 custom build", htmxCut, openProps, appCSS, htmx, htmxWS, appJS, alpine)
	report("5b htmx 2 -> htmx 4 (library only)", 0, openProps, appCSS, htmx4, htmxWS, appJS, alpine)
	report("combo 1+2+4a", 0, openProps, appCSS, htmx, searchJS, miniAlpine)
	report("combo 1+2+3+5a", htmxCut, openProps, coreCSS, htmx, searchLazyJS, alpine)
	report("combo 1+2+3+4a", 0, openProps, coreCSS, htmx, searchLazyJS, miniAlpine)
	report("combo 1+2+3+4a+5a", htmxCut, openProps, coreCSS, htmx, searchLazyJS, miniAlpine)

	t.Log("Tail page:")
	report("tail baseline", 0, openProps, appCSS, htmx, htmxWS, appJS, alpine)
	report("6 native WebSocket client, no htmx-ws", 0, openProps, appCSS, htmx, appJSNativeWS, alpine)
	report("tail on htmx 4 + hx-ws", 0, openProps, appCSS, htmx4, htmx4WS, appJS, alpine)

	t.Log("Lazy feature files, each loaded on its own (JS + CSS):")
	lazyTotal := 0
	for _, js := range globSources(t, "static/js", ".js", func(n string) bool { return !isCore(n) }) {
		base := strings.TrimSuffix(filepath.Base(js), ".js")
		n := gzipAt(t, spikeBundle(t, ".js", js), gzip.DefaultCompression)
		c := 0
		if _, err := os.Stat(filepath.Join("static/css", base+".css")); err == nil {
			c = gzipAt(t, spikeBundle(t, ".css", filepath.Join("static/css", base+".css")), gzip.DefaultCompression)
		}
		lazyTotal += n + c
		t.Logf("  %-24s js %5d  css %5d", base, n, c)
	}
	t.Logf("  %-24s %5d", "all lazy files", lazyTotal)

	t.Log("Other libraries for reference (gzipped):")
	for _, f := range []string{"preact.mjs", "htm.mjs", "signals-core.min.js"} {
		t.Logf("  %-24s %5d", f, gzipAt(t, readSpike(t, filepath.Join(dl, f)), gzip.DefaultCompression))
	}
	t.Logf("  %-24s %5d (server minifier: full %d, custom %d)", "htmx custom cut", htmxCut,
		gzipAt(t, htmxFullMin, gzip.DefaultCompression), gzipAt(t, htmxCustomMin, gzip.DefaultCompression))
}

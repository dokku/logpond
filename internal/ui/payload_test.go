package ui

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

// payloadBudget is the most the /static/ assets one page loads may
// weigh, gzipped, in bytes. PRD §3.1 asks for about 60KB in total. It
// sits about 4KB above the measured total (50,797 bytes when it was set),
// room for the remaining Phase 17 features, so a change that adds more
// weight has to raise it on purpose (see docs/internals/ui-layout.md).
const payloadBudget = 54 * 1024

// staticRefPattern finds the /static/ assets the head template loads.
var staticRefPattern = regexp.MustCompile(`(?:href|src)="/static/([^"]+)"`)

// TestStaticPayload_UnderBudget serves every asset the head template
// links, the way a browser loads a page, gzips each body at the default
// level (the level most proxies use) and fails when the sum is over
// payloadBudget.
//
// The vendored files are gitignored and fetched by scripts/vendor.sh, so
// a fresh checkout has none. Without them the total would be meaningless,
// so the test skips; with CI set it fails instead, so CI, which runs
// vendor.sh before go test, always enforces the budget.
func TestStaticPayload_UnderBudget(t *testing.T) {
	head, err := os.ReadFile("templates/layout.html")
	if err != nil {
		t.Fatal(err)
	}
	refs := staticRefPattern.FindAllStringSubmatch(string(head), -1)
	if len(refs) == 0 {
		t.Fatal("no /static/ assets found in templates/layout.html")
	}
	for _, m := range refs {
		if _, err := os.Stat("static/" + m[1]); err != nil && strings.HasPrefix(m[1], "vendor/") {
			if os.Getenv("CI") != "" {
				t.Fatalf("vendored asset %s is missing; run scripts/vendor.sh before go test", m[1])
			}
			t.Skipf("vendored asset %s is missing; run scripts/vendor.sh to check the payload budget", m[1])
		}
	}

	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)

	total := 0
	for _, m := range refs {
		rr := httptest.NewRecorder()
		r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/static/"+m[1], nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("/static/%s: status %d", m[1], rr.Code)
		}
		n := gzippedSize(t, rr.Body.Bytes())
		total += n
		t.Logf("%-24s %7d bytes, %6d gzipped", m[1], rr.Body.Len(), n)
	}
	t.Logf("%-24s %22d gzipped (budget %d)", "total", total, payloadBudget)
	if total > payloadBudget {
		t.Errorf("gzipped /static/ payload is %d bytes, over the %d byte budget", total, payloadBudget)
	}
}

func gzippedSize(t *testing.T, data []byte) int {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Len()
}

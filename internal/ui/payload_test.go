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
// weigh, gzipped, in bytes. It is the 60KB PRD §3.1 asks for in total,
// raised from 54 KiB when the #38 filter-tree editor brought the total to
// 57,862 bytes, and from 60 KiB when #80's alerts, stacked on #79's facet
// sets, brought it to 63,484 bytes, and from 63 KiB when #115's Tide
// restyle brought it to 65,380 bytes (app.css grew by 1,969 bytes and the
// 436-byte trimmed Open Props went away), and from 64 KiB when #124's
// Admin tabs brought it to 65,611 bytes, and from 65 KiB when #157's
// sign-in, Users and Audit log tabs and Alerts page, stacked on #154's
// promoted fields, brought it to 69,938 bytes, and from 69 KiB when #156's
// rehydrate dialog brought it to 71,638 bytes, and from 71 KiB when #142's
// size tags, loading skeleton and "Show all" clamp brought it to 73,109
// bytes, and from 72 KiB when #321's free-text editor and search-term
// reader brought it to 74,367 bytes. That raise went to 76 KiB, by the
// user's choice, to leave room for the next few UI changes rather than
// raising it on each one. A change that adds more weight still has to
// raise it on purpose (see docs/internals/ui-layout.md).
// The IBM Plex Mono files are not counted: the head template does not
// link them, and the browser fetches a weight only when a page uses it.
const payloadBudget = 76 * 1024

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

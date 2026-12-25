package api

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/alerts"
	"github.com/dokku/logpond/internal/limits"
)

// metricNameRE matches a Logpond metric name in prose, PromQL or a
// table cell.
var metricNameRE = regexp.MustCompile(`logpond_[a-z0-9_]*[a-z0-9]`)

// metricSuffixRE tells metric names apart from the logpond_* event
// attributes (logpond_late, logpond_timestamp_fallback, ...) that the
// other docs also mention.
var metricSuffixRE = regexp.MustCompile(`_(total|seconds|bytes|ratio)(_bucket|_sum|_count)?$`)

// exposedLogpondMetrics scrapes /metrics on a server with every metric
// registered and every labeled series created, and returns the
// logpond_* metric family names it lists with their types.
func exposedLogpondMetrics(t *testing.T) map[string]string {
	t.Helper()
	srv, _ := newTestServer(t, 1<<20)
	m := srv.metrics
	alerts.New(alerts.Options{Registerer: m.Registry})
	// Vectors without a series are left out of the exposition; create
	// one for each vector that does not create its own.
	m.IngestEventsTotal.WithLabelValues("default")
	m.IngestWholeLineEventsTotal.WithLabelValues("default")
	m.IngestSkippedLinesTotal.WithLabelValues("default", "parse_error")
	m.IngestTimestampOutOfRangeTotal.WithLabelValues("default")
	m.IngestAuthFailuresTotal.WithLabelValues("default")
	m.AuthFailuresTotal.WithLabelValues("password")
	m.AuditEventsTotal.WithLabelValues("success")
	m.ArchiveScriptInvocationsTotal.WithLabelValues("archive", "0")
	m.ArchiveScriptDuration.WithLabelValues("archive")
	m.Segments.WithLabelValues("sealed")
	m.DiskBytes.WithLabelValues("sealed")
	m.Facets.WithLabelValues("builtin", "")
	// #144: free disk, delayed seals and refusals.
	m.DiskFreeBytes.WithLabelValues("data")
	m.DiskTotalBytes.WithLabelValues("data")
	m.DiskWatermarkBytes.WithLabelValues("seal")
	m.SegmentSealsDelayed.WithLabelValues("disk")
	m.IngestRefusedTotal.WithLabelValues("disk_full")
	// #173: sealed reads.
	m.SealedReadSkippedTotal.WithLabelValues("too_large")
	m.SealedReadOutOfMemoryTotal.WithLabelValues("true")
	m.FacetUnavailableTotal.WithLabelValues("out_of_memory")
	// #192: the limits and the host, set at startup.
	m.SetLimits(limits.Derive(limits.Load{EventSize: 1024, Rate: 1000}, limits.Overrides{}, limits.GoMem{}, limits.Host{MemoryBytes: 2 << 30, CPUs: 1}, limits.PRD86))

	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status: %d", rr.Code)
	}
	families := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(rr.Body.String()))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) == 4 && fields[0] == "#" && fields[1] == "TYPE" && strings.HasPrefix(fields[2], "logpond_") {
			families[fields[2]] = fields[3]
		}
	}
	if len(families) == 0 {
		t.Fatalf("no logpond_* metrics on /metrics:\n%s", rr.Body)
	}
	return families
}

// familyFor maps a name from the docs to the exposed family it names,
// accepting a histogram's _bucket, _sum and _count series.
func familyFor(name string, families map[string]string) (string, bool) {
	if _, ok := families[name]; ok {
		return name, true
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		base, found := strings.CutSuffix(name, suffix)
		if found && families[base] == "histogram" {
			return base, true
		}
	}
	return "", false
}

func readDoc(t *testing.T, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("reading %s: %v", rel, err)
	}
	return string(b)
}

// TestMetricsDoc_MatchesExposedMetrics keeps docs/metrics-and-health.md
// and /metrics in step: every metric the page names is exposed, and
// every exposed logpond_* metric is on the page.
func TestMetricsDoc_MatchesExposedMetrics(t *testing.T) {
	families := exposedLogpondMetrics(t)
	documented := map[string]bool{}
	for _, name := range metricNameRE.FindAllString(readDoc(t, "docs/metrics-and-health.md"), -1) {
		family, ok := familyFor(name, families)
		if !ok {
			t.Errorf("docs/metrics-and-health.md names %s, which /metrics does not expose", name)
			continue
		}
		documented[family] = true
	}
	var missing []string
	for name := range families {
		if !documented[name] {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	for _, name := range missing {
		t.Errorf("/metrics exposes %s, which docs/metrics-and-health.md does not document", name)
	}
}

// TestOtherDocs_NameOnlyExposedMetrics checks the metric names that the
// other user docs and the PRD mention against /metrics.
func TestOtherDocs_NameOnlyExposedMetrics(t *testing.T) {
	families := exposedLogpondMetrics(t)
	root := filepath.Join("..", "..")
	docs, err := filepath.Glob(filepath.Join(root, "docs", "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	rels := []string{"docs/internals/PRD.md"}
	for _, d := range docs {
		rel, err := filepath.Rel(root, d)
		if err != nil {
			t.Fatal(err)
		}
		rel = filepath.ToSlash(rel)
		if rel == "docs/metrics-and-health.md" {
			// Covered both ways by TestMetricsDoc_MatchesExposedMetrics.
			continue
		}
		rels = append(rels, rel)
	}
	for _, rel := range rels {
		for _, name := range metricNameRE.FindAllString(readDoc(t, rel), -1) {
			if !metricSuffixRE.MatchString(name) {
				continue
			}
			if _, ok := familyFor(name, families); !ok {
				t.Errorf("%s names %s, which /metrics does not expose", rel, name)
			}
		}
	}
}

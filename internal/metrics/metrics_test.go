package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rr := httptest.NewRecorder()
	promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	return rr.Body.String()
}

func TestSegmentSealDuration_ExposedBeforeFirstSeal(t *testing.T) {
	body := scrape(t, New(Options{}))
	for _, want := range []string{
		"# TYPE logpond_segment_seal_duration_seconds histogram",
		`logpond_segment_seal_duration_seconds_count{result="ok"} 0`,
		`logpond_segment_seal_duration_seconds_count{result="error"} 0`,
		`logpond_segment_seal_duration_seconds_bucket{result="ok",le="0.1"} 0`,
		`logpond_segment_seal_duration_seconds_bucket{result="ok",le="60"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
}

func TestSealObserver_RecordsByResult(t *testing.T) {
	m := New(Options{})
	obs := SealObserver{M: m}
	obs.ObserveSeal(true, 16*time.Second)
	obs.ObserveSeal(true, 2*time.Second)
	obs.ObserveSeal(false, 500*time.Millisecond)

	body := scrape(t, m)
	for _, want := range []string{
		`logpond_segment_seal_duration_seconds_count{result="ok"} 2`,
		`logpond_segment_seal_duration_seconds_sum{result="ok"} 18`,
		`logpond_segment_seal_duration_seconds_bucket{result="ok",le="15"} 1`,
		`logpond_segment_seal_duration_seconds_bucket{result="ok",le="20"} 2`,
		`logpond_segment_seal_duration_seconds_count{result="error"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q\n%s", want, body)
		}
	}

	// A nil Metrics is a no-op rather than a panic.
	SealObserver{}.ObserveSeal(true, time.Second)
}

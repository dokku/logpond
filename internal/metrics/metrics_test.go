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

func TestFlushAndIngestDurations_ExposedBeforeFirstObservation(t *testing.T) {
	body := scrape(t, New(Options{}))
	for _, want := range []string{
		`logpond_segment_flush_duration_seconds_count{result="ok"} 0`,
		`logpond_segment_flush_duration_seconds_count{result="error"} 0`,
		`logpond_ingest_request_duration_seconds_count{code="202"} 0`,
		"logpond_ingest_events_dropped_total 0",
		"# TYPE logpond_memory_inuse_bytes gauge",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
	if strings.Contains(body, "logpond_memory_inuse_bytes 0\n") {
		t.Errorf("logpond_memory_inuse_bytes reads 0")
	}
}

func TestFlushObserver_RecordsByResult(t *testing.T) {
	m := New(Options{})
	obs := FlushObserver{M: m}
	obs.ObserveFlush(true, 20*time.Millisecond)
	obs.ObserveFlush(false, 3*time.Millisecond)
	m.ObserveIngestRequest(429, 2*time.Millisecond)

	body := scrape(t, m)
	for _, want := range []string{
		`logpond_segment_flush_duration_seconds_bucket{result="ok",le="0.025"} 1`,
		`logpond_segment_flush_duration_seconds_count{result="error"} 1`,
		`logpond_ingest_request_duration_seconds_count{code="429"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q\n%s", want, body)
		}
	}

	// Nil receivers are no-ops rather than panics.
	FlushObserver{}.ObserveFlush(true, time.Second)
	var nilMetrics *Metrics
	nilMetrics.ObserveIngestRequest(202, time.Second)
}

// #228: the ingest histogram resolves latencies next to the 50ms budget.
func TestIngestRequestDuration_BucketsAroundTheBudget(t *testing.T) {
	m := New(Options{})
	m.ObserveIngestRequest(202, 40*time.Millisecond)
	m.ObserveIngestRequest(202, 60*time.Millisecond)
	body := scrape(t, m)
	for _, want := range []string{
		`logpond_ingest_request_duration_seconds_bucket{code="202",le="0.025"} 0`,
		`logpond_ingest_request_duration_seconds_bucket{code="202",le="0.0375"} 0`,
		`logpond_ingest_request_duration_seconds_bucket{code="202",le="0.05"} 1`,
		`logpond_ingest_request_duration_seconds_bucket{code="202",le="0.075"} 2`,
		`logpond_ingest_request_duration_seconds_bucket{code="202",le="0.1"} 2`,
		`logpond_ingest_request_duration_seconds_bucket{code="202",le="0.15"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
}

package metrics

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// sealMetrics are the seal backlog and the seal copy's threads (#141).
// The backlog gauges are read at scrape time from the segment manager,
// which is built after the registry, so the reader is set later with
// SetSealBacklog; until then they read 0. The other segment gauges are
// pushed (ObserveRemovalsPending); these are pulled because the backlog
// changes with the clock, not only on events.
type sealMetrics struct {
	SealsPending      prometheus.GaugeFunc
	SealLag           prometheus.GaugeFunc
	SealThreads       prometheus.Gauge
	SealCopyFallbacks prometheus.Counter
	sealBacklog       atomic.Pointer[func() (int, time.Duration)]
}

func newSealMetrics(reg *prometheus.Registry) *sealMetrics {
	s := &sealMetrics{}
	read := func() (int, time.Duration) {
		if f := s.sealBacklog.Load(); f != nil {
			return (*f)()
		}
		return 0, 0
	}
	s.SealsPending = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "logpond_segment_seals_pending",
		Help: "Closed windows not yet sealed: open past the seal grace, sealing, waiting on a failed reopen or an unconfirmed catalog write, or with a queued late seal. 1 while a seal runs; 2 or more is falling behind.",
	}, func() float64 { n, _ := read(); return float64(n) })
	s.SealLag = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "logpond_segment_seal_lag_seconds",
		Help: "How long the oldest unsealed closed window has waited: since its end plus the seal grace, or since a late seal was queued (seconds). 0 when none.",
	}, func() float64 { _, d := read(); return d.Seconds() })
	s.SealThreads = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "logpond_segment_seal_threads",
		Help: "Threads the last seal's final copy finished on; 0 before the first seal.",
	})
	s.SealCopyFallbacks = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "logpond_segment_seal_copy_fallbacks_total",
		Help: "Seals whose final copy ran out of memory on several threads and was copied again on one.",
	})
	reg.MustRegister(s.SealsPending, s.SealLag, s.SealThreads, s.SealCopyFallbacks)
	return s
}

// SetSealBacklog sets what the seal backlog gauges read.
func (s *sealMetrics) SetSealBacklog(f func() (int, time.Duration)) {
	s.sealBacklog.Store(&f)
}

// ObserveSealCopy records the threads a seal's final copy finished on
// and whether it fell back to one (segments.SealCopyObserver).
func (s *sealMetrics) ObserveSealCopy(threads int, fallback bool) {
	s.SealThreads.Set(float64(threads))
	if fallback {
		s.SealCopyFallbacks.Inc()
	}
}

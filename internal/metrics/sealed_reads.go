package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// sealedReadMetrics are the sealed-read pool's metrics (#173).
type sealedReadMetrics struct {
	SealedReadWaitsTotal       prometheus.Counter
	SealedReadWaitSeconds      prometheus.Histogram
	SealedReadGrantedBytes     prometheus.Gauge
	SealedReadSkippedTotal     *prometheus.CounterVec
	SealedReadOutOfMemoryTotal *prometheus.CounterVec
	FacetUnavailableTotal      *prometheus.CounterVec
	FacetApproximateTotal      prometheus.Counter
}

func newSealedReadMetrics(reg *prometheus.Registry) sealedReadMetrics {
	s := sealedReadMetrics{
		SealedReadWaitsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "logpond_sealed_read_waits_total",
			Help: "Sealed-segment read statements that waited for memory from memory_limits.sealed_reads.",
		}),
		SealedReadWaitSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "logpond_sealed_read_wait_seconds",
			Help:    "How long sealed-segment read statements that waited for memory waited.",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}),
		SealedReadGrantedBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_sealed_read_granted_bytes",
			Help: "Bytes of memory_limits.sealed_reads granted to running statements now.",
		}),
		SealedReadSkippedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_sealed_read_skipped_total",
			Help: "Sealed segments skipped by a read, by reason (too_large: reading it needs more than memory_limits.sealed_reads).",
		}, []string{"reason"}),
		SealedReadOutOfMemoryTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_sealed_read_out_of_memory_total",
			Help: "Sealed-segment read statements that ran out of memory within their grant; retried is true when the statement was run again on one thread.",
		}, []string{"retried"}),
		FacetUnavailableTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_facet_unavailable_total",
			Help: "Facets a search could not compute, by reason (out_of_memory, not_supported, invalid_field).",
		}, []string{"reason"}),
		FacetApproximateTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "logpond_facet_approximate_total",
			Help: "Facets computed from each segment's top values because they have too many distinct values to count exactly.",
		}),
	}
	reg.MustRegister(s.SealedReadWaitsTotal, s.SealedReadWaitSeconds, s.SealedReadGrantedBytes,
		s.SealedReadSkippedTotal, s.SealedReadOutOfMemoryTotal, s.FacetUnavailableTotal, s.FacetApproximateTotal)
	return s
}

// SealedReadObserver is the metrics-side glue for the query executor's
// SealedReadObserver interface (#173).
type SealedReadObserver struct {
	M *Metrics
}

// SealedReadWaited counts a statement that waited for a grant.
func (o SealedReadObserver) SealedReadWaited() {
	if o.M != nil {
		o.M.SealedReadWaitsTotal.Inc()
	}
}

// SealedReadWait records how long a statement waited.
func (o SealedReadObserver) SealedReadWait(d time.Duration) {
	if o.M != nil {
		o.M.SealedReadWaitSeconds.Observe(d.Seconds())
	}
}

// SealedReadGranted sets the bytes granted now.
func (o SealedReadObserver) SealedReadGranted(bytes int64) {
	if o.M != nil {
		o.M.SealedReadGrantedBytes.Set(float64(bytes))
	}
}

// SealedReadSkipped counts a segment skipped for reason.
func (o SealedReadObserver) SealedReadSkipped(reason string) {
	if o.M != nil {
		o.M.SealedReadSkippedTotal.WithLabelValues(reason).Inc()
	}
}

// SealedReadOutOfMemory counts a statement that ran out of memory.
func (o SealedReadObserver) SealedReadOutOfMemory(retried bool) {
	if o.M != nil {
		o.M.SealedReadOutOfMemoryTotal.WithLabelValues(strconv.FormatBool(retried)).Inc()
	}
}

// FacetUnavailable counts a facet that could not be computed.
func (o SealedReadObserver) FacetUnavailable(reason string) {
	if o.M != nil {
		o.M.FacetUnavailableTotal.WithLabelValues(reason).Inc()
	}
}

// FacetApproximate counts a facet computed by the approximate form.
func (o SealedReadObserver) FacetApproximate() {
	if o.M != nil {
		o.M.FacetApproximateTotal.Inc()
	}
}

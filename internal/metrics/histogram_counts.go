package metrics

import "github.com/prometheus/client_golang/prometheus"

// histogramCountsMetrics count how histograms read sealed segments
// (#130).
type histogramCountsMetrics struct {
	HistogramSegmentsTotal *prometheus.CounterVec
}

func newHistogramCountsMetrics(reg *prometheus.Registry) histogramCountsMetrics {
	h := histogramCountsMetrics{
		HistogramSegmentsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_histogram_segments_total",
			Help: "Sealed segments read by event-count histograms, by path (counts: from stored per-minute counts; filled: counted from the file first, once per request that waited for the count; scanned: read as before stored counts, or from a search's kept matches; edge: a statement for the partial minutes at the range's ends beside stored counts).",
		}, []string{"path"}),
	}
	reg.MustRegister(h.HistogramSegmentsTotal)
	for _, p := range []string{"counts", "filled", "scanned", "edge"} {
		h.HistogramSegmentsTotal.WithLabelValues(p)
	}
	return h
}

// HistogramObserver is the metrics-side glue for the query executor's
// HistogramObserver interface (#130).
type HistogramObserver struct {
	M *Metrics
}

// ObserveHistogramSegment counts one sealed segment's path.
func (o HistogramObserver) ObserveHistogramSegment(path string) {
	if o.M != nil {
		o.M.HistogramSegmentsTotal.WithLabelValues(path).Inc()
	}
}

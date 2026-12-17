package metrics

import "github.com/prometheus/client_golang/prometheus"

// deadLetterMetrics are the metrics of rows a segment refuses (#326):
// the dead-letter folder and the quarantine.
type deadLetterMetrics struct {
	IngestEventsDeadletteredTotal *prometheus.CounterVec
	IngestDeadletterBytes         prometheus.Gauge
	IngestQuarantinedEvents       prometheus.Gauge
}

func newDeadLetterMetrics(reg *prometheus.Registry) deadLetterMetrics {
	d := deadLetterMetrics{
		IngestEventsDeadletteredTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_ingest_events_deadlettered_total",
			Help: "Accepted events the segment refused for good and set aside in the dead-letter folder; those the folder could not take are also in logpond_ingest_events_dropped_total.",
		}, []string{"reason"}),
		IngestDeadletterBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_ingest_deadletter_bytes",
			Help: "Bytes of the dead-letter folder's files on disk.",
		}),
		IngestQuarantinedEvents: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_ingest_quarantined_events",
			Help: "Events the segment refused on their own for a reason not recognised, for lack of memory or with an internal error, waiting in the quarantine to be retried alone.",
		}),
	}
	reg.MustRegister(d.IngestEventsDeadletteredTotal, d.IngestDeadletterBytes, d.IngestQuarantinedEvents)
	// Every reason is exposed at 0 from the start, so a rate or an alert
	// on it works before the first row is refused.
	for _, r := range []string{"conversion", "out_of_range", "invalid_input", "invalid_utf8", "type_mismatch", "constraint", "unknown"} {
		d.IngestEventsDeadletteredTotal.WithLabelValues(r)
	}
	return d
}

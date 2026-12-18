package metrics

import "github.com/prometheus/client_golang/prometheus"

// deadLetterMetrics are the metrics of rows a segment refuses (#326):
// the dead-letter folder and the quarantine.
type deadLetterMetrics struct {
	IngestEventsDeadletteredTotal *prometheus.CounterVec
	// #330: unknown events set aside at once for a repeated message.
	IngestEventsDeadletteredRepeatsTotal prometheus.Counter
	IngestDeadletterBytes                prometheus.Gauge
	IngestQuarantinedEvents              prometheus.Gauge
}

func newDeadLetterMetrics(reg *prometheus.Registry) deadLetterMetrics {
	d := deadLetterMetrics{
		IngestEventsDeadletteredTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_ingest_events_deadlettered_total",
			Help: "Accepted events the segment refused for good and set aside in the dead-letter folder; those the folder could not take are also in logpond_ingest_events_dropped_total.",
		}, []string{"reason"}),
		IngestEventsDeadletteredRepeatsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "logpond_ingest_events_deadlettered_repeats_total",
			Help: "Events set aside as unknown at once because they failed alone with the same error as an event already set aside as unknown in the same segment; also in logpond_ingest_events_deadlettered_total{reason=\"unknown\"}.",
		}),
		IngestDeadletterBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_ingest_deadletter_bytes",
			Help: "Bytes of the dead-letter folder's files on disk.",
		}),
		IngestQuarantinedEvents: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_ingest_quarantined_events",
			Help: "Events the segment refused on their own for a reason not recognised, for lack of memory or with an internal error, waiting in the quarantine to be retried alone.",
		}),
	}
	reg.MustRegister(d.IngestEventsDeadletteredTotal, d.IngestEventsDeadletteredRepeatsTotal, d.IngestDeadletterBytes, d.IngestQuarantinedEvents)
	// Every reason is exposed at 0 from the start, so a rate or an alert
	// on it works before the first row is refused.
	for _, r := range []string{"conversion", "out_of_range", "invalid_input", "invalid_utf8", "type_mismatch", "constraint", "unknown"} {
		d.IngestEventsDeadletteredTotal.WithLabelValues(r)
	}
	return d
}

package metrics

import "github.com/prometheus/client_golang/prometheus"

// journalMetrics are the ingest journal's metrics (#166).
type journalMetrics struct {
	IngestJournalReplayedEventsTotal prometheus.Counter
	IngestJournalPendingEvents       prometheus.Gauge
	IngestJournalBytes               prometheus.Gauge
	IngestJournalInDoubtEventsTotal  prometheus.Counter
	IngestJournalDiscardedBytesTotal prometheus.Counter
}

func newJournalMetrics(reg *prometheus.Registry) journalMetrics {
	j := journalMetrics{
		IngestJournalReplayedEventsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "logpond_ingest_journal_replayed_events_total",
			Help: "Accepted events written to the ingest journal at a stop and stored after the restart.",
		}),
		IngestJournalPendingEvents: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_ingest_journal_pending_events",
			Help: "Events in the ingest journal not stored yet.",
		}),
		IngestJournalBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_ingest_journal_bytes",
			Help: "Bytes of the ingest journal's segment files on disk.",
		}),
		IngestJournalInDoubtEventsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "logpond_ingest_journal_in_doubt_events_total",
			Help: "Journalled events replayed again because Logpond was killed during their last store; they may be stored twice.",
		}),
		IngestJournalDiscardedBytesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "logpond_ingest_journal_discarded_bytes_total",
			Help: "Bytes of the ingest journal set aside as damaged at startup.",
		}),
	}
	reg.MustRegister(j.IngestJournalReplayedEventsTotal, j.IngestJournalPendingEvents,
		j.IngestJournalBytes, j.IngestJournalInDoubtEventsTotal, j.IngestJournalDiscardedBytesTotal)
	return j
}

// JournalObserver feeds the ingest journal's metrics; it implements
// ingest.JournalObserver.
type JournalObserver struct {
	M *Metrics
}

func (o JournalObserver) JournalReplayed(n int) {
	if o.M != nil {
		o.M.IngestJournalReplayedEventsTotal.Add(float64(n))
	}
}

func (o JournalObserver) JournalPending(n int64) {
	if o.M != nil {
		o.M.IngestJournalPendingEvents.Set(float64(n))
	}
}

func (o JournalObserver) JournalBytes(n int64) {
	if o.M != nil {
		o.M.IngestJournalBytes.Set(float64(n))
	}
}

func (o JournalObserver) JournalInDoubt(n int) {
	if o.M != nil {
		o.M.IngestJournalInDoubtEventsTotal.Add(float64(n))
	}
}

func (o JournalObserver) JournalDiscarded(bytes int64) {
	if o.M != nil {
		o.M.IngestJournalDiscardedBytesTotal.Add(float64(bytes))
	}
}

// JournalLost counts journalled events given up with an unreadable
// segment as dropped: they were answered 202 and are not stored.
func (o JournalObserver) JournalLost(n int64) {
	if o.M != nil {
		o.M.IngestEventsDroppedTotal.Add(float64(n))
	}
}

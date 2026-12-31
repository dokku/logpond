// Package metrics owns the Prometheus registry and the full set of
// metric handles documented in PRD §13.25. Callers obtain a single
// *Metrics from New, register the additional gauges they back with
// GaugeFunc callbacks, and pass the value around through the rest of
// the wiring.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics groups the named handles together so callers can pass a
// single value around instead of importing prometheus everywhere.
type Metrics struct {
	Registry *prometheus.Registry

	// Counters.
	IngestEventsTotal             *prometheus.CounterVec
	IngestWholeLineEventsTotal    *prometheus.CounterVec
	IngestSkippedLinesTotal       *prometheus.CounterVec
	IngestEventsDroppedTotal      prometheus.Counter
	IngestAuthFailuresTotal       *prometheus.CounterVec
	ArchiveScriptInvocationsTotal *prometheus.CounterVec

	// #324: events whose numeric timestamp could not be stored and took
	// the ingest time instead.
	IngestTimestampOutOfRangeTotal *prometheus.CounterVec

	// #157: sign-in and audit log counters.
	AuthFailuresTotal *prometheus.CounterVec
	AuditEventsTotal  *prometheus.CounterVec
	AuditDroppedTotal prometheus.Counter

	// Gauges.
	RingBufferFillRatio prometheus.GaugeFunc
	IngestInflightBytes prometheus.GaugeFunc
	MemoryInuse         prometheus.GaugeFunc
	Segments            *prometheus.GaugeVec
	DiskBytes           *prometheus.GaugeVec
	Facets              *prometheus.GaugeVec
	LiveTailClients     prometheus.GaugeFunc
	// #192: the derived limits and the host.
	limitMetrics
	// #144: free disk, the level, delayed seals and ingest refusals.
	*diskMetrics
	// #141: the seal backlog and the seal copy's threads.
	*sealMetrics
	*unopenedMetrics
	// #166: the ingest journal.
	journalMetrics
	deadLetterMetrics
	// #173: the sealed-read pool.
	sealedReadMetrics
	// #130: histograms from stored counts.
	histogramCountsMetrics

	// Histograms.
	QueryDuration          prometheus.Histogram
	FacetComputeDuration   prometheus.Histogram
	SearchSuggestDuration  prometheus.Histogram
	QueryCountDuration     prometheus.Histogram
	SearchBarParseDuration prometheus.Histogram
	ArchiveScriptDuration  *prometheus.HistogramVec
	SegmentSealDuration    *prometheus.HistogramVec
	SegmentFlushDuration   *prometheus.HistogramVec
	// Background checkpoints of open segments (#204).
	SegmentCheckpointDuration    *prometheus.HistogramVec
	SegmentCheckpointWaits       prometheus.Counter
	SegmentCheckpointWaitSeconds prometheus.Counter
	SegmentCheckpointOverCap     prometheus.Counter
	SegmentHeldReadWaits         prometheus.Counter
	IngestRequestDuration        *prometheus.HistogramVec
}

// Options configures the metrics registration. The closure fields are
// reasonable nil-safe — a nil callback yields a gauge that reads 0.
type Options struct {
	// FillRatio reports the current ring-buffer fill in [0, 1].
	FillRatio func() float64
	// IngestInflightBytes reports the decoded body bytes reserved by
	// in-flight ingest requests.
	IngestInflightBytes func() float64
	// LiveTailClients reports the number of connected live-tail clients.
	LiveTailClients func() float64
}

// New builds a registry, registers process/go collectors, and creates
// every documented metric handle. The caller wires gauge backers via
// Options closures and updates the gauge-vec metrics directly.
func New(opts Options) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{Registry: reg}
	m.limitMetrics = newLimitMetrics(reg)
	m.diskMetrics = newDiskMetrics(reg)
	m.sealMetrics = newSealMetrics(reg)
	m.unopenedMetrics = newUnopenedMetrics(reg)
	m.journalMetrics = newJournalMetrics(reg)
	m.deadLetterMetrics = newDeadLetterMetrics(reg)
	m.sealedReadMetrics = newSealedReadMetrics(reg)
	m.histogramCountsMetrics = newHistogramCountsMetrics(reg)

	m.IngestEventsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_ingest_events_total",
		Help: "Number of events accepted via POST /ingest/:source.",
	}, []string{"source"})
	reg.MustRegister(m.IngestEventsTotal)

	// Accepted events stored with their whole line beside their message
	// (#143): the message was not a JSON string in the canonical
	// encoding, or there was none.
	m.IngestWholeLineEventsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_ingest_whole_line_events_total",
		Help: "Number of accepted events whose message could not be stored apart from the rest of the line, so the line is stored whole.",
	}, []string{"source"})
	reg.MustRegister(m.IngestWholeLineEventsTotal)

	// Accepted events that were never stored (#165): the flusher retries
	// a failed batch, journals what is left at a stop (#166), and drops
	// only what the journal cannot take.
	m.IngestEventsDroppedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "logpond_ingest_events_dropped_total",
		Help: "Number of accepted events that could not be stored or written to the ingest journal and were dropped, including events the segment refused for good that the dead-letter folder could not take.",
	})
	reg.MustRegister(m.IngestEventsDroppedTotal)

	m.IngestSkippedLinesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_ingest_skipped_lines_total",
		Help: "Number of NDJSON lines skipped during ingest.",
	}, []string{"source", "reason"})
	reg.MustRegister(m.IngestSkippedLinesTotal)

	m.IngestTimestampOutOfRangeTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_ingest_timestamp_out_of_range_total",
		Help: "Events whose numeric timestamp was outside the range a segment stores; they took the ingest time (#324).",
	}, []string{"source"})
	reg.MustRegister(m.IngestTimestampOutOfRangeTotal)

	m.IngestAuthFailuresTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_ingest_auth_failures_total",
		Help: "Number of POST /ingest/:source requests rejected with 401 unauthorized (PRD §7.1.5).",
	}, []string{"source"})
	reg.MustRegister(m.IngestAuthFailuresTotal)

	m.AuthFailuresTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_auth_failures_total",
		Help: "Failed UI and API sign-ins by kind: password, token, proxy, rate_limited (#157).",
	}, []string{"kind"})
	reg.MustRegister(m.AuthFailuresTotal)

	m.AuditEventsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_audit_events_total",
		Help: "Audit log events recorded, by result: success or failure (#157).",
	}, []string{"result"})
	reg.MustRegister(m.AuditEventsTotal)

	m.AuditDroppedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "logpond_audit_dropped_total",
		Help: "Failed-request audit events dropped because the audit queue was full (#157).",
	})
	reg.MustRegister(m.AuditDroppedTotal)

	m.ArchiveScriptInvocationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "logpond_archive_script_invocations_total",
		Help: "Number of script archive-backend invocations by mode and exit code.",
	}, []string{"mode", "exit"})
	reg.MustRegister(m.ArchiveScriptInvocationsTotal)

	fill := opts.FillRatio
	if fill == nil {
		fill = func() float64 { return 0 }
	}
	m.RingBufferFillRatio = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "logpond_ring_buffer_fill_ratio",
		Help: "Estimated bytes held by the ingest ring buffer over memory_limits.ring_buffer (0..1).",
	}, fill)
	reg.MustRegister(m.RingBufferFillRatio)

	inflight := opts.IngestInflightBytes
	if inflight == nil {
		inflight = func() float64 { return 0 }
	}
	m.IngestInflightBytes = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "logpond_ingest_inflight_bytes",
		Help: "Decoded request-body bytes held by in-flight POST /ingest/:source requests, limited by memory_limits.ingest_requests.",
	}, inflight)
	reg.MustRegister(m.IngestInflightBytes)

	m.MemoryInuse = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "logpond_memory_inuse_bytes",
		Help: "Go runtime in-use memory (heap, stacks and runtime structures), the value the memory watchdog compares against GOMEMLIMIT (bytes).",
	}, func() float64 { return float64(GoInuseBytes()) })
	reg.MustRegister(m.MemoryInuse)

	m.Segments = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "logpond_segments",
		Help: "Number of segments by state.",
	}, []string{"state"})
	reg.MustRegister(m.Segments)

	m.DiskBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "logpond_disk_bytes",
		Help: "On-disk bytes consumed by segments by state.",
	}, []string{"state"})
	reg.MustRegister(m.DiskBytes)

	m.Facets = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "logpond_facets",
		Help: "Number of registered facets by kind and source.",
	}, []string{"kind", "source"})
	reg.MustRegister(m.Facets)

	clients := opts.LiveTailClients
	if clients == nil {
		clients = func() float64 { return 0 }
	}
	m.LiveTailClients = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "logpond_live_tail_clients",
		Help: "Number of connected live-tail WebSocket clients.",
	}, clients)
	reg.MustRegister(m.LiveTailClients)

	// Histogram buckets chosen to match the PRD §8.1 targets: cheap
	// operations (parse, suggest, count) cluster sub-100ms; query and
	// facet compute extend out to a few seconds.
	queryBuckets := []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}
	fastBuckets := []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5}
	scriptBuckets := []float64{0.1, 0.5, 1, 5, 10, 30, 60, 300, 600}

	m.QueryDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "logpond_query_duration_seconds",
		Help:    "Duration of /api/query executor calls (seconds).",
		Buckets: queryBuckets,
	})
	reg.MustRegister(m.QueryDuration)

	m.FacetComputeDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "logpond_facet_compute_duration_seconds",
		Help:    "Duration of facet aggregation during query execution (seconds).",
		Buckets: queryBuckets,
	})
	reg.MustRegister(m.FacetComputeDuration)

	m.SearchSuggestDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "logpond_search_suggest_duration_seconds",
		Help:    "Duration of /api/search-suggest handler (seconds).",
		Buckets: fastBuckets,
	})
	reg.MustRegister(m.SearchSuggestDuration)

	m.QueryCountDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "logpond_query_count_duration_seconds",
		Help:    "Duration of /api/query/count handler (seconds).",
		Buckets: fastBuckets,
	})
	reg.MustRegister(m.QueryCountDuration)

	m.SearchBarParseDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "logpond_search_bar_parse_duration_seconds",
		Help:    "Duration of search-bar parser invocations (seconds).",
		Buckets: []float64{0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025},
	})
	reg.MustRegister(m.SearchBarParseDuration)

	m.ArchiveScriptDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "logpond_archive_script_duration_seconds",
		Help:    "Duration of script archive-backend invocations by mode (seconds).",
		Buckets: scriptBuckets,
	}, []string{"mode"})
	reg.MustRegister(m.ArchiveScriptDuration)

	// Seals of a full hour at 1,000 events/s took 12-17s in the #93
	// measurements; the buckets reach past the 30s budget (PRD §8.1).
	m.SegmentSealDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "logpond_segment_seal_duration_seconds",
		Help:    "Duration of sealing an active segment into Parquet by result (seconds).",
		Buckets: []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 45, 60},
	}, []string{"result"})
	reg.MustRegister(m.SegmentSealDuration)
	// Create both series up front so /metrics shows the histogram
	// before the first seal.
	for _, result := range []string{SealResultOK, SealResultError} {
		m.SegmentSealDuration.WithLabelValues(result)
	}

	// A flush moves up to one ring buffer's worth of events into the
	// active segment once a second (PRD §8.3), so it should stay well
	// under a second.
	m.SegmentFlushDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "logpond_segment_flush_duration_seconds",
		Help:    "Duration of flushing an ingest batch into the active segment by result (seconds).",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
	}, []string{"result"})
	reg.MustRegister(m.SegmentFlushDuration)
	for _, result := range []string{FlushResultOK, FlushResultError} {
		m.SegmentFlushDuration.WithLabelValues(result)
	}

	// An open segment's checkpoints run in the background (#204). At 2KB
	// events during a seal they took up to 19s before the change (#213),
	// so the buckets reach a minute.
	m.SegmentCheckpointDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "logpond_segment_checkpoint_duration_seconds",
		Help:    "Duration of background checkpoints of open segments by result (seconds).",
		Buckets: []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 45, 60},
	}, []string{"result"})
	reg.MustRegister(m.SegmentCheckpointDuration)
	for _, result := range []string{CheckpointResultOK, CheckpointResultError} {
		m.SegmentCheckpointDuration.WithLabelValues(result)
	}
	m.SegmentCheckpointWaits = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "logpond_segment_checkpoint_waits_total",
		Help: "Writes that waited for a checkpoint because the file they write to passed the WAL cap.",
	})
	reg.MustRegister(m.SegmentCheckpointWaits)
	m.SegmentCheckpointWaitSeconds = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "logpond_segment_checkpoint_wait_seconds_total",
		Help: "Time writes waited for a checkpoint at the WAL cap (seconds).",
	})
	reg.MustRegister(m.SegmentCheckpointWaitSeconds)
	m.SegmentCheckpointOverCap = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "logpond_segment_checkpoint_over_cap_writes_total",
		Help: "Writes committed to an open segment's file whose WAL was already past the cap.",
	})
	reg.MustRegister(m.SegmentCheckpointOverCap)
	m.SegmentHeldReadWaits = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "logpond_segment_held_read_waits_total",
		Help: "Reopens and closes of an open segment that waited more than 30s for reads still holding its database.",
	})
	reg.MustRegister(m.SegmentHeldReadWaits)

	// The ingest p99 budget is 50ms (PRD §8.1); the buckets resolve
	// around it and reach the slow tail of large gzip bodies. 37.5, 75
	// and 150ms (#228) split the buckets next to the budget, so a p99
	// near it reads to within about 12ms instead of a 25-50ms bucket.
	m.IngestRequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "logpond_ingest_request_duration_seconds",
		Help:    "Duration of POST /ingest/:source requests by HTTP status code (seconds).",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.0375, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2.5},
	}, []string{"code"})
	reg.MustRegister(m.IngestRequestDuration)
	// Create the success series up front so /metrics shows the
	// histogram before the first request.
	m.IngestRequestDuration.WithLabelValues("202")

	return m
}

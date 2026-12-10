package metrics

import (
	"strconv"
	"time"
)

// ScriptInvocationObserver is the metrics-side glue for the archive
// script backend's InvocationObserver interface. Kept here so the
// archive package doesn't import prometheus directly.
type ScriptInvocationObserver struct {
	M *Metrics
}

// ObserveScriptInvocation records a single script invocation in the
// counter (labeled by mode and exit code) and duration histogram.
func (o ScriptInvocationObserver) ObserveScriptInvocation(mode string, exitCode int, duration time.Duration) {
	if o.M == nil {
		return
	}
	o.M.ArchiveScriptInvocationsTotal.WithLabelValues(mode, strconv.Itoa(exitCode)).Inc()
	o.M.ArchiveScriptDuration.WithLabelValues(mode).Observe(duration.Seconds())
}

// Result label values for logpond_segment_seal_duration_seconds.
const (
	SealResultOK    = "ok"
	SealResultError = "error"
)

// SealObserver is the metrics-side glue for the segment manager's
// SealObserver interface.
type SealObserver struct {
	M *Metrics
}

// ObserveSeal records one seal's duration under its result.
func (o SealObserver) ObserveSeal(ok bool, duration time.Duration) {
	if o.M == nil {
		return
	}
	result := SealResultOK
	if !ok {
		result = SealResultError
	}
	o.M.SegmentSealDuration.WithLabelValues(result).Observe(duration.Seconds())
}

// Result label values for logpond_segment_flush_duration_seconds.
const (
	FlushResultOK    = "ok"
	FlushResultError = "error"
)

// FlushObserver records how long each ingest batch takes to flush into
// the active segment.
type FlushObserver struct {
	M *Metrics
}

// ObserveFlush records one flush's duration under its result.
func (o FlushObserver) ObserveFlush(ok bool, duration time.Duration) {
	if o.M == nil {
		return
	}
	result := FlushResultOK
	if !ok {
		result = FlushResultError
	}
	o.M.SegmentFlushDuration.WithLabelValues(result).Observe(duration.Seconds())
}

// Result label values for logpond_segment_checkpoint_duration_seconds.
const (
	CheckpointResultOK    = "ok"
	CheckpointResultError = "error"
)

// CheckpointObserver is the metrics-side glue for the background
// checkpoints of open segments (#204); it implements
// duckdb.CheckpointObserver.
type CheckpointObserver struct {
	M *Metrics
}

// ObserveCheckpoint records one checkpoint's duration under its result.
func (o CheckpointObserver) ObserveCheckpoint(_ string, _ int64, d time.Duration, err error) {
	if o.M == nil {
		return
	}
	result := CheckpointResultOK
	if err != nil {
		result = CheckpointResultError
	}
	o.M.SegmentCheckpointDuration.WithLabelValues(result).Observe(d.Seconds())
}

// ObserveCheckpointWait counts a write that waited at the WAL cap.
func (o CheckpointObserver) ObserveCheckpointWait(d time.Duration) {
	if o.M == nil {
		return
	}
	o.M.SegmentCheckpointWaits.Inc()
	o.M.SegmentCheckpointWaitSeconds.Add(d.Seconds())
}

// ObserveOverCap counts a write past the WAL cap.
func (o CheckpointObserver) ObserveOverCap(string, int64, bool, error) {
	if o.M == nil {
		return
	}
	o.M.SegmentCheckpointOverCap.Inc()
}

// ObserveHeldReads counts a reopen or close that waited past 30s for
// reads holding the old database.
func (o CheckpointObserver) ObserveHeldReads(int, []string, time.Duration) {
	if o.M == nil {
		return
	}
	o.M.SegmentHeldReadWaits.Inc()
}

// ObserveIngestRequest records one POST /ingest/:source request's
// duration under its HTTP status code.
func (m *Metrics) ObserveIngestRequest(code int, duration time.Duration) {
	if m == nil {
		return
	}
	m.IngestRequestDuration.WithLabelValues(strconv.Itoa(code)).Observe(duration.Seconds())
}

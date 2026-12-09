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

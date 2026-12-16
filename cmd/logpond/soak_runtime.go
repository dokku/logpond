//go:build soaksample

package main

import (
	"math"
	"runtime/metrics"
	"time"
)

// soakRuntime reads Go's scheduler and GC metrics for the soak sampler
// (#228, LOGPOND_SOAK_RUNTIME=1): each sample gives the deltas since the
// last one, so a sample shows its own interval.
type soakRuntime struct {
	samples []metrics.Sample
	// prev holds the last sample's values, copied: metrics.Read reuses
	// a histogram's memory for the next read.
	prev map[string]rtValue
}

// rtValue is a copy of one runtime metric's value.
type rtValue struct {
	u       uint64
	f       float64
	counts  []uint64
	buckets []float64
}

func copyValue(v metrics.Value) rtValue {
	switch v.Kind() {
	case metrics.KindUint64:
		return rtValue{u: v.Uint64()}
	case metrics.KindFloat64:
		return rtValue{f: v.Float64()}
	case metrics.KindFloat64Histogram:
		h := v.Float64Histogram()
		return rtValue{counts: append([]uint64(nil), h.Counts...), buckets: h.Buckets}
	}
	return rtValue{}
}

const (
	rtSchedLatency = "/sched/latencies:seconds"
	rtGCPauses     = "/sched/pauses/total/gc:seconds"
	rtGCCycles     = "/gc/cycles/total:gc-cycles"
	rtGCCPU        = "/cpu/classes/gc/total:cpu-seconds"
	rtAssistCPU    = "/cpu/classes/gc/mark/assist:cpu-seconds"
	rtUserCPU      = "/cpu/classes/user:cpu-seconds"
)

func newSoakRuntime() *soakRuntime {
	r := &soakRuntime{}
	for _, name := range []string{rtSchedLatency, rtGCPauses, rtGCCycles, rtGCCPU, rtAssistCPU, rtUserCPU} {
		r.samples = append(r.samples, metrics.Sample{Name: name})
	}
	return r
}

// sample returns the interval's figures as log attributes: the p50,
// p99 and largest scheduling latency (time a runnable goroutine waited
// to run), the p99 and largest GC pause, the GC cycles, and the CPU
// time Go spent in GC and in mark assists, against the CPU time Go's
// own code ran (Go estimates the CPU classes at each GC).
// Latencies are bucket upper bounds, in microseconds. The first call
// returns the figures since the process started.
func (r *soakRuntime) sample() []any {
	metrics.Read(r.samples)
	cur := map[string]rtValue{}
	for _, s := range r.samples {
		cur[s.Name] = copyValue(s.Value)
	}
	defer func() { r.prev = cur }()
	sched := histDelta(cur[rtSchedLatency], r.prev[rtSchedLatency])
	pauses := histDelta(cur[rtGCPauses], r.prev[rtGCPauses])
	return []any{
		"sched_lat_p50_us", micros(sched.quantile(0.50)),
		"sched_lat_p99_us", micros(sched.quantile(0.99)),
		"sched_lat_max_us", micros(sched.quantile(1)),
		"sched_lat_over_10ms", sched.over(0.010),
		"gc_pause_p99_us", micros(pauses.quantile(0.99)),
		"gc_pause_max_us", micros(pauses.quantile(1)),
		"gc_cycles", uintDelta(cur[rtGCCycles], r.prev[rtGCCycles]),
		"gc_cpu_ms", floatDelta(cur[rtGCCPU], r.prev[rtGCCPU]) * 1000,
		"gc_assist_cpu_ms", floatDelta(cur[rtAssistCPU], r.prev[rtAssistCPU]) * 1000,
		"go_user_cpu_ms", floatDelta(cur[rtUserCPU], r.prev[rtUserCPU]) * 1000,
	}
}

func micros(sec float64) int64 {
	if math.IsInf(sec, 1) {
		return -1
	}
	return int64(sec * float64(time.Second/time.Microsecond))
}

// The deltas treat a missing previous value as zero, so the first
// sample covers the time since the process started.
func uintDelta(cur, prev rtValue) uint64 { return cur.u - prev.u }

func floatDelta(cur, prev rtValue) float64 { return cur.f - prev.f }

// hist is a runtime/metrics histogram's counts over one interval.
type hist struct {
	counts  []uint64
	buckets []float64 // len(counts)+1 boundaries
}

func histDelta(cur, prev rtValue) hist {
	h := hist{counts: append([]uint64(nil), cur.counts...), buckets: cur.buckets}
	if len(prev.counts) == len(h.counts) {
		for i := range h.counts {
			h.counts[i] -= prev.counts[i]
		}
	}
	return h
}

// quantile is the upper bound of the bucket holding quantile q (q = 1:
// the largest value seen), 0 with no observations.
func (h hist) quantile(q float64) float64 {
	var total uint64
	for _, n := range h.counts {
		total += n
	}
	if total == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(total)))
	rank = max(rank, 1)
	var seen uint64
	for i, n := range h.counts {
		seen += n
		if seen >= rank {
			return h.buckets[i+1]
		}
	}
	return h.buckets[len(h.buckets)-1]
}

// over counts the observations in buckets that start at or above min.
func (h hist) over(min float64) uint64 {
	var n uint64
	for i, c := range h.counts {
		if h.buckets[i] >= min {
			n += c
		}
	}
	return n
}

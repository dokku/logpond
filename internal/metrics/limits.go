package metrics

import (
	"math"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dokku/logpond/internal/limits"
)

// limitMetrics are the derived limits and the host the cap read (#192).
type limitMetrics struct {
	LimitBytes         *prometheus.GaugeVec
	ActiveRowGroupRows *prometheus.GaugeVec
	host               *hostCollector
}

func newLimitMetrics(reg *prometheus.Registry) limitMetrics {
	l := limitMetrics{
		LimitBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "logpond_limit_bytes",
			Help: "Internal limits in effect, in bytes, by limit and where the value came from (derived, explicit or capped).",
		}, []string{"limit", "source"}),
		ActiveRowGroupRows: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "logpond_active_row_group_rows",
			Help: "Rows per row group in active segment files.",
		}, []string{"source"}),
		host: &hostCollector{
			memory: prometheus.NewDesc("logpond_host_memory_bytes", "Memory available to Logpond (cgroup limit or machine memory), as read at startup or the last reload. Absent when unknown.", nil, nil),
			cpus:   prometheus.NewDesc("logpond_host_cpus", "CPUs available to Logpond (cgroup quota or machine CPUs), as read at startup or the last reload.", nil, nil),
		},
	}
	reg.MustRegister(l.LimitBytes, l.ActiveRowGroupRows, l.host)
	return l
}

// SetLimits publishes the limits in effect.
func (m *Metrics) SetLimits(r limits.Result) {
	m.LimitBytes.Reset()
	if m.diskMetrics != nil {
		m.reserveMu.Lock()
		m.reserveSource = ""
		m.reserveMu.Unlock()
	}
	for _, l := range []struct {
		name string
		l    limits.Limit
	}{
		{"duckdb_open", r.Open},
		{"duckdb_seal", r.Seal},
		{"ring_buffer", r.RingBuffer},
		{"ingest_requests", r.Inflight},
		{"checkpoint", r.Checkpoint},
		{"checkpoint_during_seal", r.SealCheckpoint},
		{"sealed_reads", r.SealedReads},
		{"go_memory", r.GoMemory},
	} {
		if l.l.Bytes <= 0 {
			continue // GOMEMLIMIT=off
		}
		m.LimitBytes.WithLabelValues(l.name, string(l.l.Source)).Set(float64(l.l.Bytes))
	}
	m.ActiveRowGroupRows.Reset()
	m.ActiveRowGroupRows.WithLabelValues(string(r.RowGroupSource)).Set(float64(r.RowGroupRows))
	m.SetHost(r.Host)
}

// SetHost publishes the host's memory and CPUs; unknown values are not
// emitted.
func (m *Metrics) SetHost(h limits.Host) {
	m.host.memoryBytes.Store(h.MemoryBytes)
	m.host.cpuBits.Store(math.Float64bits(h.CPUs))
}

type hostCollector struct {
	memory, cpus *prometheus.Desc
	memoryBytes  atomic.Int64
	cpuBits      atomic.Uint64
}

func (c *hostCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.memory
	ch <- c.cpus
}

func (c *hostCollector) Collect(ch chan<- prometheus.Metric) {
	if n := c.memoryBytes.Load(); n > 0 {
		ch <- prometheus.MustNewConstMetric(c.memory, prometheus.GaugeValue, float64(n))
	}
	if n := math.Float64frombits(c.cpuBits.Load()); n > 0 {
		ch <- prometheus.MustNewConstMetric(c.cpus, prometheus.GaugeValue, n)
	}
}

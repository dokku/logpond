package metrics

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

// unopenedMetrics is the gauge of open segments that need more memory to
// open (#443), read at scrape time like the seal backlog.
type unopenedMetrics struct {
	SegmentsUnopened prometheus.GaugeFunc
	read             atomic.Pointer[func() int]
}

func newUnopenedMetrics(reg *prometheus.Registry) *unopenedMetrics {
	u := &unopenedMetrics{}
	u.SegmentsUnopened = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "logpond_segments_needing_memory",
		Help: "Open segments whose files need more memory to open than Logpond has. Their events are kept, and searches report them unavailable. Above 0, raise memory_limits.duckdb or give Logpond more memory.",
	}, func() float64 {
		if f := u.read.Load(); f != nil {
			return float64((*f)())
		}
		return 0
	})
	reg.MustRegister(u.SegmentsUnopened)
	return u
}

// SetSegmentsUnopened sets what the gauge reads.
func (u *unopenedMetrics) SetSegmentsUnopened(f func() int) { u.read.Store(&f) }

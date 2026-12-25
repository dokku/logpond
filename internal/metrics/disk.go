package metrics

import (
	"sync"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/prometheus/client_golang/prometheus"
)

// Disk metrics (#144).
type diskMetrics struct {
	DiskFreeBytes          *prometheus.GaugeVec
	DiskTotalBytes         *prometheus.GaugeVec
	IngestDiskWriteRate    prometheus.Gauge
	DiskWatermarkBytes     *prometheus.GaugeVec
	DiskLevel              prometheus.Gauge
	DiskReservedBytes      prometheus.Gauge
	SegmentRemovalsPending prometheus.Gauge
	SegmentSealsDelayed    *prometheus.CounterVec
	IngestRefusedTotal     *prometheus.CounterVec
	// SegmentWindowsReopened counts the late segments opened because the
	// clock went back into a window that had already sealed (#229).
	SegmentWindowsReopened prometheus.Counter

	reserveMu     sync.Mutex
	reserveSource string
}

// Ingest refusal reasons for logpond_ingest_refused_total.
const (
	RefusedBufferFull = "buffer_full"
	RefusedIngestBusy = "ingest_busy"
	RefusedDiskFull   = "disk_full"
	// RefusedShuttingDown is a request that arrived once Logpond had
	// begun to stop (#166), answered 503.
	RefusedShuttingDown = "shutting_down"
	// A browser's request from another website (#412), answered 403:
	// cross_origin, or host_not_allowed for a host name that is not in
	// auth.allowed_hosts. The reasons are the error codes.
	RefusedCrossOrigin    = "cross_origin"
	RefusedHostNotAllowed = "host_not_allowed"
)

func newDiskMetrics(reg *prometheus.Registry) *diskMetrics {
	d := &diskMetrics{
		DiskFreeBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "logpond_disk_free_bytes",
			Help: "Free bytes Logpond may use on the filesystem holding dir: data, plus active, tmp, sealed or upload_tmp when on a different filesystem.",
		}, []string{"dir"}),
		DiskTotalBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "logpond_disk_total_bytes",
			Help: "Size of the filesystem holding dir.",
		}, []string{"dir"}),
		IngestDiskWriteRate: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_ingest_disk_write_rate_bytes",
			Help: "Ingest's write rate into the open segments, in bytes a second, as the disk reserve uses it: the peak one-minute rate in the last window.",
		}),
		DiskWatermarkBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "logpond_disk_watermark_bytes",
			Help: "Free space thresholds: seal (the next pending seal's need plus the reserve) and low (the open window's projected seal need plus the reserve).",
		}, []string{"watermark"}),
		DiskLevel: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_disk_level",
			Help: "Disk level: 0 ok, 1 low, 2 seal_short, 3 flood (ingest paused).",
		}),
		DiskReservedBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_disk_reserved_bytes",
			Help: "Bytes held for admitted rehydrate and import jobs, the running seal and leftover jobs.",
		}),
		SegmentRemovalsPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "logpond_segment_removals_pending",
			Help: "Sealed segments whose files could not all be removed yet; each holds its files' disk space until it is finished.",
		}),
		SegmentSealsDelayed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_segment_seals_delayed_total",
			Help: "Seals not started for lack of free disk, by reason.",
		}, []string{"reason"}),
		IngestRefusedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_ingest_refused_total",
			Help: "Ingest requests refused, by reason: buffer_full and ingest_busy (rate refusals), disk_full, shutting_down, or cross_origin and host_not_allowed (sent by a browser from another website).",
		}, []string{"reason"}),
		SegmentWindowsReopened: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "logpond_segment_windows_reopened_total",
			Help: "Late segments opened because the clock went back into a window that had already sealed; the window's events go to the late segment.",
		}),
	}
	reg.MustRegister(d.DiskFreeBytes, d.DiskTotalBytes, d.IngestDiskWriteRate, d.DiskWatermarkBytes,
		d.DiskLevel, d.DiskReservedBytes, d.SegmentRemovalsPending, d.SegmentSealsDelayed, d.IngestRefusedTotal,
		d.SegmentWindowsReopened)
	return d
}

// ObserveDisk publishes a disk sample (diskspace.Observer).
func (m *Metrics) ObserveDisk(s diskspace.Snapshot) {
	if m == nil {
		return
	}
	for _, d := range s.Dirs {
		m.DiskFreeBytes.WithLabelValues(d.Name).Set(float64(d.Free))
		m.DiskTotalBytes.WithLabelValues(d.Name).Set(float64(d.Total))
	}
	m.IngestDiskWriteRate.Set(s.Rate)
	m.DiskWatermarkBytes.WithLabelValues("seal").Set(float64(s.SealWatermark))
	m.DiskWatermarkBytes.WithLabelValues("low").Set(float64(s.LowWatermark))
	m.DiskLevel.Set(float64(s.Level))
	m.DiskReservedBytes.Set(float64(s.Reserved))
	m.setReserve(s.Reserve, s.ReserveSource)
}

// setReserve publishes the reserve as logpond_limit_bytes{limit=
// "disk_reserve"}; when its source changes the old series is deleted,
// so there is one series.
func (m *Metrics) setReserve(n int64, source string) {
	if source == "" {
		return
	}
	m.reserveMu.Lock()
	defer m.reserveMu.Unlock()
	if m.reserveSource != "" && m.reserveSource != source {
		m.LimitBytes.DeleteLabelValues("disk_reserve", m.reserveSource)
	}
	m.reserveSource = source
	m.LimitBytes.WithLabelValues("disk_reserve", source).Set(float64(n))
}

// ObserveSealDelayed counts a delayed seal (segments.DiskObserver).
func (m *Metrics) ObserveSealDelayed(reason string) {
	if m == nil {
		return
	}
	m.SegmentSealsDelayed.WithLabelValues(reason).Inc()
}

// ObserveWindowReopened counts a window the clock went back into after
// it had sealed (segments.ClockObserver, #229).
func (m *Metrics) ObserveWindowReopened() {
	if m == nil {
		return
	}
	m.SegmentWindowsReopened.Inc()
}

// ObserveRemovalsPending publishes the unfinished removals.
func (m *Metrics) ObserveRemovalsPending(n int) {
	if m == nil {
		return
	}
	m.SegmentRemovalsPending.Set(float64(n))
}

// IngestRefused counts one refused ingest request.
func (m *Metrics) IngestRefused(reason string) {
	if m == nil {
		return
	}
	m.IngestRefusedTotal.WithLabelValues(reason).Inc()
}

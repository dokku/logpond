package diskspace

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Dir is a directory Logpond writes to, named for the metrics: data,
// active, tmp, sealed, upload_tmp.
type Dir struct {
	Name string
	Path string
}

// SegmentState is what the monitor needs from the segment manager.
type SegmentState struct {
	// Files is each open segment's file plus WAL bytes (segments that
	// take writes; sealing ones are left out). Ingest's write rate is
	// the growth of these.
	Files map[string]int64
	// Open is the number of open segments.
	Open int
	// Pending is the size (files and spill) of the largest closed
	// segment waiting to seal, 0 when none.
	Pending int64
	// Current is the open window's size, and Elapsed how far into its
	// window it is.
	Current int64
	Elapsed time.Duration
	// Deferred is the number of recovery actions deferred for a full
	// disk. While any remain the level is flood.
	Deferred int
}

// Segments is the segment manager, as the monitor sees it.
type Segments interface {
	DiskState() SegmentState
}

// Snapshot is one sample.
type Snapshot struct {
	At time.Time
	// Dirs has one entry per filesystem, named for its first directory.
	Dirs []DirUsage
	// Free and Total are the data directory's filesystem's.
	Free, Total int64
	Reserved    int64
	// Reserve is F and ReserveSource where it comes from.
	Reserve       int64
	ReserveSource string
	// Rate is ingest's write rate the reserve uses (bytes a second): the
	// peak one-minute rate in the last window. Growth is the larger of
	// it and the expected load's.
	Rate   float64
	Growth float64
	// SealWatermark and LowWatermark are the pending seal's and the open
	// window's needs plus the reserve.
	SealWatermark, LowWatermark int64
	Level                       Level
	Deferred                    int
}

// DirUsage is one filesystem's measurement.
type DirUsage struct {
	Name  string
	Free  int64
	Total int64
}

// Observer receives every sample (the metrics).
type Observer interface {
	ObserveDisk(Snapshot)
}

// Options configure a Monitor.
type Options struct {
	Dirs   []Dir
	Terms  Terms
	Logger *slog.Logger
	// Observer, when set, is told about every sample.
	Observer Observer
	// Interval is the sampling period, 5s by default; FastInterval the
	// period while free space is within 10 seconds of ingest's write
	// rate of a watermark, 1s by default.
	Interval, FastInterval time.Duration
	// Measure and Device replace the filesystem calls (tests).
	Measure func(path string) (Usage, error)
	Device  func(path string) (uint64, error)
	Now     func() time.Time
}

type fsGroup struct {
	name  string
	path  string
	names map[string]bool
}

// Monitor samples free space and keeps the level.
type Monitor struct {
	opts    Options
	logger  *slog.Logger
	measure func(string) (Usage, error)
	now     func() time.Time
	groups  []fsGroup
	upload  int // index of upload_tmp's group, -1 if none

	level atomic.Int32

	mu       sync.Mutex
	segs     Segments
	last     Snapshot
	floodF   int64 // F when flood began; F never shrinks below it at flood
	reserved map[*reservation]struct{}
	jobs     map[*Ticket]struct{}
	notify   []func()
	sealSecs float64 // the last full-window seal's duration
	// ingest's write rate
	prevFiles map[string]int64
	cum       float64
	cumHist   []point
	peaks     []point
	observed  bool // the observed rate sets the reserve
	lowWarned string
	wake      chan struct{}
}

type point struct {
	t time.Time
	v float64
}

type reservation struct {
	fixed int64
	fn    func() int64
}

func (r *reservation) bytes() int64 {
	if r.fn != nil {
		return max(0, r.fn())
	}
	return r.fixed
}

// New builds a monitor. It returns nil and logs one info line when free
// space cannot be measured here; every helper treats a nil monitor as
// checks off.
func New(opts Options) (*Monitor, error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Interval <= 0 {
		opts.Interval = 5 * time.Second
	}
	if opts.FastInterval <= 0 {
		opts.FastInterval = time.Second
	}
	if opts.Measure == nil {
		opts.Measure = Measure
	}
	if opts.Device == nil {
		opts.Device = Device
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if len(opts.Dirs) == 0 {
		return nil, errors.New("diskspace: no directories")
	}
	m := &Monitor{
		opts:     opts,
		logger:   opts.Logger,
		measure:  opts.Measure,
		now:      opts.Now,
		upload:   -1,
		reserved: map[*reservation]struct{}{},
		jobs:     map[*Ticket]struct{}{},
		wake:     make(chan struct{}, 1),
		sealSecs: opts.Terms.SealSeconds,
	}
	byDev := map[uint64]int{}
	for _, d := range opts.Dirs {
		dev, err := opts.Device(d.Path)
		if errors.Is(err, ErrUnsupported) {
			opts.Logger.Info("free disk space cannot be measured on this platform; the disk checks are off")
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("diskspace: %s: %w", d.Path, err)
		}
		i, ok := byDev[dev]
		if !ok {
			i = len(m.groups)
			byDev[dev] = i
			m.groups = append(m.groups, fsGroup{name: d.Name, path: d.Path, names: map[string]bool{}})
		}
		m.groups[i].names[d.Name] = true
		if d.Name == "upload_tmp" {
			m.upload = i
		}
	}
	if _, err := m.measure(m.groups[0].path); errors.Is(err, ErrUnsupported) {
		opts.Logger.Info("free disk space cannot be measured on this platform; the disk checks are off")
		return nil, nil
	}
	m.Sample()
	return m, nil
}

// SetSegments connects the segment manager, which is built after the
// monitor. Until then the monitor knows no segments.
func (m *Monitor) SetSegments(s Segments) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.segs = s
	m.mu.Unlock()
}

// OnSpaceFreed registers fn to be called, outside the monitor's lock,
// when the level improves or free space rises past the release
// threshold: the flusher's wake and the seal loop's kick.
func (m *Monitor) OnSpaceFreed(fn func()) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.notify = append(m.notify, fn)
	m.mu.Unlock()
}

// ObserveSealDuration records a full window's seal duration, the T in
// the seal's need.
func (m *Monitor) ObserveSealDuration(d time.Duration) {
	if m == nil || d <= 0 {
		return
	}
	m.mu.Lock()
	m.sealSecs = d.Seconds()
	m.mu.Unlock()
}

// Level is the level of the last sample.
func (m *Monitor) Level() Level {
	if m == nil {
		return LevelOK
	}
	return Level(m.level.Load())
}

// Last is the last sample.
func (m *Monitor) Last() Snapshot {
	if m == nil {
		return Snapshot{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last
}

// HealthReason is /healthz's reason while ingest is paused, "" otherwise.
func (m *Monitor) HealthReason() string {
	if m == nil || m.Level() != LevelFlood {
		return ""
	}
	s := m.Last()
	if s.Deferred > 0 {
		return "recovery deferred: disk full"
	}
	return fmt.Sprintf("disk full: ingest paused (%d bytes free, %d reserved)", s.Free, s.Reserve)
}

// Refusal is the error for a request refused at flood, nil otherwise.
func (m *Monitor) Refusal(what string) error {
	if m.Level() != LevelFlood {
		return nil
	}
	s := m.Last()
	return &RefusedError{Free: s.Free, Reserved: s.Reserve, What: what}
}

// Run samples until ctx ends.
func (m *Monitor) Run(ctx context.Context) {
	if m == nil {
		return
	}
	for {
		d := m.nextInterval()
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		case <-m.wake:
			t.Stop()
		}
		m.Sample()
	}
}

// Wake makes Run sample at once.
func (m *Monitor) Wake() {
	if m == nil {
		return
	}
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *Monitor) nextInterval() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.last
	near := 10 * s.Growth
	avail := float64(s.Free - s.Reserved)
	for _, w := range []int64{s.Reserve, s.SealWatermark, s.LowWatermark, ReleaseThreshold(s.Reserve)} {
		if w > 0 && avail >= float64(w) && avail-float64(w) < near {
			return m.opts.FastInterval
		}
	}
	return m.opts.Interval
}

// Sample measures now, recomputes the level and returns the sample.
func (m *Monitor) Sample() Snapshot {
	if m == nil {
		return Snapshot{}
	}
	now := m.now()
	dirs := make([]DirUsage, len(m.groups))
	for i, g := range m.groups {
		u, err := m.measure(g.path)
		if err != nil {
			m.logger.Warn("measuring free disk space", "dir", g.name, "path", g.path, "err", err)
		}
		dirs[i] = DirUsage{Name: g.name, Free: u.Free, Total: u.Total}
	}
	m.mu.Lock()
	var st SegmentState
	if m.segs != nil {
		segs := m.segs
		m.mu.Unlock()
		st = segs.DiskState()
		m.mu.Lock()
	}
	rate := m.observeRateLocked(now, st.Files)
	s := Snapshot{At: now, Dirs: dirs, Free: dirs[0].Free, Total: dirs[0].Total, Rate: rate, Deferred: st.Deferred}
	s.Reserved = m.reservedLocked()
	growth := m.growthLocked(rate)
	s.Growth = growth
	s.Reserve, s.ReserveSource = m.opts.Terms.Reserve(st.Open, growth)
	old := Level(m.level.Load())
	if old == LevelFlood && s.Reserve < m.floodF {
		s.Reserve = m.floodF
	}
	if st.Pending > 0 {
		s.SealWatermark = SealNeed(st.Pending, growth, m.sealSecs) + s.Reserve
	}
	s.LowWatermark = m.projectedNeedLocked(st, growth) + s.Reserve
	avail := s.Free - s.Reserved
	var lvl Level
	switch {
	case st.Deferred > 0:
		lvl = LevelFlood
	case old == LevelFlood && s.Free < ReleaseThreshold(s.Reserve):
		lvl = LevelFlood
	case s.Free < s.Reserve:
		lvl = LevelFlood
	case st.Pending > 0 && avail < s.SealWatermark:
		lvl = LevelSealShort
	case avail < s.LowWatermark:
		lvl = LevelLow
	}
	s.Level = lvl
	if lvl == LevelFlood {
		m.floodF = max(m.floodF, s.Reserve)
	} else {
		m.floodF = 0
	}
	crossedRelease := m.last.Free < ReleaseThreshold(m.last.Reserve) && s.Free >= ReleaseThreshold(s.Reserve)
	m.level.Store(int32(lvl))
	m.last = s
	var cancel []*Ticket
	if lvl == LevelFlood && old != LevelFlood {
		for t := range m.jobs {
			cancel = append(cancel, t)
		}
	}
	var notify []func()
	if lvl < old || crossedRelease {
		notify = append(notify, m.notify...)
	}
	window := m.opts.Terms.Window
	lowWarn := ""
	if lvl == LevelLow && m.lowWarned != windowKey(now, window) {
		m.lowWarned = windowKey(now, window)
		lowWarn = m.lowWarned
	}
	m.mu.Unlock()

	if lvl != old {
		m.logLevel(old, s)
	} else if lowWarn != "" {
		m.logLevel(old, s)
	}
	for _, t := range cancel {
		t.cancel(ErrDiskFull)
	}
	if m.opts.Observer != nil {
		m.opts.Observer.ObserveDisk(s)
	}
	for _, fn := range notify {
		fn()
	}
	return s
}

func windowKey(t time.Time, w time.Duration) string {
	if w <= 0 {
		w = time.Hour
	}
	return t.UTC().Truncate(w).Format(time.RFC3339)
}

func (m *Monitor) logLevel(old Level, s Snapshot) {
	args := []any{"level", s.Level.String(), "previous", old.String(), "free_bytes", s.Free, "total_bytes", s.Total,
		"reserved_bytes", s.Reserved, "reserve_bytes", s.Reserve, "reserve_source", s.ReserveSource,
		"seal_watermark_bytes", s.SealWatermark, "low_watermark_bytes", s.LowWatermark, "deferred_recovery_actions", s.Deferred}
	switch s.Level {
	case LevelOK:
		m.logger.Info("free disk space is back above every watermark", args...)
	case LevelLow:
		m.logger.Warn("free disk space is short of the open window's projected seal; free space or set retention.max_size", args...)
	case LevelSealShort:
		m.logger.Warn("free disk space is short of a pending seal; the seal is delayed", args...)
	case LevelFlood:
		m.logger.Warn("free disk space is at the reserve; ingest, rehydrate and import are refused", args...)
	}
}

// observeRateLocked adds the open segments' growth since the last
// sample and returns the peak one-minute rate in the last window. A
// segment that shrank (a checkpoint moving its WAL into the file) or
// left counts nothing.
func (m *Monitor) observeRateLocked(now time.Time, files map[string]int64) float64 {
	var grew float64
	for id, prev := range m.prevFiles {
		if cur, ok := files[id]; ok && cur > prev {
			grew += float64(cur - prev)
		}
	}
	m.prevFiles = make(map[string]int64, len(files))
	for id, n := range files {
		m.prevFiles[id] = n
	}
	m.cum += grew
	m.cumHist = append(m.cumHist, point{now, m.cum})
	// Keep one point at least a minute old as the base.
	cut := now.Add(-time.Minute)
	for len(m.cumHist) > 1 && !m.cumHist[1].t.After(cut) {
		m.cumHist = m.cumHist[1:]
	}
	var rate float64
	if base := m.cumHist[0]; now.Sub(base.t) > 0 {
		rate = (m.cum - base.v) / time.Minute.Seconds()
	}
	w := m.opts.Terms.Window
	if w <= 0 {
		w = time.Hour
	}
	m.peaks = append(m.peaks, point{now, rate})
	wcut := now.Add(-w)
	i := 0
	for i < len(m.peaks) && m.peaks[i].t.Before(wcut) {
		i++
	}
	m.peaks = m.peaks[i:]
	peak := 0.0
	for _, p := range m.peaks {
		peak = max(peak, p.v)
	}
	return peak
}

func (m *Monitor) growthLocked(rate float64) float64 {
	g := max(rate, m.opts.Terms.ExpectedGrowth)
	observed := rate > m.opts.Terms.ExpectedGrowth && m.opts.Terms.Explicit == 0
	if observed != m.observed {
		m.observed = observed
		if observed {
			m.logger.Info("ingest's observed write rate is above the expected load's; it sets the disk reserve",
				"rate_bytes_per_second", int64(rate), "expected_bytes_per_second", int64(m.opts.Terms.ExpectedGrowth))
		} else {
			m.logger.Info("ingest's observed write rate is back under the expected load's; the expected load sets the disk reserve",
				"expected_bytes_per_second", int64(m.opts.Terms.ExpectedGrowth))
		}
	}
	return g
}

// projectedNeedLocked is need_end: the seal need of the open window at
// its end, from its size so far once a sixth of the window has passed,
// from the expected growth before.
func (m *Monitor) projectedNeedLocked(st SegmentState, growth float64) int64 {
	w := m.opts.Terms.Window
	if w <= 0 {
		return 0
	}
	var aEnd int64
	if st.Elapsed >= w/6 && st.Current > 0 {
		aEnd = int64(float64(st.Current) * float64(w) / float64(st.Elapsed))
	} else {
		aEnd = int64(m.opts.Terms.ExpectedGrowth * w.Seconds())
	}
	return SealNeed(aEnd, growth, m.sealSecs)
}

func (m *Monitor) reservedLocked() int64 {
	var n int64
	for r := range m.reserved {
		n += r.bytes()
	}
	return n
}

// Decision is the result of a fit check.
type Decision struct {
	OK       bool
	Need     int64
	Free     int64
	Reserved int64
	Reserve  int64
}

// SealFits samples now and reports whether a seal of a segment of a
// bytes fits: free − reserved ≥ need + F.
func (m *Monitor) SealFits(a int64) Decision {
	if m == nil {
		return Decision{OK: true}
	}
	s := m.Sample()
	need := m.SealNeed(a)
	return Decision{OK: s.Free-s.Reserved >= need+s.Reserve, Need: need, Free: s.Free, Reserved: s.Reserved, Reserve: s.Reserve}
}

// SealNeed is the need of a seal of a segment of a bytes at the current
// growth and seal duration.
func (m *Monitor) SealNeed(a int64) int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return SealNeed(a, max(m.last.Growth, m.opts.Terms.ExpectedGrowth), m.sealSecs)
}

// TempCap is the spill cap for a seal of a segment of a bytes:
// free − F − a − growth × T, at least 64MB, from a fresh sample. The
// reservations are not subtracted: the seal's own hold is the room its
// spill is meant to use.
func (m *Monitor) TempCap(a int64) int64 {
	const floor = 64 << 20
	if m == nil {
		return 0
	}
	s := m.Sample()
	m.mu.Lock()
	grow := int64(s.Growth * m.sealSecs)
	m.mu.Unlock()
	return max(floor, s.Free-s.Reserve-a-grow)
}

// JobFits reports whether a job writing n bytes fits beside the pending
// seal and the open window's end: free − reserved − n ≥ F + max(pending
// seal need, need_end). It is checked on a fresh sample.
func (m *Monitor) JobFits(n int64) Decision {
	if m == nil {
		return Decision{OK: true}
	}
	s := m.Sample()
	wm := max(s.SealWatermark, s.LowWatermark, s.Reserve)
	ok := s.Level != LevelFlood && s.Free-s.Reserved-n >= wm
	return Decision{OK: ok, Need: n, Free: s.Free, Reserved: s.Reserved, Reserve: s.Reserve}
}

// Hold reserves fn's bytes, recomputed on every sample, until release
// is called; for a seal, its remaining need.
func (m *Monitor) Hold(fn func() int64) (release func()) {
	if m == nil {
		return func() {}
	}
	return m.hold(&reservation{fn: fn})
}

// HoldBytes reserves n bytes until release is called.
func (m *Monitor) HoldBytes(n int64) (release func()) {
	if m == nil || n <= 0 {
		return func() {}
	}
	return m.hold(&reservation{fixed: n})
}

func (m *Monitor) hold(r *reservation) func() {
	m.mu.Lock()
	m.reserved[r] = struct{}{}
	m.last.Reserved = m.reservedLocked()
	m.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			delete(m.reserved, r)
			m.last.Reserved = m.reservedLocked()
			m.mu.Unlock()
		})
	}
}

// Reserved is the bytes held now.
func (m *Monitor) Reserved() int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reservedLocked()
}

// dirNames lists the directory names measured on each filesystem, for
// tests.
func (m *Monitor) dirNames() [][]string {
	var out [][]string
	for _, g := range m.groups {
		var names []string
		for n := range g.names {
			names = append(names, n)
		}
		sort.Strings(names)
		out = append(out, names)
	}
	return out
}

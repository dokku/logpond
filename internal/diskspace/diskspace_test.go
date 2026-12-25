package diskspace

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/limits"
)

const gib = int64(1) << 30

func TestMeasureAndDevice(t *testing.T) {
	dir := t.TempDir()
	u, err := Measure(dir)
	if errors.Is(err, ErrUnsupported) {
		t.Skip("unsupported platform")
	}
	if err != nil || u.Free <= 0 || u.Total < u.Free {
		t.Fatalf("Measure = %+v, %v", u, err)
	}
	d1, err := Device(dir)
	if err != nil {
		t.Fatal(err)
	}
	d2, _ := Device(t.TempDir())
	if d1 != d2 {
		t.Fatalf("two temp dirs on different devices: %d %d", d1, d2)
	}
}

func TestIsFull(t *testing.T) {
	for _, err := range []error{
		syscall.ENOSPC,
		fmt.Errorf("writing: %w", syscall.EFBIG),
		errors.New("IO Error: Could not write file \"x.wal\": No space left on device"),
		errors.New("Out of Memory Error: failed to offload data block of size 256.0 KiB (60.0 GiB/60.0 GiB used). This limit was set by the 'max_temp_directory_size' setting."),
		errors.New("File too large"),
		sqliteErr(13),
		sqliteErr(13 | 0x100),
	} {
		if !IsFull(err) {
			t.Errorf("IsFull(%v) = false", err)
		}
	}
	for _, err := range []error{nil, errors.New("boom"), sqliteErr(5), syscall.EACCES} {
		if IsFull(err) {
			t.Errorf("IsFull(%v) = true", err)
		}
	}
}

type sqliteErr int

func (e sqliteErr) Error() string { return fmt.Sprintf("sqlite error %d", int(e)) }
func (e sqliteErr) Code() int     { return int(e) }

// The reserve at 1,000 events a second with #192's derived limits on a
// host with room for them (the plan's table), with the ring buffer
// counted twice for the ingest journal since #166, and the sealed-read
// spill's 1GiB on top since #173.
func TestReserve_Figures(t *testing.T) {
	cases := []struct {
		size     int64
		one, two float64 // GiB
	}{
		{1024, 2.00, 2.26},
		{2048, 2.00, 2.35},
		{4096, 2.14, 2.50},
		{8192, 2.77, 3.13},
		{32768, 7.87, 8.62},
	}
	for _, tc := range cases {
		r := limits.Derive(limits.Load{EventSize: tc.size, Rate: 1000}, limits.Overrides{}, limits.GoMem{}, limits.Host{MemoryBytes: 64 << 30, CPUs: 16}, limits.PRD86)
		terms := TermsFrom(r, time.Hour, 0)
		for n, want := range map[int]float64{1: tc.one, 2: tc.two} {
			f, src := terms.Reserve(n, 0)
			got := float64(f) / float64(gib)
			if math.Abs(got-want) > 0.01 || src != "derived" {
				t.Errorf("size %d, %d open: F = %.2fGiB (%s), want %.2fGiB", tc.size, n, got, src, want)
			}
		}
	}
	terms := Terms{Explicit: 5 * gib}
	if f, src := terms.Reserve(3, 1e12); f != 5*gib || src != "explicit" {
		t.Fatalf("explicit reserve = %d %s", f, src)
	}
}

func TestReserve_ObservedRate(t *testing.T) {
	terms := Terms{ExpectedGrowth: 1e6}
	f, src := terms.Reserve(1, 0.39e9)
	if src != "observed" || f < 22*gib-gib || f > 22*gib+gib {
		t.Fatalf("F at 0.39GB/s = %.1fGiB (%s), want about 22GiB observed", float64(f)/float64(gib), src)
	}
	if ReleaseThreshold(gib) != gib+512<<20 || ReleaseThreshold(10*gib) != 15*gib {
		t.Fatal("release threshold")
	}
}

// fakeFS is a fake filesystem and segment manager.
type fakeFS struct {
	mu    sync.Mutex
	free  int64
	total int64
	now   time.Time
	st    SegmentState
}

func (f *fakeFS) measure(string) (Usage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return Usage{Free: f.free, Total: f.total}, nil
}

func (f *fakeFS) DiskState() SegmentState {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := f.st
	st.Files = map[string]int64{}
	for k, v := range f.st.Files {
		st.Files[k] = v
	}
	return st
}

func (f *fakeFS) set(fn func(f *fakeFS)) {
	f.mu.Lock()
	fn(f)
	f.mu.Unlock()
}

func (f *fakeFS) clock() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func newFake(t *testing.T, free int64, terms Terms) (*Monitor, *fakeFS) {
	t.Helper()
	return newFakeAt(t, free, terms, time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC), false)
}

// newFakeAt starts the monitor at at; with oneFS upload_tmp is on the
// data filesystem.
func newFakeAt(t *testing.T, free int64, terms Terms, at time.Time, oneFS bool) (*Monitor, *fakeFS) {
	t.Helper()
	f := &fakeFS{free: free, total: 100 * gib, now: at}
	if terms.Window == 0 {
		terms.Window = time.Hour
	}
	m, err := New(Options{
		Dirs:    []Dir{{"data", "/data"}, {"active", "/data/segments/active"}, {"upload_tmp", "/tmp"}},
		Terms:   terms,
		Measure: f.measure,
		Device: func(p string) (uint64, error) {
			if p == "/tmp" && !oneFS {
				return 2, nil
			}
			return 1, nil
		},
		Now: f.clock,
	})
	if err != nil || m == nil {
		t.Fatalf("New: %v", err)
	}
	m.SetSegments(f)
	return m, f
}

func TestMonitor_GroupsByDevice(t *testing.T) {
	m, _ := newFake(t, 50*gib, Terms{})
	got := fmt.Sprint(m.dirNames())
	if got != "[[active data] [upload_tmp]]" {
		t.Fatalf("groups %s", got)
	}
}

func TestMonitor_LevelsMostSevereWins(t *testing.T) {
	terms := Terms{ExpectedGrowth: 1e6, SealSeconds: 100} // F = 1GiB
	m, f := newFake(t, 50*gib, terms)
	if l := m.Sample().Level; l != LevelOK {
		t.Fatalf("level %s at 50GiB free", l)
	}
	// Half the window is left at 14:30: it projects 3 × 1.8GB + 100MB
	// of expected load (#284); 6GiB free is short of that plus F.
	f.set(func(f *fakeFS) { f.free = 6 * gib })
	if l := m.Sample().Level; l != LevelLow {
		t.Fatalf("level %s, want low", l)
	}
	// A closed 10GiB segment needs 30GiB+ to seal: seal_short beats low.
	f.set(func(f *fakeFS) { f.st.Pending = 10 * gib })
	if l := m.Sample().Level; l != LevelSealShort {
		t.Fatalf("level %s, want seal_short", l)
	}
	// Below the reserve: flood, whatever else holds.
	f.set(func(f *fakeFS) { f.free = gib / 2 })
	s := m.Sample()
	if s.Level != LevelFlood || m.HealthReason() == "" || m.Refusal("ingest") == nil {
		t.Fatalf("level %s, reason %q", s.Level, m.HealthReason())
	}
	// Hysteresis: back above F but under F + 512MiB stays at flood.
	f.set(func(f *fakeFS) { f.free = gib + 256<<20; f.st.Pending = 0 })
	if l := m.Sample().Level; l != LevelFlood {
		t.Fatalf("level %s just above F, want flood", l)
	}
	freed := 0
	m.OnSpaceFreed(func() { freed++ })
	f.set(func(f *fakeFS) { f.free = 50 * gib })
	if l := m.Sample().Level; l != LevelOK || freed != 1 {
		t.Fatalf("level %s, freed %d after release", l, freed)
	}
	// Deferred recovery holds flood with plenty free.
	f.set(func(f *fakeFS) { f.st.Deferred = 1 })
	if l := m.Sample().Level; l != LevelFlood || m.HealthReason() != "recovery deferred: disk full" {
		t.Fatalf("level %s, reason %q with a deferred action", l, m.HealthReason())
	}
}

// A seal-sized drop in free space with steady ingest neither raises the
// reserve nor reaches flood.
func TestMonitor_SealDropDoesNotRaiseReserve(t *testing.T) {
	m, f := newFake(t, 40*gib, Terms{ExpectedGrowth: 1e6})
	f0 := m.Sample().Reserve
	for i := 0; i < 20; i++ {
		f.set(func(f *fakeFS) {
			f.now = f.now.Add(5 * time.Second)
			f.free -= gib // the seal's spill
			f.st.Files = map[string]int64{"cur": int64(i) * 5e6}
		})
		s := m.Sample()
		if s.Reserve != f0 || s.Level == LevelFlood {
			t.Fatalf("step %d: reserve %d (was %d), level %s", i, s.Reserve, f0, s.Level)
		}
	}
}

func TestMonitor_ObservedRate(t *testing.T) {
	m, f := newFake(t, 500*gib, Terms{ExpectedGrowth: 1e6})
	step := func(files map[string]int64) Snapshot {
		f.set(func(f *fakeFS) { f.now = f.now.Add(5 * time.Second); f.st.Files = files })
		return m.Sample()
	}
	step(map[string]int64{"a": 0})
	var s Snapshot
	for i := 1; i <= 12; i++ {
		s = step(map[string]int64{"a": int64(i) * 500e6}) // 100MB/s
	}
	if s.Rate < 99e6 || s.Rate > 101e6 || s.ReserveSource != "observed" {
		t.Fatalf("rate %.0f (%s), want 100MB/s observed", s.Rate, s.ReserveSource)
	}
	peak := s.Reserve
	// A checkpoint: the WAL shrinks into the file, the total drops.
	s = step(map[string]int64{"a": 4000e6})
	// The segment leaves; a new one starts at 0. Nothing is counted.
	s = step(map[string]int64{"b": 0})
	if s.Rate < 99e6 {
		t.Fatalf("peak not held: %.0f", s.Rate)
	}
	// A pause in ingest keeps the peak for the window.
	for i := 0; i < 20; i++ {
		s = step(map[string]int64{"b": 0})
	}
	if s.Reserve != peak {
		t.Fatalf("reserve %d after a pause, want the held %d", s.Reserve, peak)
	}
	f.set(func(f *fakeFS) { f.now = f.now.Add(time.Hour) })
	s = m.Sample()
	if s.Rate != 0 || s.ReserveSource != "derived" {
		t.Fatalf("after the window: rate %.0f %s", s.Rate, s.ReserveSource)
	}
}

// Ingest that starts and stops around the reserve does not flap: the
// reserve never shrinks during flood.
func TestMonitor_FloodReserveNeverShrinks(t *testing.T) {
	m, f := newFake(t, 30*gib, Terms{ExpectedGrowth: 1e6})
	var s Snapshot
	files := int64(0)
	for i := 0; i < 13; i++ {
		files += 2e9 // 400MB/s: F about 24GB
		f.set(func(f *fakeFS) {
			f.now = f.now.Add(5 * time.Second)
			f.st.Files = map[string]int64{"a": files}
			f.free = 30*gib - files
		})
		s = m.Sample()
	}
	if s.Level != LevelFlood {
		t.Fatalf("level %s, free %d, reserve %d", s.Level, s.Free, s.Reserve)
	}
	fl := s.Reserve
	for i := 0; i < 30; i++ {
		f.set(func(f *fakeFS) { f.now = f.now.Add(5 * time.Minute); f.free += 100 << 20 })
		s = m.Sample()
		if s.Level == LevelFlood && s.Reserve < fl {
			t.Fatalf("reserve shrank at flood: %d < %d", s.Reserve, fl)
		}
	}
}

func TestMonitor_FastSamplingNearWatermark(t *testing.T) {
	m, f := newFake(t, 50*gib, Terms{ExpectedGrowth: 100e6})
	if d := m.nextInterval(); d != 5*time.Second {
		t.Fatalf("interval %s far from a watermark", d)
	}
	s := m.Sample()
	f.set(func(f *fakeFS) { f.free = s.Reserve + 500e6 })
	m.Sample()
	if d := m.nextInterval(); d != time.Second {
		t.Fatalf("interval %s within 10s of the reserve", d)
	}
}

// #411: a job's size can come from a manifest, and one near the largest
// number must not wrap around and fit.
func TestMonitor_JobFitsAnySize(t *testing.T) {
	m, _ := newFake(t, 50*gib, Terms{ExpectedGrowth: 1e6})
	defer m.HoldBytes(49 * gib)()
	for n, want := range map[int64]bool{math.MinInt64: false, 1 << 62: false, math.MaxInt64 - 1: false, math.MaxInt64: false} {
		if d := m.JobFits(n); d.OK != want {
			t.Errorf("%d bytes: %v", n, d.OK)
		}
	}
	defer m.HoldBytes(20 * gib)()
	if m.JobFits(math.MaxInt64).OK {
		t.Error("the largest size fits when more is reserved than free")
	}
}

func TestMonitor_Reservations(t *testing.T) {
	m, _ := newFake(t, 50*gib, Terms{ExpectedGrowth: 1e6})
	written := int64(0)
	need := int64(10 * gib)
	release := m.Hold(func() int64 { return need - written })
	if r := m.Reserved(); r != need {
		t.Fatalf("reserved %d", r)
	}
	written = 4 * gib
	if s := m.Sample(); s.Reserved != 6*gib {
		t.Fatalf("reserved %d after the seal wrote 4GiB", s.Reserved)
	}
	written = 20 * gib
	if r := m.Reserved(); r != 0 {
		t.Fatalf("reservation went negative: %d", r)
	}
	release()
	release()
	if r := m.Reserved(); r != 0 {
		t.Fatalf("reserved %d after release", r)
	}
}

func TestAdmit_ThresholdAndTickets(t *testing.T) {
	m, f := newFake(t, 30*gib, Terms{ExpectedGrowth: 1e6, SealSeconds: 10})
	// need_end is about 5.4GB (half the window left) + F 1GiB; 30GiB
	// free fits one 12GiB job at a time, not two.
	t1, err := m.Admit(12*gib, "rehydrate")
	if err != nil {
		t.Fatalf("first job: %v", err)
	}
	if _, err := m.Admit(12*gib, "rehydrate"); !IsDiskFull(err) || !strings.Contains(err.Error(), "rehydrate refused") {
		t.Fatalf("second job: %v", err)
	}
	t1.Release()
	t1.Release()
	if r := m.Reserved(); r != 0 {
		t.Fatalf("reserved %d after a released ticket", r)
	}
	// Bind after flood began: already cancelled with ErrDiskFull.
	t2, err := m.Admit(gib, "rehydrate")
	if err != nil {
		t.Fatal(err)
	}
	f.set(func(f *fakeFS) { f.free = gib / 2 })
	m.Sample()
	ctx, done := t2.Bind(context.Background())
	if !errors.Is(context.Cause(ctx), ErrDiskFull) {
		t.Fatalf("cause %v", context.Cause(ctx))
	}
	if !errors.Is(Cause(ctx, context.Canceled), ErrDiskFull) {
		t.Fatal("Cause did not report disk_full")
	}
	done()
	done()
	if r := m.Reserved(); r != 0 {
		t.Fatalf("reserved %d after done", r)
	}
	// A running job is cancelled on entering flood.
	f.set(func(f *fakeFS) { f.free = 50 * gib })
	m.Sample()
	t3, err := m.Admit(gib, "rehydrate")
	if err != nil {
		t.Fatal(err)
	}
	ctx3, done3 := t3.Bind(context.Background())
	defer done3()
	if ctx3.Err() != nil {
		t.Fatal("cancelled early")
	}
	f.set(func(f *fakeFS) { f.free = gib / 2 })
	m.Sample()
	if !errors.Is(context.Cause(ctx3), ErrDiskFull) {
		t.Fatalf("running job not cancelled: %v", context.Cause(ctx3))
	}
}

func TestAdmitUpload(t *testing.T) {
	m, f := newFake(t, 50*gib, Terms{ExpectedGrowth: 1e6})
	r := httptest.NewRequest("POST", "/api/import", strings.NewReader(strings.Repeat("x", 1<<20)))
	u, err := m.AdmitUpload(r)
	if err != nil {
		t.Fatal(err)
	}
	if m.Reserved() != 1<<20 {
		t.Fatalf("reserved %d; upload_tmp is on its own filesystem, so the upload counts once", m.Reserved())
	}
	buf := make([]byte, 1024)
	if _, err := r.Body.Read(buf); err != nil {
		t.Fatal(err)
	}
	f.set(func(f *fakeFS) { f.free = gib / 2 })
	m.Sample()
	_, err = io.ReadAll(r.Body)
	if !errors.Is(err, ErrDiskFull) || !u.IsDiskFull(errors.New("multipart: NextPart: some wrapped error")) {
		t.Fatalf("read at flood: %v", err)
	}
	u.Done()
	if m.Reserved() != 0 {
		t.Fatal("upload reservation leaked")
	}
	if _, err := m.AdmitUpload(httptest.NewRequest("POST", "/", strings.NewReader("x"))); !IsDiskFull(err) {
		t.Fatalf("upload at flood: %v", err)
	}
	w := m.Writer(io.Discard)
	if _, err := w.Write([]byte("x")); !errors.Is(err, ErrDiskFull) {
		t.Fatalf("write at flood: %v", err)
	}
}

func TestNilMonitor(t *testing.T) {
	var m *Monitor
	if m.Level() != LevelOK || m.HealthReason() != "" || m.Refusal("ingest") != nil {
		t.Fatal("nil monitor not ok")
	}
	tk, err := m.Admit(1<<50, "rehydrate")
	if err != nil {
		t.Fatal(err)
	}
	ctx, done := tk.Bind(context.Background())
	if ctx.Err() != nil {
		t.Fatal("nil ticket cancelled")
	}
	done()
	tk.Release()
	r := httptest.NewRequest("POST", "/", strings.NewReader("abc"))
	u, err := m.AdmitUpload(r)
	if err != nil {
		t.Fatal(err)
	}
	u.Done()
	if b, _ := io.ReadAll(r.Body); string(b) != "abc" {
		t.Fatal("body changed")
	}
	if _, err := m.Writer(io.Discard).Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if !m.SealFits(1<<50).OK || !m.JobFits(1<<50).OK || m.TempCap(1) != 0 {
		t.Fatal("nil monitor refused")
	}
	m.Hold(func() int64 { return 1 })()
	m.HoldBytes(1)()
	m.Sample()
	m.Wake()
	m.Run(context.Background())
}

func TestNew_Unsupported(t *testing.T) {
	m, err := New(Options{Dirs: []Dir{{"data", "/x"}}, Device: func(string) (uint64, error) { return 0, ErrUnsupported }})
	if m != nil || err != nil {
		t.Fatalf("New on an unsupported platform: %v %v", m, err)
	}
}

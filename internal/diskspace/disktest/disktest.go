// Package disktest builds a diskspace.Monitor over a fake filesystem,
// for tests of the packages that consult it (#144).
package disktest

import (
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/diskspace"
)

// GiB is a gibibyte.
const GiB = int64(1) << 30

// FS is the fake filesystem: one device for data and another for
// upload_tmp, both with the same free space.
type FS struct {
	mu   sync.Mutex
	free int64
	now  time.Time
	mon  *diskspace.Monitor
}

func (f *FS) clock() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Idle advances a NewWith clock by d, sampling every 5 seconds with no
// ingest.
func (f *FS) Idle(d time.Duration) {
	for end := f.clock().Add(d); f.clock().Before(end); {
		f.mu.Lock()
		f.now = f.now.Add(5 * time.Second)
		f.mu.Unlock()
		f.mon.Sample()
	}
}

// New returns a monitor whose reserve is a fixed 1GiB, over a 100GiB
// filesystem with free bytes free. Its terms have no window, so nothing
// is projected for an open window.
func New(t testing.TB, free int64) (*diskspace.Monitor, *FS) {
	t.Helper()
	return NewWith(t, free, diskspace.Terms{Explicit: GiB}, time.Time{})
}

// NewWith returns a monitor with terms over a 100GiB filesystem with
// free bytes free, on a fake clock starting at start (the real clock
// when start is zero), and no segments: an idle instance (#284).
func NewWith(t testing.TB, free int64, terms diskspace.Terms, start time.Time) (*diskspace.Monitor, *FS) {
	t.Helper()
	f := &FS{free: free, now: start}
	var now func() time.Time
	if !start.IsZero() {
		now = f.clock
	}
	m, err := diskspace.New(diskspace.Options{
		Dirs:  []diskspace.Dir{{Name: "data", Path: "/data"}, {Name: "upload_tmp", Path: "/tmp"}},
		Terms: terms,
		Now:   now,
		Measure: func(string) (diskspace.Usage, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			return diskspace.Usage{Free: f.free, Total: 100 * GiB}, nil
		},
		Device: func(p string) (uint64, error) {
			if p == "/tmp" {
				return 2, nil
			}
			return 1, nil
		},
	})
	if err != nil || m == nil {
		t.Fatalf("disktest: %v", err)
	}
	f.mon = m
	return m, f
}

// SetFree changes the free space and samples, so the level follows.
func (f *FS) SetFree(n int64) {
	f.mu.Lock()
	f.free = n
	f.mu.Unlock()
	f.mon.Sample()
}

// Flood takes free space below the reserve.
func (f *FS) Flood() { f.SetFree(GiB / 2) }

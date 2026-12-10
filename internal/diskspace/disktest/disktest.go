// Package disktest builds a diskspace.Monitor over a fake filesystem,
// for tests of the packages that consult it (#144).
package disktest

import (
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/diskspace"
)

// GiB is a gibibyte.
const GiB = int64(1) << 30

// FS is the fake filesystem: one device for data and another for
// upload_tmp, both with the same free space.
type FS struct {
	mu   sync.Mutex
	free int64
	mon  *diskspace.Monitor
}

// New returns a monitor whose reserve is a fixed 1GiB, over a 100GiB
// filesystem with free bytes free.
func New(t testing.TB, free int64) (*diskspace.Monitor, *FS) {
	t.Helper()
	f := &FS{free: free}
	m, err := diskspace.New(diskspace.Options{
		Dirs:  []diskspace.Dir{{Name: "data", Path: "/data"}, {Name: "upload_tmp", Path: "/tmp"}},
		Terms: diskspace.Terms{Explicit: GiB},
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

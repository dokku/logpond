//go:build !(linux || darwin)

package datadirlock

import (
	"context"
	"path/filepath"
)

// Lock holds nothing on this platform.
type Lock struct{}

// Acquire logs that this platform has no data directory lock and starts
// without it, as on a filesystem without file locks.
func Acquire(ctx context.Context, dir string, opts Options) (*Lock, error) {
	opts.defaults()
	opts.Logger.Warn("file locks are not supported on this platform; starting without the data directory lock, so nothing stops a second Logpond process from using it",
		"path", filepath.Join(dir, FileName))
	return &Lock{}, nil
}

// Release does nothing.
func (l *Lock) Release() error { return nil }

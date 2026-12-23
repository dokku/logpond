//go:build !linux || !cgo

package duckdb

// AllocatorConfDefaulted is always false here: the C constructor that
// sets AllocatorConfEnv runs only on Linux.
func AllocatorConfDefaulted() bool { return false }

// MmapThresholdDefaulted is always false here: the C constructor that
// fixes glibc's mmap threshold runs only on Linux.
func MmapThresholdDefaulted() bool { return false }

// ArenaMaxDefaulted is always false here: the C constructor that caps
// glibc's arenas runs only on Linux.
func ArenaMaxDefaulted() bool { return false }

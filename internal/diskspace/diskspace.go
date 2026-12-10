// Package diskspace keeps Logpond off a full disk (#144). It measures
// the free space of the filesystems Logpond writes to, derives the
// reserve ingest stops at, and decides whether a seal, a rehydrate or
// an import fits. Every exported helper is safe on a nil *Monitor and
// on one whose checks are off (an unsupported platform): it admits,
// reserves nothing and reads the level as ok.
package diskspace

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
)

// Usage is one filesystem's space, in bytes. Free is what the process
// may use (Bavail), which leaves out ext4's root reserve.
type Usage struct {
	Free  int64
	Total int64
}

// ErrUnsupported is what Measure returns where free space cannot be
// read; the checks are then off.
var ErrUnsupported = errors.New("free disk space cannot be measured on this platform")

// ErrDiskFull is the cause a running rehydrate or import is cancelled
// with, and what a level-checking reader or writer returns, once the
// level reaches flood.
var ErrDiskFull = errors.New("disk_full")

// ErrSegmentUnavailable is what the segment manager returns for an open
// segment that cannot be read until free space lets it reopen; queries
// skip it and report it.
var ErrSegmentUnavailable = errors.New("segment unavailable while the disk is full")

// Measure reads the filesystem holding path.
func Measure(path string) (Usage, error) { return statfs(path) }

// Device identifies the filesystem holding path (st_dev), for grouping
// directories. statfs's f_fsid is zero on some Linux filesystems.
func Device(path string) (uint64, error) { return device(path) }

// Level is how close the disk is to full; the most severe condition
// that holds wins.
type Level int32

const (
	// LevelOK: nothing to do.
	LevelOK Level = iota
	// LevelLow: the open window's projected seal would not fit; a
	// warning.
	LevelLow
	// LevelSealShort: a closed segment's seal does not fit; it is
	// delayed.
	LevelSealShort
	// LevelFlood: free space is below the reserve, or recovery has
	// deferred actions. Ingest, rehydrate and import are refused.
	LevelFlood
)

func (l Level) String() string {
	switch l {
	case LevelLow:
		return "low"
	case LevelSealShort:
		return "seal_short"
	case LevelFlood:
		return "flood"
	default:
		return "ok"
	}
}

// RefusedError is a refusal at the disk check. It matches ErrDiskFull.
type RefusedError struct {
	// Free is the free space and Reserved the reserve, F.
	Free, Reserved int64
	// What was refused: "ingest", "import", "rehydrate".
	What string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("disk is nearly full (%d bytes free, %d reserved); %s refused", e.Free, e.Reserved, e.What)
}

// Is makes errors.Is(err, ErrDiskFull) hold.
func (e *RefusedError) Is(target error) bool { return target == ErrDiskFull }

// IsFull reports whether err is a write that failed for lack of disk
// space: ENOSPC and EFBIG, DuckDB's messages for them (its errors do
// not wrap syscall errors) and for a spill past max_temp_directory_size,
// and SQLite's SQLITE_FULL.
func IsFull(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EFBIG) || errors.Is(err, ErrDiskFull) {
		return true
	}
	var coder interface{ Code() int }
	if errors.As(err, &coder) && coder.Code()&0xff == sqliteFull {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, s := range fullMessages {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

const sqliteFull = 13

var fullMessages = []string{
	"no space left on device",
	"file too large",
	"max_temp_directory_size",
	"database or disk is full",
	"disk quota exceeded",
}

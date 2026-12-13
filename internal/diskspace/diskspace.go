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

	"github.com/dokku/logpond/internal/limits"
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

// RefusalKind is why a request was refused at the disk check.
type RefusalKind int

const (
	// RefusedFlood: the level is flood.
	RefusedFlood RefusalKind = iota
	// RefusedFit: the job does not fit beside the reserve and the next
	// seal's need (#284).
	RefusedFit
	// RefusedTempDir: an import's upload does not fit in the system
	// temp folder, on its own filesystem.
	RefusedTempDir
)

// RefusedError is a refusal at the disk check. It matches ErrDiskFull.
type RefusedError struct {
	Kind RefusalKind
	// What was refused: "ingest", "import", "rehydrate".
	What string
	// Free is the free space of the filesystem checked, Held the bytes
	// held for running jobs and seals, and Reserve the reserve, F.
	Free, Held, Reserve int64
	// Need is the job's bytes; Upload, when set, is an import's upload
	// size, counted twice in Need since it is buffered on the data disk.
	Need, Upload int64
	// SealNeed is the seal need the job was checked against, beyond F,
	// and Seal what it is for (see Snapshot.Seal).
	SealNeed int64
	Seal     string
	// Release is flood's release threshold and Deferred the deferred
	// recovery actions, for a refusal at flood.
	Release  int64
	Deferred int
}

func (e *RefusedError) Error() string {
	switch e.Kind {
	case RefusedTempDir:
		return fmt.Sprintf("not enough free disk in the system temp folder for this %s: it needs %s but %s is free there, short by %s; %s refused",
			e.What, FormatBytes(e.Need), FormatBytes(e.Free), FormatBytes(e.Need-e.Free), e.What)
	case RefusedFit:
		var b strings.Builder
		fmt.Fprintf(&b, "not enough free disk for this %s: it needs %s", e.What, FormatBytes(e.Need))
		if e.Upload > 0 {
			fmt.Fprintf(&b, " (twice the %s upload, which is buffered on the data disk before it is copied)", FormatBytes(e.Upload))
		}
		fmt.Fprintf(&b, ", and %s must stay free for the reserve", FormatBytes(e.Reserve))
		if e.SealNeed > 0 {
			fmt.Fprintf(&b, " plus %s for %s", FormatBytes(e.SealNeed), e.Seal)
		}
		fmt.Fprintf(&b, ", but %s is free", FormatBytes(e.Free))
		if e.Held > 0 {
			fmt.Fprintf(&b, " and %s of it is held by running jobs", FormatBytes(e.Held))
		}
		short := e.Need + e.Reserve + e.SealNeed - (e.Free - e.Held)
		fmt.Fprintf(&b, ", short by %s; %s refused", FormatBytes(max(short, 1)), e.What)
		return b.String()
	}
	switch {
	case e.Deferred > 0:
		return fmt.Sprintf("disk is nearly full: recovery has writes waiting for free space; %s refused", e.What)
	case e.Free < e.Reserve:
		return fmt.Sprintf("disk is nearly full: %s free, below the %s reserve; %s refused", FormatBytes(e.Free), FormatBytes(e.Reserve), e.What)
	case e.Free >= e.Release:
		// FloodText for a job stopped at flood, read once flood ended.
		return fmt.Sprintf("disk is nearly full: free space reached the %s reserve during this %s (%s free now); %s refused",
			FormatBytes(e.Reserve), e.What, FormatBytes(e.Free), e.What)
	default:
		return fmt.Sprintf("disk is nearly full: %s free, not yet back above the %s it must reach after falling below the %s reserve; %s refused",
			FormatBytes(e.Free), FormatBytes(e.Release), FormatBytes(e.Reserve), e.What)
	}
}

// FormatBytes formats a size for the refusal messages: GiB or MiB to a
// tenth, KiB or bytes below a MiB.
func FormatBytes(n int64) string {
	const kib, mib = int64(1) << 10, int64(1) << 20
	switch {
	case n >= mib:
		return limits.FormatBytes(n)
	case n >= kib:
		return fmt.Sprintf("%dKiB", (n+kib-1)/kib)
	default:
		return fmt.Sprintf("%dB", n)
	}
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

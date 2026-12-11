//go:build linux || darwin

package datadirlock

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

// flock is unix.Flock; tests replace it.
var flock = unix.Flock

// Lock is a held data directory lock. A Lock from a filesystem without
// file locks holds nothing. Keep it reachable until Release: a collected
// *os.File closes its descriptor, which drops the lock.
type Lock struct {
	f      *os.File
	path   string
	logger *slog.Logger
}

// Acquire takes the data directory lock, waiting while another process
// holds it, until ctx ends. On a filesystem that does not support file
// locks it logs a warning and returns a Lock that holds nothing.
func Acquire(ctx context.Context, dir string, opts Options) (*Lock, error) {
	opts.defaults()
	path := filepath.Join(dir, FileName)
	logger := opts.Logger
	start := time.Now()
	var lastLog time.Time

	// The file is opened once and kept while waiting, so a waiter that
	// gets the lock checks it is still the file at path. os.OpenFile sets
	// O_CLOEXEC, so script and alert children never inherit the lock.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("opening the data directory lock: %w", err)
	}
	for {
		err := tryLock(f)
		switch {
		case err == nil:
			same, serr := samePath(f, path)
			if serr != nil {
				_ = f.Close()
				return nil, fmt.Errorf("checking the data directory lock: %w", serr)
			}
			if !same {
				// The file was removed or replaced while we waited on the
				// old one; lock the one at path instead.
				_ = f.Close()
				if f, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644); err != nil {
					return nil, fmt.Errorf("opening the data directory lock: %w", err)
				}
				continue
			}
			if err := writeHolder(f, opts.Version, start); err != nil {
				logger.Warn("writing the data directory lock's holder failed", "path", path, "err", err)
			}
			if lastLog.IsZero() {
				logger.Info("data directory lock taken", "path", path)
			} else {
				logger.Info("data directory lock taken", "path", path, "waited", time.Since(start).Round(time.Millisecond).String())
			}
			return &Lock{f: f, path: path, logger: logger}, nil
		case errors.Is(err, unix.EWOULDBLOCK):
			if lastLog.IsZero() || time.Since(lastLog) >= opts.Repeat {
				attrs := append([]any{"path", path}, holderAttrs(readHolder(f))...)
				if lastLog.IsZero() {
					logger.Warn("waiting for the data directory lock; another Logpond process is using it", attrs...)
				} else {
					attrs = append(attrs, "waited", time.Since(start).Round(time.Second).String(),
						"hint", "if this persists, check that only one Logpond process uses this data directory (on Dokku, scale web to 1)")
					logger.Warn("still waiting for the data directory lock", attrs...)
				}
				lastLog = time.Now()
			}
			select {
			case <-ctx.Done():
				_ = f.Close()
				return nil, ctx.Err()
			case <-time.After(opts.Poll):
			}
		case unsupported(err):
			_ = f.Close()
			logger.Warn("the data directory's filesystem does not support file locks; starting without the data directory lock, so nothing stops a second Logpond process from using it",
				"path", path, "err", err)
			return &Lock{path: path, logger: logger}, nil
		default:
			_ = f.Close()
			return nil, fmt.Errorf("locking the data directory: %w", err)
		}
	}
}

// tryLock takes the lock without blocking, retrying a call interrupted
// by a signal (the Go runtime preempts with SIGURG).
func tryLock(f *os.File) error {
	for {
		err := flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// unsupported reports a flock error that means the filesystem has no
// file locks (NFS without lockd, some FUSE filesystems).
func unsupported(err error) bool {
	return errors.Is(err, unix.ENOLCK) || errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL)
}

// samePath reports whether f is still the file at path. A missing file
// counts as replaced.
func samePath(f *os.File, path string) (bool, error) {
	var fs, ps unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &fs); err != nil {
		return false, err
	}
	if err := unix.Stat(path, &ps); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return false, nil
		}
		return false, err
	}
	return fs.Dev == ps.Dev && fs.Ino == ps.Ino, nil
}

// writeHolder replaces the file's contents with the holder's line,
// through the descriptor that holds the lock: on NFS, closing any other
// descriptor for the file would drop the emulated lock.
func writeHolder(f *os.File, version string, started time.Time) error {
	host, _ := os.Hostname()
	b, err := json.Marshal(holder{PID: os.Getpid(), Host: host, Started: started.UTC(), Version: version})
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.WriteAt(b, 0); err != nil {
		return err
	}
	return f.Sync()
}

func readHolder(f *os.File) []byte {
	b := make([]byte, 4096)
	n, err := f.ReadAt(b, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil
	}
	return b[:n]
}

// Release unlocks and closes the file, which stays in place. It is safe
// on a nil Lock and to call twice.
func (l *Lock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	l.logger.Info("releasing the data directory lock", "path", l.path)
	uerr := flock(int(f.Fd()), unix.LOCK_UN)
	return errors.Join(uerr, f.Close())
}

//go:build linux || darwin

package datadirlock

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// TestMain lets a test run this binary as a child that takes the lock on
// DATADIRLOCK_CHILD_DIR and holds it until killed.
func TestMain(m *testing.M) {
	if dir := os.Getenv("DATADIRLOCK_CHILD_DIR"); dir != "" {
		l, err := Acquire(context.Background(), dir, Options{})
		if err != nil {
			fmt.Println("error", err)
			os.Exit(1)
		}
		fmt.Println("locked")
		// Keep l reachable: a collected *os.File closes its descriptor,
		// which would drop the lock.
		for {
			time.Sleep(time.Hour)
			runtime.KeepAlive(l)
		}
	}
	os.Exit(m.Run())
}

// logBuf is a concurrency-safe log sink.
type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func newLogger() (*slog.Logger, *logBuf) {
	b := &logBuf{}
	return slog.New(slog.NewJSONHandler(b, nil)), b
}

func waitLogged(t *testing.T, b *logBuf, s string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(b.String(), s) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no log line containing %q:\n%s", s, b.String())
}

type result struct {
	l   *Lock
	err error
}

func acquireAsync(ctx context.Context, dir string, opts Options) chan result {
	ch := make(chan result, 1)
	go func() {
		l, err := Acquire(ctx, dir, opts)
		ch <- result{l, err}
	}()
	return ch
}

func devIno(t *testing.T, fd int, path string) (bool, [2]uint64, [2]uint64) {
	t.Helper()
	var fs, ps unix.Stat_t
	if err := unix.Fstat(fd, &fs); err != nil {
		t.Fatal(err)
	}
	if err := unix.Stat(path, &ps); err != nil {
		t.Fatal(err)
	}
	a := [2]uint64{uint64(fs.Dev), uint64(fs.Ino)}
	b := [2]uint64{uint64(ps.Dev), uint64(ps.Ino)}
	return a == b, a, b
}

func TestAcquire_SecondWaitsUntilRelease(t *testing.T) {
	dir := t.TempDir()
	a, err := Acquire(context.Background(), dir, Options{Version: "1.2.3"})
	if err != nil {
		t.Fatal(err)
	}
	logger, logs := newLogger()
	ch := acquireAsync(context.Background(), dir, Options{Logger: logger, Poll: 10 * time.Millisecond})
	waitLogged(t, logs, "waiting for the data directory lock")
	select {
	case r := <-ch:
		t.Fatalf("second Acquire returned while the first held the lock: %v", r.err)
	case <-time.After(100 * time.Millisecond):
	}
	if !strings.Contains(logs.String(), fmt.Sprintf(`"holder_pid":%d`, os.Getpid())) ||
		!strings.Contains(logs.String(), `"holder_version":"1.2.3"`) {
		t.Fatalf("waiting line does not name the holder:\n%s", logs.String())
	}
	if err := a.Release(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatal(r.err)
		}
		t.Cleanup(func() { _ = r.l.Release() })
	case <-time.After(time.Second):
		t.Fatal("second Acquire did not take the lock after the release")
	}
	waitLogged(t, logs, `"waited"`)
}

func TestAcquire_ContextEndsWait(t *testing.T) {
	dir := t.TempDir()
	a, err := Acquire(context.Background(), dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Release() }()
	ctx, cancel := context.WithCancel(context.Background())
	ch := acquireAsync(ctx, dir, Options{Poll: 10 * time.Millisecond})
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case r := <-ch:
		if !errors.Is(r.err, context.Canceled) || r.l != nil {
			t.Fatalf("got %v, %v; want context.Canceled", r.l, r.err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel did not end the wait")
	}
}

func TestRelease_KeepsFileAndHolderLine(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, FileName)
	l, err := Acquire(context.Background(), dir, Options{Version: "v9"})
	if err != nil {
		t.Fatal(err)
	}
	var before unix.Stat_t
	if err := unix.Stat(path, &before); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var h holder
	if err := json.Unmarshal(b, &h); err != nil {
		t.Fatalf("holder line %q: %v", b, err)
	}
	if h.PID != os.Getpid() || h.Version != "v9" || h.LockedAt.IsZero() {
		t.Fatalf("holder = %+v", h)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if err := l.Release(); err != nil {
		t.Fatalf("second Release: %v", err)
	}
	var after unix.Stat_t
	if err := unix.Stat(path, &after); err != nil {
		t.Fatalf("lock file removed at release: %v", err)
	}
	if before.Ino != after.Ino {
		t.Fatal("lock file replaced at release")
	}
}

// The descriptor must not leak into children (archive scripts, alert
// commands), which would hold the lock after Logpond exits.
func TestAcquire_CloseOnExec(t *testing.T) {
	l, err := Acquire(context.Background(), t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Release() }()
	flags, err := unix.FcntlInt(l.f.Fd(), unix.F_GETFD, 0)
	if err != nil {
		t.Fatal(err)
	}
	if flags&unix.FD_CLOEXEC == 0 {
		t.Fatal("lock descriptor lacks FD_CLOEXEC")
	}
}

// A waiter blocked on the old file, when the file is replaced or removed
// before the holder releases, must end up holding the file at the path.
func TestAcquire_FileReplacedWhileWaiting(t *testing.T) {
	for _, recreate := range []bool{true, false} {
		t.Run(fmt.Sprintf("recreate=%v", recreate), func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, FileName)
			a, err := Acquire(context.Background(), dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			logger, logs := newLogger()
			ch := acquireAsync(context.Background(), dir, Options{Logger: logger, Poll: 10 * time.Millisecond})
			waitLogged(t, logs, "waiting for the data directory lock")
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if recreate {
				if err := os.WriteFile(path, nil, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.Release(); err != nil {
				t.Fatal(err)
			}
			var r result
			select {
			case r = <-ch:
			case <-time.After(2 * time.Second):
				t.Fatal("waiter did not take the lock")
			}
			if r.err != nil {
				t.Fatal(r.err)
			}
			defer func() { _ = r.l.Release() }()
			if same, fd, p := devIno(t, int(r.l.f.Fd()), path); !same {
				t.Fatalf("waiter holds (dev, ino) %v, the path is %v", fd, p)
			}
			// And the lock it holds is the one at path.
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			if _, err := Acquire(ctx, dir, Options{Poll: 10 * time.Millisecond}); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("third Acquire: %v; want it to wait", err)
			}
		})
	}
}

// A holder killed with SIGKILL leaves no stale lock.
func TestAcquire_KilledHolderReleases(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), "DATADIRLOCK_CHILD_DIR="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "locked" {
		_ = cmd.Process.Kill()
		t.Fatalf("child: %q, %v", line, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := Acquire(ctx, dir, Options{Poll: 10 * time.Millisecond}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire while the child holds the lock: %v; want it to wait", err)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	l, err := Acquire(ctx2, dir, Options{Poll: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("Acquire after the holder was killed: %v", err)
	}
	_ = l.Release()
}

func withFlock(t *testing.T, fn func(fd, how int) error) {
	t.Helper()
	old := flock
	flock = fn
	t.Cleanup(func() { flock = old })
}

func TestAcquire_UnsupportedFilesystemStartsWithoutLock(t *testing.T) {
	for _, errno := range []unix.Errno{unix.ENOLCK, unix.EOPNOTSUPP, unix.ENOTSUP, unix.ENOSYS, unix.EINVAL} {
		t.Run(errno.Error(), func(t *testing.T) {
			withFlock(t, func(int, int) error { return errno })
			logger, logs := newLogger()
			l, err := Acquire(context.Background(), t.TempDir(), Options{Logger: logger})
			if err != nil || l == nil {
				t.Fatalf("Acquire: %v, %v; want a lock that holds nothing", l, err)
			}
			if l.f != nil {
				t.Fatal("lock holds a file")
			}
			if err := l.Release(); err != nil {
				t.Fatal(err)
			}
			out := logs.String()
			if !strings.Contains(out, "does not support file locks") || !strings.Contains(out, errno.Error()) {
				t.Fatalf("no warning naming the problem:\n%s", out)
			}
		})
	}
}

func TestAcquire_OtherErrorsStopTheStart(t *testing.T) {
	withFlock(t, func(int, int) error { return unix.EIO })
	if _, err := Acquire(context.Background(), t.TempDir(), Options{}); !errors.Is(err, unix.EIO) {
		t.Fatalf("Acquire: %v; want EIO", err)
	}
}

func TestAcquire_UnwritableDirectoryStopsTheStart(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	if _, err := Acquire(context.Background(), dir, Options{}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("Acquire: %v; want a permission error", err)
	}
}

func TestAcquire_RetriesEINTR(t *testing.T) {
	calls := 0
	withFlock(t, func(fd, how int) error {
		calls++
		if calls <= 2 {
			return unix.EINTR
		}
		return unix.Flock(fd, how)
	})
	l, err := Acquire(context.Background(), t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if l.f == nil {
		t.Fatal("EINTR was taken as an unsupported filesystem")
	}
	_ = l.Release()
}

// A holder line that is not JSON is logged cut to 200 bytes, never
// splitting a UTF-8 character.
func TestHolderAttrs_TruncatesValidUTF8(t *testing.T) {
	line := strings.Repeat("a", 199) + "é" + strings.Repeat("b", 50)
	attrs := holderAttrs([]byte(line))
	got, ok := attrs[1].(string)
	if !ok || !utf8.ValidString(got) || got != strings.Repeat("a", 199) {
		t.Fatalf("holder attr = %q", attrs[1])
	}
}

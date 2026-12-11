package main

import (
	"bufio"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestMain lets a test start this test binary as a real Logpond process:
// with LOGPOND_TEST_RUN_MAIN set, it runs main() instead of the tests.
func TestMain(m *testing.M) {
	if os.Getenv("LOGPOND_TEST_RUN_MAIN") == "1" {
		os.Args = []string{"logpond"}
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// logpondProc is a Logpond process started from this test binary, with
// its log lines collected as they arrive.
type logpondProc struct {
	cmd  *exec.Cmd
	mu   sync.Mutex
	logs []string
	done chan struct{}
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port
}

func startLogpond(t *testing.T, dataDir string) *logpondProc {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(),
		"LOGPOND_TEST_RUN_MAIN=1",
		"LOGPOND_CONFIG="+filepath.Join(dataDir, "no-config.yaml"),
		"LOGPOND_DATA_DIR="+dataDir,
		"LOGPOND_LISTEN_ADDRESS=127.0.0.1",
		"LOGPOND_PORT="+strconv.Itoa(freePort(t)),
	)
	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = pw
	p := &logpondProc{cmd: cmd, done: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			p.mu.Lock()
			p.logs = append(p.logs, sc.Text())
			p.mu.Unlock()
		}
	}()
	go func() {
		_ = cmd.Wait()
		_ = pw.Close()
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-p.done
	})
	return p
}

// logged reports whether a log line containing s has arrived.
func (p *logpondProc) logged(s string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.logs {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}

func (p *logpondProc) waitFor(t *testing.T, s string, d time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if p.logged(s) {
			return true
		}
		select {
		case <-p.done:
			return p.logged(s)
		case <-time.After(50 * time.Millisecond):
		}
	}
	return false
}

func (p *logpondProc) dump() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Join(p.logs, "\n")
}

// TestDataDirLock_SecondProcessWaits guards #234: a second Logpond on the
// same data directory must not recover segments, replay the journal or
// serve while the first one runs, and must go ahead once it stops.
func TestDataDirLock_SecondProcessWaits(t *testing.T) {
	if testing.Short() {
		t.Skip("starts two Logpond processes")
	}
	dir := t.TempDir()

	a := startLogpond(t, dir)
	if !a.waitFor(t, "http server listening", 60*time.Second) {
		t.Fatalf("first process did not start:\n%s", a.dump())
	}

	b := startLogpond(t, dir)
	if b.waitFor(t, "segment recovery complete", 5*time.Second) {
		t.Fatalf("second process recovered segments while the first held the data directory:\n%s", b.dump())
	}

	if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-a.done:
	case <-time.After(60 * time.Second):
		t.Fatalf("first process did not stop:\n%s", a.dump())
	}
	if !b.waitFor(t, "http server listening", 60*time.Second) {
		t.Fatalf("second process did not start after the first stopped:\n%s", b.dump())
	}
}

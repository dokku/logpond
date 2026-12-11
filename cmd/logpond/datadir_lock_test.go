package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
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
	cmd     *exec.Cmd
	port    int
	mu      sync.Mutex
	logs    []string
	done    chan struct{}
	exitErr error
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

// startLogpond starts Logpond on dataDir and port, with every LOGPOND_*
// variable of the test's environment removed.
func startLogpond(t *testing.T, dataDir string, port int) *logpondProc {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "LOGPOND_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env,
		"LOGPOND_TEST_RUN_MAIN=1",
		"LOGPOND_CONFIG="+filepath.Join(dataDir, "no-config.yaml"),
		"LOGPOND_DATA_DIR="+dataDir,
		"LOGPOND_LISTEN_ADDRESS=127.0.0.1",
		"LOGPOND_PORT="+strconv.Itoa(port),
	)
	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = pw
	p := &logpondProc{cmd: cmd, port: port, done: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			p.mu.Lock()
			p.logs = append(p.logs, sc.Text())
			p.mu.Unlock()
		}
	}()
	// done closes only once every line the process wrote is in logs.
	go func() {
		p.exitErr = cmd.Wait()
		_ = pw.Close()
		<-scanDone
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-p.done
	})
	return p
}

// line returns the first log line containing s.
func (p *logpondProc) line(s string) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.logs {
		if strings.Contains(l, s) {
			return l, true
		}
	}
	return "", false
}

func (p *logpondProc) logged(s string) bool {
	_, ok := p.line(s)
	return ok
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
		case <-time.After(20 * time.Millisecond):
		}
	}
	return false
}

func (p *logpondProc) stop(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	case <-time.After(60 * time.Second):
		t.Fatalf("process did not stop:\n%s", p.dump())
	}
}

func (p *logpondProc) dump() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Join(p.logs, "\n")
}

// logTime is the time field of a JSON log line.
func logTime(t *testing.T, line string) time.Time {
	t.Helper()
	var v struct {
		Time time.Time `json:"time"`
	}
	if err := json.Unmarshal([]byte(line), &v); err != nil {
		t.Fatalf("log line %q: %v", line, err)
	}
	return v.Time
}

func (p *logpondProc) url(path string) string {
	return fmt.Sprintf("http://127.0.0.1:%d%s", p.port, path)
}

// TestDataDirLock_SecondProcessWaits guards #234: a second Logpond on the
// same data directory must not open the catalog, recover segments or
// serve while the first one runs, and must go ahead once it has stopped,
// with everything the first one stored.
func TestDataDirLock_SecondProcessWaits(t *testing.T) {
	if testing.Short() {
		t.Skip("starts two Logpond processes")
	}
	dir := t.TempDir()
	port := freePort(t)

	a := startLogpond(t, dir, port)
	if !a.waitFor(t, "http server listening", 60*time.Second) {
		t.Fatalf("first process did not start:\n%s", a.dump())
	}
	now := time.Now().UTC()
	var body strings.Builder
	for i := range 20 {
		fmt.Fprintf(&body, `{"timestamp":%q,"message":"lock-%d"}`+"\n", now.Add(-time.Duration(i)*time.Second).Format(time.RFC3339Nano), i)
	}
	resp, err := http.Post(a.url("/ingest/default"), "application/x-ndjson", strings.NewReader(body.String()))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("ingest: %d", resp.StatusCode)
	}

	// B uses A's port, as a new Dokku container does: it can bind it only
	// once A has closed its listener.
	b := startLogpond(t, dir, port)
	if !b.waitFor(t, "waiting for the data directory lock", 10*time.Second) {
		t.Fatalf("second process did not wait for the lock:\n%s", b.dump())
	}
	if l, _ := b.line("waiting for the data directory lock"); !strings.Contains(l, fmt.Sprintf(`"holder_pid":%d`, a.cmd.Process.Pid)) {
		t.Fatalf("waiting line does not name the first process: %s", l)
	}
	time.Sleep(time.Second)
	for _, s := range []string{"catalog ready", "segment recovery complete", "http server listening"} {
		if b.logged(s) {
			t.Fatalf("second process logged %q while the first held the data directory:\n%s", s, b.dump())
		}
	}

	a.stop(t)
	if !b.waitFor(t, "http server listening", 60*time.Second) {
		t.Fatalf("second process did not start after the first stopped:\n%s", b.dump())
	}
	released, ok := a.line("releasing the data directory lock")
	if !ok {
		t.Fatalf("first process did not log its release:\n%s", a.dump())
	}
	taken, _ := b.line("data directory lock taken")
	if logTime(t, taken).Before(logTime(t, released)) {
		t.Fatalf("second process took the lock (%s) before the first released it (%s)", taken, released)
	}

	q := fmt.Sprintf(`{"time_range":{"from":%q,"to":%q},"q":""}`,
		now.Add(-time.Hour).Format(time.RFC3339), now.Add(time.Hour).Format(time.RFC3339))
	resp, err = http.Post(b.url("/api/query/count"), "application/json", strings.NewReader(q))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var got struct {
		Count int `json:"count"`
	}
	raw, _ := io.ReadAll(resp.Body)
	if err := json.Unmarshal(raw, &got); err != nil || got.Count != 20 {
		t.Fatalf("second process counts %s (%d), want the first one's 20 events", raw, resp.StatusCode)
	}
}

// TestDataDirLock_SigtermWhileWaiting: a process stopped while it waits
// exits 0 without touching the data directory, and the holder keeps
// serving.
func TestDataDirLock_SigtermWhileWaiting(t *testing.T) {
	if testing.Short() {
		t.Skip("starts two Logpond processes")
	}
	dir := t.TempDir()
	a := startLogpond(t, dir, freePort(t))
	if !a.waitFor(t, "http server listening", 60*time.Second) {
		t.Fatalf("first process did not start:\n%s", a.dump())
	}
	b := startLogpond(t, dir, freePort(t))
	if !b.waitFor(t, "waiting for the data directory lock", 10*time.Second) {
		t.Fatalf("second process did not wait for the lock:\n%s", b.dump())
	}
	if err := b.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-b.done:
	case <-time.After(3 * time.Second):
		t.Fatalf("waiting process did not stop on SIGTERM:\n%s", b.dump())
	}
	if b.exitErr != nil {
		t.Fatalf("waiting process exited with %v:\n%s", b.exitErr, b.dump())
	}
	if b.logged("catalog ready") || !b.logged("stopped while waiting for the data directory lock") {
		t.Fatalf("unexpected log:\n%s", b.dump())
	}
	resp, err := http.Get(a.url("/healthz"))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first process /healthz: %d", resp.StatusCode)
	}
}

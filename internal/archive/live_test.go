package archive

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// #207: the live backend holder and the invocation lock shared by every
// script backend.

type namedBackend struct {
	NoneBackend
	name string
}

func (n namedBackend) CapabilityDetail() CapabilityDetail { return CapabilityDetail{Backend: n.name} }

func TestLive_DelegatesToCurrent(t *testing.T) {
	a, b := namedBackend{name: "a"}, namedBackend{name: "b"}
	l := NewLive(a)
	if got := l.CapabilityDetail().Backend; got != "a" {
		t.Fatalf("backend = %q, want a", got)
	}
	l.Store(b)
	if got := l.CapabilityDetail().Backend; got != "b" {
		t.Fatalf("after Store, backend = %q, want b", got)
	}
	if _, err := l.Archive(context.Background(), SegmentRef{}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Archive err = %v, want the current backend's ErrUnsupported", err)
	}
	if got := Resolve(l); got != Backend(b) {
		t.Fatalf("Resolve(live) = %v, want b", got)
	}
	if got := Resolve(a); got != Backend(a) {
		t.Fatalf("Resolve(plain) = %v, want it unchanged", got)
	}
}

func TestLive_ConcurrentStoreAndCalls(t *testing.T) {
	l := NewLive(namedBackend{name: "a"})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				l.Store(namedBackend{name: "b"})
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = l.Capabilities()
				_ = Resolve(l).CapabilityDetail()
			}
		}()
	}
	wg.Wait()
}

func TestInvocationLock(t *testing.T) {
	l := NewInvocationLock()
	if err := l.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- l.Acquire(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled waiter did not stop waiting")
	}

	l.Release()
	done, cancelDone := context.WithCancel(context.Background())
	cancelDone()
	for i := 0; i < 50; i++ {
		if err := l.Acquire(done); err == nil {
			t.Fatal("a done context took a free lock")
		}
	}
	if err := l.Acquire(context.Background()); err != nil {
		t.Fatalf("lock not reusable: %v", err)
	}
	l.Release()

	defer func() {
		if recover() == nil {
			t.Fatal("Release of an unheld lock did not panic")
		}
	}()
	l.Release()
}

// lockScript writes a script that logs "<mode> start|end <probe>" to
// LOCK_LOG and, when GATE is set, waits for that file before ending.
// Its retrieve --probe exits 64.
func lockScript(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "lock.sh")
	body := `#!/usr/bin/env bash
mode="$1"; shift
probe=0
for a in "$@"; do if [ "$a" = "--probe" ]; then probe=1; fi; done
echo "$mode start $probe" >> "$LOCK_LOG"
if [ -n "${GATE:-}" ]; then
  while [ ! -f "$GATE" ]; do sleep 0.02; done
fi
echo "$mode end $probe" >> "$LOCK_LOG"
if [ "$probe" = 1 ] && [ "$mode" = retrieve ]; then exit 64; fi
exit 0
`
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

func waitForLines(t *testing.T, path string, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(readLines(t, path)) < n {
		if time.Now().After(deadline) {
			t.Fatalf("log has %v, want %d lines", readLines(t, path), n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestScript_SharedLockSerializesBackends(t *testing.T) {
	dir := t.TempDir()
	script := lockScript(t, dir)
	logA, logB := filepath.Join(dir, "a.log"), filepath.Join(dir, "b.log")
	gate := filepath.Join(dir, "gate")
	lock := NewInvocationLock()
	a := newBackend(t, script, ScriptOptions{InvocationLock: lock, Env: map[string]string{"LOCK_LOG": logA, "GATE": gate}})
	b := newBackend(t, script, ScriptOptions{InvocationLock: lock, Env: map[string]string{"LOCK_LOG": logB}})
	pa, shaA := writeFakeParquet(t, dir, "seg-a", "a")
	pb, shaB := writeFakeParquet(t, dir, "seg-b", "b")

	errc := make(chan error, 2)
	go func() { _, err := a.Archive(context.Background(), segRef("seg-a", pa, shaA)); errc <- err }()
	waitForLines(t, logA, 1)
	go func() { _, err := b.Archive(context.Background(), segRef("seg-b", pb, shaB)); errc <- err }()
	go func() { errc <- b.Probe(context.Background()) }()
	time.Sleep(200 * time.Millisecond)
	if got := readLines(t, logB); got != nil {
		t.Fatalf("second backend ran %v while the first held the shared lock", got)
	}
	if err := os.WriteFile(gate, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	// Archive plus three probe modes ran on b, each start followed by
	// its own end.
	lines := readLines(t, logB)
	if len(lines) != 8 {
		t.Fatalf("b log = %v, want 4 invocations", lines)
	}
	for i := 0; i < len(lines); i += 2 {
		if !strings.Contains(lines[i], "start") || !strings.Contains(lines[i+1], "end") {
			t.Fatalf("b invocations interleaved: %v", lines)
		}
	}
}

func TestScript_SeparateLocksRunIndependently(t *testing.T) {
	dir := t.TempDir()
	script := lockScript(t, dir)
	logA, logB := filepath.Join(dir, "a.log"), filepath.Join(dir, "b.log")
	gate := filepath.Join(dir, "gate")
	a := newBackend(t, script, ScriptOptions{Env: map[string]string{"LOCK_LOG": logA, "GATE": gate}})
	b := newBackend(t, script, ScriptOptions{Env: map[string]string{"LOCK_LOG": logB}})
	pa, shaA := writeFakeParquet(t, dir, "seg-a", "a")
	pb, shaB := writeFakeParquet(t, dir, "seg-b", "b")
	errc := make(chan error, 1)
	go func() { _, err := a.Archive(context.Background(), segRef("seg-a", pa, shaA)); errc <- err }()
	waitForLines(t, logA, 1)
	if _, err := b.Archive(context.Background(), segRef("seg-b", pb, shaB)); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(gate, nil, 0o644)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// holdLock runs an Archive on a backend sharing lock that blocks until
// the returned release func is called.
func holdLock(t *testing.T, dir, script string, lock *InvocationLock) (release func(), done <-chan error) {
	t.Helper()
	logH := filepath.Join(dir, "holder.log")
	gate := filepath.Join(dir, "holder.gate")
	h := newBackend(t, script, ScriptOptions{InvocationLock: lock, Env: map[string]string{"LOCK_LOG": logH, "GATE": gate}})
	p, sha := writeFakeParquet(t, dir, "seg-h", "h")
	errc := make(chan error, 1)
	go func() { _, err := h.Archive(context.Background(), segRef("seg-h", p, sha)); errc <- err }()
	waitForLines(t, logH, 1)
	release = func() { _ = os.WriteFile(gate, nil, 0o644) }
	t.Cleanup(func() { release(); <-errc })
	return release, errc
}

func TestScript_WaiterGivesUpWhenContextEnds(t *testing.T) {
	dir := t.TempDir()
	script := lockScript(t, dir)
	lock := NewInvocationLock()
	holdLock(t, dir, script, lock)

	logW := filepath.Join(dir, "waiter.log")
	var logBuf bytes.Buffer
	w := newBackend(t, script, ScriptOptions{
		InvocationLock: lock, Env: map[string]string{"LOCK_LOG": logW},
		Logger: slog.New(slog.NewTextHandler(&logBuf, nil)),
	})
	p, sha := writeFakeParquet(t, dir, "seg-w", "w")

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := w.Archive(ctx, segRef("seg-w", p, sha))
	if err == nil || !strings.Contains(err.Error(), "script archive: waiting for the script lock") || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Archive err = %v, want the wrapped lock-wait error", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("Archive waited %s past its context", time.Since(start))
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	if err := w.Probe(ctx2); err != nil {
		t.Fatal(err)
	}
	if d := w.CapabilityDetail(); d.Retrieve != "unknown" || d.Verify != "unknown" || d.Archive != "unknown" {
		t.Fatalf("cancelled probe changed capabilities: %+v", d)
	}
	if strings.Contains(logBuf.String(), "probe complete") {
		t.Fatalf("cancelled probe logged completion: %s", logBuf.String())
	}
	if got := readLines(t, logW); got != nil {
		t.Fatalf("waiter ran the script: %v", got)
	}
}

func TestScript_ProbeCancelledMidRunKeepsCapabilities(t *testing.T) {
	dir := t.TempDir()
	script := lockScript(t, dir)
	logP := filepath.Join(dir, "probe.log")
	gate := filepath.Join(dir, "never")
	var logBuf bytes.Buffer
	be := newBackend(t, script, ScriptOptions{
		Env:    map[string]string{"LOCK_LOG": logP, "GATE": gate},
		Logger: slog.New(slog.NewTextHandler(&logBuf, nil)),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = be.Probe(ctx)
		close(done)
	}()
	waitForLines(t, logP, 1)
	cancel()
	select {
	case <-done:
	case <-time.After(ScriptTerminationGrace + 5*time.Second):
		t.Fatal("cancelled probe did not return")
	}
	if d := be.CapabilityDetail(); d.Retrieve != "unknown" {
		t.Fatalf("cancelled probe recorded retrieve=%s", d.Retrieve)
	}
	if strings.Contains(logBuf.String(), "probe complete") {
		t.Fatal("cancelled probe logged completion")
	}

	// Uncancelled, the same probe learns retrieve=no.
	_ = os.WriteFile(gate, nil, 0o644)
	if err := be.Probe(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d := be.CapabilityDetail(); d.Retrieve != "no" {
		t.Fatalf("full probe retrieve = %s, want no", d.Retrieve)
	}
}

//go:build unix

package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"testing"
	"time"
)

// #197: a real SIGHUP reloads the config and a new source accepts
// events without a restart.
func TestWatchSIGHUP_ReloadsSources(t *testing.T) {
	h := setup197(t, src197Web)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	// Registered before the loop starts and before the signal is sent;
	// an unregistered SIGHUP would end the test binary.
	ch := notifySIGHUP()
	watchSIGHUP(ctx, &wg, ch, h.r)
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		// The loop never stops delivery; its owner does (run() defers it).
		signal.Stop(ch)
	})

	h.write(t, src197Web+src197Fluentbit)
	// Our own pid, never 0 (that would signal go test's process group).
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		code := h.code(t, "fluentbit", tok197)
		if code == http.StatusAccepted {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("new source after SIGHUP: %d, want 202", code)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/segments"
)

func TestGoMemFrom(t *testing.T) {
	cases := []struct {
		env     string
		applied int64
		want    limits.GoMem
	}{
		{"", math.MaxInt64, limits.GoMem{Mode: limits.GoMemUnset}},
		{"off", math.MaxInt64, limits.GoMem{Mode: limits.GoMemOff, Bytes: math.MaxInt64}},
		{"512MiB", 512 << 20, limits.GoMem{Mode: limits.GoMemExplicit, Bytes: 512 << 20}},
		{"1GB", 1e9, limits.GoMem{Mode: limits.GoMemExplicit, Bytes: 1e9}},
	}
	for _, c := range cases {
		if got := goMemFrom(c.env, c.applied); got != c.want {
			t.Errorf("goMemFrom(%q) = %+v, want %+v", c.env, got, c.want)
		}
	}
}

// TestRuntimeLimits4KB checks the wiring run() uses: the config's
// expected load reaches the ring buffer, in-flight limit and segment
// manager options.
func TestRuntimeLimits4KB(t *testing.T) {
	cfg := config.Defaults()
	cfg.ExpectedLoad = config.ExpectedLoad{EventSize: "4KB", EventsPerSecond: 1000}
	lim, err := deriveLimits(cfg, limits.GoMem{}, limits.Host{})
	if err != nil {
		t.Fatal(err)
	}
	if lim.RingBuffer.Bytes != 81_920_000 || lim.Inflight.Bytes != 32<<20 || lim.GoMemory.Bytes != 295_960_576 {
		t.Errorf("ring %d inflight %d GOMEMLIMIT %d", lim.RingBuffer.Bytes, lim.Inflight.Bytes, lim.GoMemory.Bytes)
	}
	var o segments.Options
	o.ApplyLimits(lim)
	if o.MemoryLimit != "128MB" || o.SealMemoryLimit != "134218KB" || o.RowGroupSize != 4096 || o.CheckpointBytes != 64_000_000 || o.SealCheckpointBytes != 64_000_000 {
		t.Errorf("segment options = %q %q %d %d %d", o.MemoryLimit, o.SealMemoryLimit, o.RowGroupSize, o.CheckpointBytes, o.SealCheckpointBytes)
	}

	// Explicit settings win.
	cfg.MemoryLimits.RingBuffer = "10MB"
	cfg.MemoryLimits.DuckDB = "256MB"
	lim, err = deriveLimits(cfg, limits.GoMem{}, limits.Host{})
	if err != nil {
		t.Fatal(err)
	}
	if lim.RingBuffer.Bytes != 10<<20 || lim.OpenLimit != "256MB" {
		t.Errorf("explicit: ring %d open %q", lim.RingBuffer.Bytes, lim.OpenLimit)
	}
}

// TestReload_LimitWarnings: a reload checks the startup limits against
// the host as detected then, and returns the warnings in the response.
func TestReload_LimitWarnings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, "expected_load:\n  event_size: 4KB\n  events_per_second: 5000\n")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	lim, err := deriveLimits(cfg, limits.GoMem{}, limits.Host{MemoryBytes: 8 << 30, CPUs: 8})
	if err != nil {
		t.Fatal(err)
	}
	r := newReloader(path, cfg, nil, slog.New(slog.DiscardHandler))
	r.limits = lim
	r.detectHost = func() limits.Host { return limits.Host{MemoryBytes: 1 << 30, CPUs: 8} }

	rr := httptest.NewRecorder()
	r.HandleReload(rr, httptest.NewRequest(http.MethodPost, "/api/admin/reload", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	var resp reloadResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(resp.Warnings, "\n")
	if !strings.Contains(joined, "does not fit this host") || !strings.Contains(joined, "restart to apply") {
		t.Errorf("warnings = %q", resp.Warnings)
	}

	// The expected load is not reloadable.
	promote154WriteConfig(t, path, dir, "expected_load:\n  event_size: 1KB\n  events_per_second: 5000\n")
	if _, _, err := r.Reload(context.Background(), false); err == nil || !strings.Contains(err.Error(), "expected_load.event_size") {
		t.Errorf("reload err = %v", err)
	}
}

// TestReload_NoHostNoWarnings: without host detection (the tests'
// reloaders) the warnings list is empty, not null.
func TestReload_NoHostNoWarnings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, "")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	r := newReloader(path, cfg, nil, slog.New(slog.DiscardHandler))
	rr := httptest.NewRecorder()
	r.HandleReload(rr, httptest.NewRequest(http.MethodPost, "/api/admin/reload", nil).WithContext(context.Background()))
	if !strings.Contains(rr.Body.String(), `"warnings":[]`) {
		t.Errorf("body = %s", rr.Body)
	}
}

// TestBuildRuntime checks what run() builds at a non-default load: the
// ring buffer, in-flight limiter, watchdog limit and the GOMEMLIMIT it
// sets.
func TestBuildRuntime(t *testing.T) {
	cfg := config.Defaults()
	cfg.ExpectedLoad = config.ExpectedLoad{EventSize: "4KB", EventsPerSecond: 5000}

	var set []int64
	setLimit := func(n int64) int64 { set = append(set, n); return n }
	rt, err := buildRuntime(cfg, limits.GoMem{}, limits.Host{MemoryBytes: 8 << 30, CPUs: 8}, setLimit)
	if err != nil {
		t.Fatal(err)
	}
	if rt.buffer.Limit() != 409_600_000 || rt.inflight.Limit() != 32<<20 {
		t.Errorf("buffer %d inflight %d", rt.buffer.Limit(), rt.inflight.Limit())
	}
	if rt.watchdogLimit != 951_320_576 || len(set) != 1 || set[0] != 951_320_576 {
		t.Errorf("watchdog %d, GOMEMLIMIT set %v", rt.watchdogLimit, set)
	}

	// On a 2GiB host the cap lowers the ring buffer, and every piece
	// gets the lowered values.
	set = nil
	rt, err = buildRuntime(cfg, limits.GoMem{}, limits.Host{MemoryBytes: 2 << 30, CPUs: 8}, setLimit)
	if err != nil {
		t.Fatal(err)
	}
	if rt.buffer.Limit() != rt.limits.RingBuffer.Bytes || rt.limits.RingBuffer.Source != limits.Capped || rt.buffer.Limit() >= 409_600_000 {
		t.Errorf("capped buffer %d (%s)", rt.buffer.Limit(), rt.limits.RingBuffer.Source)
	}
	if len(set) != 1 || set[0] != rt.watchdogLimit || rt.watchdogLimit != rt.limits.GoMemory.Bytes {
		t.Errorf("watchdog %d, set %v, derived %d", rt.watchdogLimit, set, rt.limits.GoMemory.Bytes)
	}

	// An explicit GOMEMLIMIT is not replaced.
	set = nil
	rt, err = buildRuntime(cfg, limits.GoMem{Mode: limits.GoMemExplicit, Bytes: 1 << 30}, limits.Host{MemoryBytes: 8 << 30, CPUs: 8}, setLimit)
	if err != nil {
		t.Fatal(err)
	}
	if len(set) != 0 || rt.watchdogLimit != 1<<30 {
		t.Errorf("explicit: set %v, watchdog %d", set, rt.watchdogLimit)
	}
}

// TestReloadFromSignal_AuditWarnings: a SIGHUP reload records the
// limit warnings in its audit event.
func TestReloadFromSignal_AuditWarnings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, "expected_load:\n  event_size: 4KB\n  events_per_second: 5000\n")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	lim, err := deriveLimits(cfg, limits.GoMem{}, limits.Host{MemoryBytes: 8 << 30, CPUs: 8})
	if err != nil {
		t.Fatal(err)
	}
	r := newReloader(path, cfg, nil, slog.New(slog.DiscardHandler))
	r.limits = lim
	r.detectHost = func() limits.Host { return limits.Host{MemoryBytes: 1 << 30, CPUs: 8} }
	var events []audit.Event
	r.recordAudit = func(_ context.Context, ev audit.Event) { events = append(events, ev) }

	r.ReloadFromSignal(context.Background())
	if len(events) != 1 {
		t.Fatalf("%d audit events", len(events))
	}
	warnings, _ := events[0].Details["warnings"].([]string)
	joined := strings.Join(warnings, "\n")
	if events[0].Request != "SIGHUP" || !strings.Contains(joined, "does not fit this host") || !strings.Contains(joined, "restart to apply") {
		t.Errorf("event = %+v", events[0])
	}
}

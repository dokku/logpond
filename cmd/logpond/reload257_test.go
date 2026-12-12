package main

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/ingest"
)

// #257: a reload that changes log_level applies it to the running
// logger and every logger derived from it.

type reload257 struct {
	*reload207
	lv  *slog.LevelVar
	buf *bytes.Buffer
	log *slog.Logger
}

// setup257 builds the reloader with a capture logger. Only the test
// goroutine writes to buf: setup207's archive backend is none, so no
// background probe logs.
func setup257(t *testing.T, extra string) *reload257 {
	t.Helper()
	unsetLogLevel257(t)
	h := &reload257{reload207: setup207(t, extra), buf: &bytes.Buffer{}}
	h.log, h.lv = newLogger(h.buf, h.r.current.LogLevel)
	h.r.logLevel = h.lv
	return h
}

// unsetLogLevel257 keeps an ambient LOGPOND_LOG_LEVEL out of the test;
// t.Setenv restores it afterwards.
func unsetLogLevel257(t *testing.T) {
	t.Helper()
	t.Setenv("LOGPOND_LOG_LEVEL", "")
	if err := os.Unsetenv("LOGPOND_LOG_LEVEL"); err != nil {
		t.Fatal(err)
	}
}

func (h *reload257) has(sub string) bool {
	return strings.Contains(h.buf.String(), sub)
}

func TestReload_LogLevelApplies(t *testing.T) {
	h := setup257(t, "log_level: info\n")
	derived := h.log.With("component", "x")
	if h.lv.Level() != slog.LevelInfo {
		t.Fatalf("startup level %v", h.lv.Level())
	}

	h.write(t, "log_level: debug\n")
	changed, _, err := h.r.Reload(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(changed, "log_level") {
		t.Fatalf("dry run changed_fields = %v", changed)
	}
	derived.Debug("before")
	if h.lv.Level() != slog.LevelInfo || h.has(`"before"`) {
		t.Fatalf("a dry run applied the level: %v %s", h.lv.Level(), h.buf)
	}

	if changed := h.reload(t); !slices.Contains(changed, "log_level") {
		t.Fatalf("changed_fields = %v", changed)
	}
	derived.Debug("after")
	if h.lv.Level() != slog.LevelDebug || !h.has(`"msg":"after"`) || !h.has(`"component":"x"`) {
		t.Fatalf("debug after reload: %v %s", h.lv.Level(), h.buf)
	}
	if h.r.current.LogLevel != "debug" {
		t.Fatalf("current log_level %q", h.r.current.LogLevel)
	}

	h.write(t, "log_level: error\n")
	h.reload(t)
	derived.Info("quiet")
	if h.lv.Level() != slog.LevelError || h.has(`"quiet"`) {
		t.Fatalf("error after reload: %v %s", h.lv.Level(), h.buf)
	}
}

// The "log level reloaded" line is shown when either the old or the new
// level includes info.
func TestReload_LogLevelOrder(t *testing.T) {
	h := setup257(t, "log_level: warn\n")
	h.r.logger = h.log
	const line = `"msg":"log level reloaded"`
	steps := []struct {
		to    string
		shown bool
		level slog.Level
	}{
		{"debug", true, slog.LevelDebug},
		{"DEBUG", false, slog.LevelDebug},
		{"warn", true, slog.LevelWarn},
		{"error", false, slog.LevelError},
		{"info", true, slog.LevelInfo},
	}
	for _, s := range steps {
		h.buf.Reset()
		h.write(t, "log_level: "+s.to+"\n")
		h.reload(t)
		if h.lv.Level() != s.level {
			t.Fatalf("to %s: level %v", s.to, h.lv.Level())
		}
		if h.has(line) != s.shown {
			t.Fatalf("to %s: line shown %v, want %v: %s", s.to, h.has(line), s.shown, h.buf)
		}
	}
	h.buf.Reset()
	h.write(t, "log_level: debug\n")
	h.reload(t)
	if !h.has(`"from":"INFO","to":"DEBUG"`) {
		t.Fatalf("from/to: %s", h.buf)
	}
}

func TestReload_LogLevelUnchangedOnFailure(t *testing.T) {
	h := setup257(t, "log_level: info\n")

	h.write(t, "log_level: debug\nport: 9999\n")
	if _, _, err := h.r.Reload(context.Background(), false); err == nil {
		t.Fatal("a port change reloaded")
	}
	if h.lv.Level() != slog.LevelInfo || h.r.current.LogLevel != "info" {
		t.Fatalf("a refused reload changed the level: %v %q", h.lv.Level(), h.r.current.LogLevel)
	}
	h.write(t, "log_level: verbose\n")
	for _, dry := range []bool{true, false} {
		_, _, err := h.r.Reload(context.Background(), dry)
		if err == nil || !strings.Contains(err.Error(), "log_level") {
			t.Fatalf("log_level: verbose (dry run %v): err = %v", dry, err)
		}
	}
	if h.lv.Level() != slog.LevelInfo || h.r.current.LogLevel != "info" {
		t.Fatalf("a refused or failed reload changed the level: %v %q", h.lv.Level(), h.r.current.LogLevel)
	}
}

func TestReload_LogLevelEnvWins(t *testing.T) {
	h := setup257(t, "log_level: info\n")
	t.Setenv("LOGPOND_LOG_LEVEL", "warn")
	h.write(t, "log_level: info\n")
	h.reload(t)
	if h.lv.Level() != slog.LevelWarn {
		t.Fatalf("env level not applied: %v", h.lv.Level())
	}

	h.write(t, "log_level: debug\n")
	if changed := h.reload(t); slices.Contains(changed, "log_level") {
		t.Fatalf("changed_fields = %v", changed)
	}
	if h.lv.Level() != slog.LevelWarn {
		t.Fatalf("the file won over LOGPOND_LOG_LEVEL: %v", h.lv.Level())
	}
}

func TestReload_LogLevelAdminConfig(t *testing.T) {
	h := setup257(t, "log_level: info\n")
	srv := api.New(api.Options{Buffer: ingest.NewBuffer(1 << 20), Extractors: map[string]*ingest.Extractor{}, Config: h.r.current})
	wireConfig(h.r, srv)

	h.write(t, "log_level: debug\n")
	h.reload(t)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/admin/config", nil))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"log_level":"debug"`) {
		t.Fatalf("GET /api/admin/config = %d %s", rr.Code, rr.Body)
	}
	if h.lv.Level() != slog.LevelDebug {
		t.Fatalf("level %v", h.lv.Level())
	}
}

func TestNewLogger_Level(t *testing.T) {
	for in, want := range map[string]slog.Level{"": slog.LevelInfo, "debug": slog.LevelDebug, "WARN": slog.LevelWarn, "error": slog.LevelError, "info+2": slog.LevelInfo + 2} {
		if _, lv := newLogger(&bytes.Buffer{}, in); lv.Level() != want {
			t.Errorf("newLogger(%q) level %v, want %v", in, lv.Level(), want)
		}
	}
}

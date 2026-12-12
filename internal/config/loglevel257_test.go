package config

import (
	"log/slog"
	"os"
	"strings"
	"testing"
)

// #257: log_level is parsed in one place; "" means info and an unknown
// level is a startup error naming the key.

func TestParseLogLevel(t *testing.T) {
	ok := map[string]slog.Level{
		"":        slog.LevelInfo,
		"debug":   slog.LevelDebug,
		"INFO":    slog.LevelInfo,
		"Warn":    slog.LevelWarn,
		"error":   slog.LevelError,
		"debug+2": slog.LevelDebug + 2,
	}
	for in, want := range ok {
		got, err := ParseLogLevel(in)
		if err != nil || got != want {
			t.Errorf("ParseLogLevel(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"warning", "trace", " info", "verbose", "4"} {
		if _, err := ParseLogLevel(in); err == nil {
			t.Errorf("ParseLogLevel(%q) accepted", in)
		}
	}
}

func unsetLogLevelEnv(t *testing.T) {
	t.Helper()
	t.Setenv("LOGPOND_LOG_LEVEL", "")
	if err := os.Unsetenv("LOGPOND_LOG_LEVEL"); err != nil {
		t.Fatal(err)
	}
}

func TestLoad_LogLevel(t *testing.T) {
	unsetLogLevelEnv(t)
	_, err := Load(writeConfig(t, "log_level: warning\n"))
	if err == nil || !strings.Contains(err.Error(), `log_level: unknown level "warning"`) {
		t.Fatalf("log_level: warning: err = %v", err)
	}

	c, err := Load(writeConfig(t, "log_level: \"\"\n"))
	if err != nil {
		t.Fatalf("log_level: \"\": %v", err)
	}
	if lvl, _ := ParseLogLevel(c.LogLevel); lvl != slog.LevelInfo {
		t.Fatalf("log_level: \"\" runs at %v", lvl)
	}

	t.Setenv("LOGPOND_LOG_LEVEL", "")
	if _, err := Load(writeConfig(t, "log_level: debug\n")); err != nil {
		t.Fatalf("a set-but-empty LOGPOND_LOG_LEVEL: %v", err)
	}
	t.Setenv("LOGPOND_LOG_LEVEL", "verbose")
	if _, err := Load(""); err == nil || !strings.Contains(err.Error(), "log_level") {
		t.Fatalf("LOGPOND_LOG_LEVEL=verbose: err = %v", err)
	}
}

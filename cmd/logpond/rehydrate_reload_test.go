package main

import (
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/ui"
)

// #156: rehydration.ttl_days reloads into the API and UI servers, and a
// value over 365 fails at startup and on reload.
func TestReload_RehydrationTTLDays(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, "rehydration:\n  ttl_days: 14\n")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	buf := ingest.NewBuffer(1 << 20)
	apiSrv := api.New(api.Options{
		Logger: logger, Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{},
	})
	apiSrv.SetRehydrationTTLDays(cfg.Rehydration.TTLDays)
	uiSrv, err := ui.New(ui.Options{Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	uiSrv.SetRehydrationTTLDays(cfg.Rehydration.TTLDays)
	r := newReloader(path, cfg, nil, logger)
	// The wiring run() uses; watcherDays is what the import watcher reads.
	watcherDays := wireRehydrationTTL(r, apiSrv, uiSrv)

	check := func(want int) {
		t.Helper()
		if apiSrv.RehydrationTTLDays() != want || uiSrv.RehydrationTTLDays() != want || watcherDays() != want {
			t.Fatalf("days = api %d ui %d watcher %d, want %d", apiSrv.RehydrationTTLDays(), uiSrv.RehydrationTTLDays(), watcherDays(), want)
		}
	}
	check(14)

	promote154WriteConfig(t, path, dir, "rehydration:\n  ttl_days: 30\n")
	if _, _, err := r.Reload(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	check(30)

	promote154WriteConfig(t, path, dir, "rehydration:\n  ttl_days: 0\n")
	if _, _, err := r.Reload(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	check(7)

	promote154WriteConfig(t, path, dir, "rehydration:\n  ttl_days: 366\n")
	if _, _, err := r.Reload(context.Background(), false); err == nil || !strings.Contains(err.Error(), "at most 365") {
		t.Fatalf("reload to 366: %v", err)
	}
	check(7)
	if _, err := config.Load(path); err == nil {
		t.Fatal("startup accepted ttl_days 366")
	}
}

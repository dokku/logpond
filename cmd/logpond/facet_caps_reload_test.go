package main

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
)

// #155: a built-in cap saved from the UI survives reloads; config wins
// while it sets the cap, the UI cap applies once config drops it, and a
// config cap over 1000 is used as 1000 with a logged warning.
func TestReload_BuiltinFacetCaps(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, "")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if _, _, err := reg.UpdateBuiltinCap(ctx, "level", 25); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	r := newReloader(path, cfg, reg, slog.New(slog.NewTextHandler(&logs, nil)))
	level := func() facets.Definition {
		d, _ := reg.Get("level")
		return d
	}
	if d := level(); d.CardinalityCap != 25 || d.CapSource != facets.CapSourceUI {
		t.Fatalf("before reload: %+v", d)
	}

	promote154WriteConfig(t, path, dir, "facets:\n  builtin:\n    level:\n      cap: 10\n")
	if _, _, err := r.Reload(ctx, false); err != nil {
		t.Fatal(err)
	}
	if d := level(); d.CardinalityCap != 10 || !d.Conflict() {
		t.Fatalf("config added: %+v", d)
	}

	promote154WriteConfig(t, path, dir, "")
	if _, _, err := r.Reload(ctx, false); err != nil {
		t.Fatal(err)
	}
	if d := level(); d.CardinalityCap != 25 || d.CapSource != facets.CapSourceUI {
		t.Fatalf("config removed: %+v", d)
	}

	promote154WriteConfig(t, path, dir, "facets:\n  builtin:\n    service:\n      cap: 5000\n")
	if _, _, err := r.Reload(ctx, false); err != nil {
		t.Fatal(err)
	}
	if d, _ := reg.Get("service"); d.CardinalityCap != 1000 {
		t.Fatalf("service over max: %+v", d)
	}
	if !strings.Contains(logs.String(), "facets.builtin.service.cap 5000 is over 1000; using 1000") {
		t.Errorf("no warning logged: %s", logs.String())
	}
}

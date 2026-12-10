package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
)

// promote154Setup builds the catalog, registry, API server and reloader
// as run() wires them, with the config file at the returned path.
func promote154Setup(t *testing.T, yaml string) (string, *reloader, *promote.Registry, *promote.Set, *catalog.Catalog, *api.Server) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, yaml)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(context.Background(), filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	set := promote.NewSet(nil)
	reg := promote.NewRegistry(cat, set, nil)
	if err := reg.Load(context.Background(), cfg.Promoted()); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	r := newReloader(path, cfg, nil, logger)
	r.promotions = reg
	buf := ingest.NewBuffer(1 << 20)
	srv := api.New(api.Options{
		Logger:     logger,
		Buffer:     buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{},
		Promoted:   set,
		Promotions: reg,
		Reload:     r.HandleReload,
	})
	return path, r, reg, set, cat, srv
}

func promote154WriteConfig(t *testing.T, path, dataDir, extra string) {
	t.Helper()
	body := "data_dir: " + dataDir + "\n" + extra
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func promote154Post(t *testing.T, srv *api.Server, method, path, body string) int {
	t.Helper()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	srv.Handler().ServeHTTP(rr, req)
	return rr.Code
}

// A reload keeps UI promotions and re-merges them with the new config.
func TestReload_KeepsUIPromotions(t *testing.T) {
	path, r, reg, set, _, srv := promote154Setup(t, "")
	if code := promote154Post(t, srv, http.MethodPost, "/api/admin/promoted-attributes", `{"field":"attributes.region","type":"string"}`); code != http.StatusCreated {
		t.Fatalf("create: %d", code)
	}
	promote154WriteConfig(t, path, filepath.Dir(path), "promoted_attributes:\n  - field: attributes.status\n    type: number\n")
	if code := promote154Post(t, srv, http.MethodPost, "/api/admin/reload", ""); code != http.StatusOK {
		t.Fatalf("reload: %d", code)
	}
	snap := set.Snapshot()
	if _, ok := snap.Lookup("attributes.region"); !ok {
		t.Error("UI promotion dropped by reload")
	}
	if f, ok := snap.Lookup("attributes.status"); !ok || f.Type != promote.TypeNumber {
		t.Error("config promotion not applied by reload")
	}

	// Config takes the UI field over: config wins.
	promote154WriteConfig(t, path, filepath.Dir(path), "promoted_attributes:\n  - field: attributes.Region\n    type: number\n")
	if _, _, err := r.Reload(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if f, ok := set.Snapshot().Lookup("attributes.Region"); !ok || f.Type != promote.TypeNumber {
		t.Errorf("config_wins not applied: %+v", f)
	}
	if !reg.Known("attributes.region") || reg.Used() != 1 {
		t.Errorf("Known %v Used %d", reg.Known("attributes.region"), reg.Used())
	}
}

// Reloads running alongside API writes never lose a write.
func TestReload_RacesWithAPIWrites(t *testing.T) {
	path, r, _, set, cat, srv := promote154Setup(t, "")
	configs := []string{"", "promoted_attributes:\n  - field: attributes.cfg\n    type: number\n"}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			// Only the reloader writes the file, under its own lock.
			r.mu.Lock()
			promote154WriteConfig(t, path, filepath.Dir(path), configs[i%2])
			r.mu.Unlock()
			if _, _, err := r.Reload(context.Background(), false); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for i := 0; i < 30; i++ {
		field := fmt.Sprintf("attributes.w%d", i)
		if code := promote154Post(t, srv, http.MethodPost, "/api/admin/promoted-attributes", fmt.Sprintf(`{"field":%q,"type":"string"}`, field)); code != http.StatusCreated {
			t.Fatalf("create %s: %d", field, code)
		}
		if i%3 == 0 {
			if code := promote154Post(t, srv, http.MethodDelete, "/api/admin/promoted-attributes/"+field, ""); code != http.StatusNoContent {
				t.Fatalf("delete %s: %d", field, code)
			}
		}
	}
	close(stop)
	wg.Wait()
	if _, _, err := r.Reload(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	rows, err := cat.ListPromotedAttributes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	final, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	_, want := promote.Merge(final.Promoted(), rows)
	got := set.Snapshot()
	if got.Len() != len(want) {
		t.Fatalf("Set has %d fields, a fresh merge has %d", got.Len(), len(want))
	}
	for _, f := range want {
		if _, ok := got.Lookup(f.Name); !ok {
			t.Errorf("Set lost %s", f.Name)
		}
	}
}

package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A promotion made through the API reaches the next seal: the sealed
// Parquet file has the typed column.
func TestPromotedAttribute_APICreateReachesSeal(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	promoted := promote.NewSet(nil)
	promotions := promote.NewRegistry(cat, promoted, nil)
	if err := promotions.Load(ctx, nil); err != nil {
		t.Fatal(err)
	}
	clock := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }, Promoted: promoted,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	buf := ingest.NewBuffer(1 << 20)
	srv := api.New(api.Options{
		Logger: slog.New(slog.DiscardHandler), Buffer: buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{}, Promoted: promoted, Promotions: promotions,
	})

	var evs []ingest.Event
	for i := 0; i < 3; i++ {
		evs = append(evs, ingest.Event{
			Timestamp: clock.Add(time.Duration(i) * time.Second), Service: "api", Level: "info", Message: "m", Source: "default",
			Attributes: map[string]any{"latency": i * 10}, Rest: fmt.Sprintf(`{"i":%d}`, i),
		})
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	// The window being written when the promotion lands is sealed with it.
	if code := promote154Post(t, srv, http.MethodPost, "/api/admin/promoted-attributes", `{"field":"attributes.latency","type":"number"}`); code != http.StatusCreated {
		t.Fatalf("create: %d", code)
	}
	clock = clock.Add(time.Hour)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	segs, err := cat.ListSegmentsByState(ctx, catalog.StateSealed)
	if err != nil || len(segs) != 1 {
		t.Fatalf("sealed segments %d %v", len(segs), err)
	}
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var typ string
	err = conn.DB().QueryRowContext(ctx, fmt.Sprintf(`SELECT column_type FROM (DESCRIBE SELECT * FROM read_parquet('%s')) WHERE column_name = 'attributes.latency'`, segs[0].LocalPath.String)).Scan(&typ)
	if err != nil || typ != "DOUBLE" {
		t.Fatalf("attributes.latency column type %q, %v", typ, err)
	}
}

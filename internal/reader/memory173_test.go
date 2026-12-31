package reader_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/segments"
)

// #173: without --memory-limit the reader sizes its limit from the
// files' footers, so a 32KB-event segment reads; a set limit too small
// for one thread fails before reading, naming the file and the need.
func TestRead173_LargeEventsSizeTheLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("32KB fixture")
	}
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "2GB", Catalog: cat,
		Now: func() time.Time { return clock }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("x", 16<<10)
	var evs []ingest.Event
	for i := 0; i < 2100; i++ {
		evs = append(evs, ingest.Event{
			Timestamp: time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Second),
			Service:   "api", Level: "info", Source: "default", Message: fmt.Sprintf("m%d %s", i, pad),
			Attributes: map[string]any{"pad": pad}, Rest: pad,
		})
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Hour)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	got := readAll(t, reader.Options{Paths: []string{dir}}, 0)
	if len(got) != 2100 {
		t.Fatalf("read %d events, want 2100", len(got))
	}
	_, err = reader.Open(ctx, reader.Options{Paths: []string{dir}, MemoryLimit: "64MB"})
	var me *reader.MemoryError
	if !errors.As(err, &me) || !strings.Contains(err.Error(), "segment-202605121000.parquet") || !strings.Contains(err.Error(), "needs a memory limit of at least") {
		t.Fatalf("explicit 64MB: %v", err)
	}
}

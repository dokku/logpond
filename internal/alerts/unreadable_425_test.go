package alerts

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #425: an alert whose window reaches a segment with damaged data fails
// its evaluation, rather than count that segment's events as none.
func TestAlert425_DamagedSegment(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat.Close() }()
	clock := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Close() }()
	var evs []ingest.Event
	for i := range 200 {
		evs = append(evs, ingest.Event{Timestamp: clock.Add(time.Duration(i) * time.Second), Service: "api", Level: "error", Message: "refused", Source: "default", Rest: "{}"})
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(35 * time.Minute)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, mgr, nil)
	defer exec.Close()
	e := New(Options{Catalog: cat, Counter: exec, Interval: time.Minute, MaxTimeRange: 24 * time.Hour})
	alert := catalog.SavedQueryAlert{AlertRule: catalog.AlertRule{Window: "2h", Threshold: 1}, QueryJSON: `{"filter":{"op":"and","children":[{"field":"service","op":"eq","value":"api"}]}}`}
	if n, _, err := e.count(ctx, alert, clock); err != nil || n == 0 {
		t.Fatalf("a good file: %d, %v", n, err)
	}

	seg, err := cat.GetSegment(ctx, "202605121400")
	if err != nil {
		t.Fatal(err)
	}
	path := seg.LocalPath.String
	db, err := duckdb.Open(ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	var from, size int
	err = db.DB().QueryRow("SELECT coalesce(dictionary_page_offset, data_page_offset), total_compressed_size FROM parquet_metadata('"+path+"') WHERE path_in_schema = 'service'").Scan(&from, &size)
	_ = db.Close()
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	clear(b[from : from+size])
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 { // found, then known
		if n, _, err := e.count(ctx, alert, clock); err == nil || !strings.Contains(err.Error(), "segment 202605121400 cannot be searched: some of its data is damaged or missing") {
			t.Errorf("a damaged one: %d, %v", n, err)
		}
	}
}

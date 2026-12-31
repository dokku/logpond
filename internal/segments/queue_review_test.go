package segments_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #219 review 1: A next to a lost row while its window is still open is
// the current hour's file. It is reopened as active, as before #144, and
// no late seal takes it from under the live connection.
func TestRecover_LostRowInOpenWindowReopens(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 4)
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateLost); err != nil {
		t.Fatal(err)
	}
	rec, err := e.mgr.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Queued) != 0 || e.mgr.QueueLen() != 0 {
		t.Fatalf("queued %v for the open window", rec.Queued)
	}
	e.flush13(t, "b", 3)
	if n := e.countOpen(t, w13); n != 7 {
		t.Fatalf("%d rows in the open hour, want 7", n)
	}
}

// #219 review 1: an id with a queued job is not opened. Since #229 the
// Flush is not refused either: it writes to the window's late segment.
func TestFlush_QueuedWindowWritesLate(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 4)
	e.restart(t)
	// A sealed row with no Parquet in the open window: its A is queued
	// for a late seal.
	if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateSealed); err != nil {
		t.Fatal(err)
	}
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if e.mgr.QueueLen() == 0 {
		t.Fatal("nothing queued")
	}
	var opened atomic.Int32
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{OpenFile: func(path string) error {
		if filepath.Base(path) == w13+".duckdb" {
			opened.Add(1)
		}
		return nil
	}})
	err := e.mgr.Flush(ctx, []ingest.Event{{Timestamp: e.clock.Now(), Source: "default", Attributes: map[string]any{}, Rest: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	if opened.Load() != 0 {
		t.Fatalf("the queued window's file was opened %d times", opened.Load())
	}
	if n := e.countOpen(t, w13+"-late-1"); n != 1 {
		t.Fatalf("%d rows in the late segment, want 1", n)
	}
}

// #219 review 2: a reserved late file is sealed only when the catalog
// says its row is not there; any other read error leaves the Parquet
// path alone and the job is retried.
func TestSealReserved_CatalogErrorKeepsParquet(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 4)
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateLost); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if !e.mgr.RunQueueOnce(ctx) {
		t.Fatal("the late seal job did not run")
	}
	// Both of the window's files were reserved, as late-1 and late-2.
	// A committed Parquet is already at each late id's path.
	sentinel := []byte("committed parquet")
	finals := map[string]string{}
	for _, lid := range []string{w13 + "-late-1", w13 + "-late-2"} {
		if _, err := os.Stat(filepath.Join(e.dir, "segments", "active", lid+".duckdb.b")); err != nil {
			t.Fatalf("no reserved file for %s: %v", lid, err)
		}
		finals[lid] = filepath.Join(e.dir, "segments", "sealed", "segment-"+lid+".parquet")
		if err := os.WriteFile(finals[lid], sentinel, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{GetSegment: func(id string) error {
		if _, ok := finals[id]; ok {
			return errors.New("database is locked")
		}
		return nil
	}})
	ran := 0
	for e.mgr.RunQueueOnce(ctx) && ran < 4 {
		ran++
	}
	if ran != 2 {
		t.Fatalf("ran %d jobs, want the two late seals", ran)
	}
	for lid, final := range finals {
		got, err := os.ReadFile(final)
		if err != nil || !bytes.Equal(got, sentinel) {
			t.Fatalf("%s's Parquet was replaced or removed: %q %v", lid, got, err)
		}
	}
	if e.mgr.QueueLen() != 2 {
		t.Fatalf("%d jobs kept for a retry, want 2", e.mgr.QueueLen())
	}
}

// #219 review 3: on shutdown the seal loop returns while a job is still
// running, so Close's bound holds in main's order (cancel, wait for the
// loop, Close).
func TestRunSealLoop_ReturnsWhileJobRuns(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 4)
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateLost); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	defer segments.SetJobCloseWait(200 * time.Millisecond)()
	entered := make(chan struct{})
	block := make(chan struct{})
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{QueueJob: func(string) { close(entered); <-block }})
	defer close(block)
	lctx, cancel := context.WithCancel(ctx)
	loopDone := make(chan struct{})
	go func() { e.mgr.RunSealLoop(lctx, time.Hour); close(loopDone) }()
	e.mgr.Kick()
	<-entered
	start := time.Now()
	cancel()
	select {
	case <-loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("the seal loop did not return while a job ran")
	}
	if err := e.mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("shutdown took %s", d)
	}
}

// #219 review 5: the orphan path does not fail on an earlier orphan of
// the same name: files get a unique name, and the spill folder is
// removed, not orphaned.
func TestCopyCheck_OrphansBesideEarlierOrphans(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, dir := newTestManager(t, clock)

	id := "202605121300"
	activePath := filepath.Join(dir, "segments", "active", id+".duckdb")
	c, err := duckdb.Open(ctx, activePath, "")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	srcPath := filepath.Join(dir, "tmp.duckdb")
	src, err := duckdb.Open(ctx, srcPath, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := src.InsertBatch(ctx, []ingest.Event{{Timestamp: time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC), Source: "default", Level: "info", Rest: "{}", Attributes: map[string]any{}}}); err != nil {
		t.Fatal(err)
	}
	if err := src.ExportParquet(ctx, filepath.Join(dir, "segments", "sealed", "segment-"+id+".parquet")); err != nil {
		t.Fatal(err)
	}
	_ = src.Close()
	_ = os.Remove(srcPath)

	orphans := filepath.Join(dir, "orphans")
	earlier := []byte("an earlier orphan")
	if err := os.MkdirAll(filepath.Join(orphans, id+".duckdb.tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphans, id+".duckdb.tmp", "spill"), earlier, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphans, id+".duckdb"), earlier, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(activePath+".tmp", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(activePath+".tmp", "spill"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.OrphansMoved) != 1 || mgr.QueueLen() != 0 {
		t.Fatalf("orphans moved %v, %d jobs left", rec.OrphansMoved, mgr.QueueLen())
	}
	if got, err := os.ReadFile(filepath.Join(orphans, id+".duckdb")); err != nil || !bytes.Equal(got, earlier) {
		t.Fatalf("the earlier orphan was overwritten: %q %v", got, err)
	}
	for _, p := range []string{activePath, activePath + ".tmp"} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("%s is still in segments/active: %v", p, err)
		}
	}
	moved, _ := filepath.Glob(filepath.Join(orphans, id+".duckdb.*"))
	found := false
	for _, p := range moved {
		if st, err := os.Stat(p); err == nil && !st.IsDir() && filepath.Base(p) != id+".duckdb" {
			found = true
		}
	}
	if !found {
		t.Fatalf("the window's file was not orphaned under a new name: %v", moved)
	}
}

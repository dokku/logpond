package segments_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #162: a seal whose parts outgrow the spill cap fails as a disk
// failure, without the retry at the open limit (more memory would not
// make the parts smaller), leaves no parts behind, and the segment stays
// open and searchable.
func TestSeal_PartsOverCapIsADiskFailure(t *testing.T) {
	e := newDiskEnv(t, 50*gib)
	_ = e.mgr.Close()
	logs := &lockedBuf{}
	mgr, err := segments.New(segments.Options{
		DataDir: e.dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "512MB", SealMemoryLimit: "64MB",
		Catalog: e.cat, Now: e.clock.Now, Disk: e.mon, DiskObserver: e.obs,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	e.mon.SetSegments(mgr)
	e.mgr = mgr
	// A cap far below the first part, and no spill: the rows fit in
	// memory, so only the parts can reach it.
	segments.SetDiskHooks(mgr, segments.DiskHooks{TempCap: func(string, int64) int64 { return 1000 }})
	e.flush13(t, "a", 2000)
	e.clock.Set(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	_, _ = mgr.SealOnce(context.Background())

	out := logs.String()
	if strings.Contains(out, "retrying at the configured limit") {
		t.Fatalf("the seal was retried at the open limit:\n%s", out)
	}
	if !strings.Contains(out, "cause=disk") {
		t.Fatalf("no disk failure logged:\n%s", out)
	}
	if _, err := os.Stat(parquet13(e.dir)); err == nil {
		t.Fatal("sealed over the cap")
	}
	parts := filepath.Join(e.dir, "segments", "active", w13+".duckdb.tmp", duckdb.SealPartsDir)
	if _, err := os.Stat(parts); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("parts left behind: %v", err)
	}
	if n := e.countOpen(t, w13); n != 2000 {
		t.Fatalf("%d rows searchable after the failed seal, want 2000", n)
	}
}

// #162: recovery removes an interrupted seal's parts from the spill
// folder of a segment that still has files, and nothing else in it,
// which may be the spill of the WAL replay that opened the segment.
func TestRecover_SweepsSealParts(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	e.flush13(t, "a", 10)
	_ = e.mgr.Close()
	spill := filepath.Join(e.dir, "segments", "active", w13+".duckdb.tmp")
	parts := filepath.Join(spill, duckdb.SealPartsDir)
	if err := os.MkdirAll(parts, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{filepath.Join(parts, "000000.parquet"), filepath.Join(spill, "replay-spill")} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	e.mgr = e.newManager(t)
	if _, err := e.mgr.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(parts); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("parts not removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(spill, "replay-spill")); err != nil {
		t.Fatalf("the rest of the spill folder was removed: %v", err)
	}
}

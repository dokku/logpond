package segments_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A sealed segment's A is renamed to its tombstone first, then B's WAL,
// B, A's WAL and the spill folder go, and the tombstone last, so a crash
// part way never leaves B alone next to the Parquet (PR review nit 5)
// nor A alone (#144).
func TestSealRemovalOrder(t *testing.T) {
	got := segments.SealRemovalOrder("/d/x.duckdb")
	want := []string{"/d/x.duckdb.b.wal", "/d/x.duckdb.b", "/d/x.duckdb.wal", "/d/x.duckdb.tmp", "/d/x.duckdb.removing"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("removal order = %v, want %v", got, want)
	}
}

// The stray-WAL rule never renames back a reserved late file that is
// already sealed, which would seal its rows a second time (PR review
// nit 4).
func TestRecover_StrayWALSkipsASealedLateFile(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	plantB(t, dir, lateWindow, 20)
	mgr = restart(t, mgr, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatal(err)
	}
	// A crash after late-1's catalog row and before its file was
	// removed, and a stray WAL under B's old name. The file holds as many
	// events as the row says, or it would not be taken for sealed (#418).
	active := filepath.Join(dir, "segments", "active")
	plantB(t, dir, lateWindow, 20)
	if err := duckdb.FoldWAL(ctx, filepath.Join(active, lateWindow+".duckdb.b")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(active, lateWindow+".duckdb.b"), filepath.Join(active, lateWindow+"-late-1.duckdb.b")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(active, lateWindow+".duckdb.b.wal"), []byte("stray"), 0o644); err != nil {
		t.Fatal(err)
	}
	mgr = restart(t, mgr, cat, dir, clock)
	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.LateSealed) != 0 {
		t.Errorf("LateSealed = %v, want none", rec.LateSealed)
	}
	if got := parquetRows(t, latePath(dir, lateWindow+"-late-1")); len(got) != 21 {
		t.Errorf("late-1 holds %d rows, want its own 21", len(got))
	}
	if _, err := os.Stat(latePath(dir, lateWindow+"-late-2")); !os.IsNotExist(err) {
		t.Errorf("a second late Parquet was written: %v", err)
	}
	if _, err := os.Stat(filepath.Join(active, lateWindow+".duckdb.b")); !os.IsNotExist(err) {
		t.Errorf("the sealed late file was renamed back: %v", err)
	}
}

// A late seal that fails logs a warning, leaves its file in place for
// the next start, and does not stop startup (the user's decision on PR
// review nit 6).
func TestRecover_FailedLateSealIsSkipped(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{lateWindow + ".duckdb.b", lateWindow + "-late-1.duckdb.b"} {
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{}
			clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
			mgr, cat, dir := newTestManager(t, clock)
			sealWindow(t, mgr, clock)
			bad := filepath.Join(dir, "segments", "active", name)
			if err := os.WriteFile(bad, []byte(strings.Repeat("not a duckdb file ", 1000)), 0o644); err != nil {
				t.Fatal(err)
			}
			// A healthy open segment next to it still reopens.
			clock.Set(time.Date(2026, 5, 12, 16, 30, 0, 0, time.UTC))
			mgr = restart(t, mgr, cat, dir, clock)
			if err := mgr.Flush(ctx, wideEvents(clock.Now(), "now", 3)); err != nil {
				t.Fatal(err)
			}
			mgr = restart(t, mgr, cat, dir, clock)
			rec, err := segments.RecoverAll(ctx, mgr)
			if err != nil {
				t.Fatalf("recover stopped on a failed late seal: %v", err)
			}
			if len(rec.LateSealed) != 0 {
				t.Errorf("LateSealed = %v, want none", rec.LateSealed)
			}
			if _, err := os.Stat(bad); err != nil {
				t.Errorf("the file was not left in place: %v", err)
			}
			rows, ok, err := mgr.QueryActive(ctx, mgr.CurrentSegmentID(), "SELECT 1")
			if err == nil && rows != nil {
				_ = rows.Close()
			}
			if !ok {
				t.Error("the open segment was not reopened")
			}
		})
	}
}

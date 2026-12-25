package segments_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// lateLeftover is a restarted manager whose 13:00 window is sealed (a-0)
// and whose reserved file late-1 holds b-0, b-1 and already-late.
func lateLeftover(t *testing.T) (m *segments.Manager, cat *catalog.Catalog, dir, lid, path string, clock *fakeClock) {
	t.Helper()
	clock = &fakeClock{}
	clock.Set(at(13, 30, 0))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	m = restart(t, mgr, cat, dir, clock)
	lid, err := segments.ReserveLateFile(context.Background(), m, lateWindow, plantB(t, dir, lateWindow, 2))
	if err != nil {
		t.Fatal(err)
	}
	return m, cat, dir, lid, filepath.Join(dir, "segments", "active", lid+".duckdb.b"), clock
}

func restartLogged(t *testing.T, mgr *segments.Manager, cat *catalog.Catalog, dir string, clock *fakeClock) (*segments.Manager, *syncBuffer) {
	t.Helper()
	_ = mgr.Close()
	buf := &syncBuffer{}
	m, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: clock.Now, Logger: slog.New(slog.NewTextHandler(buf, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m, buf
}

// #418: an import takes the id of leftover files whose copy check is
// queued, and the count the check compares with is the files' own. The
// files are sealed under a new id, not removed as copies.
func TestImport418_CopyCheckQueued(t *testing.T) {
	for _, parquet := range []bool{false, true} {
		t.Run(map[bool]string{false: "row count", true: "parquet"}[parquet], func(t *testing.T) {
			ctx := context.Background()
			mgr, cat, dir, clock := lateClosed(t)
			id, ref := windowID(14)+"-late-1", ""
			if err := cat.DeleteSegment(ctx, id); err != nil {
				t.Fatal(err)
			}
			if parquet {
				// One event, like the files.
				ref = latePath(dir, id)
				data, err := os.ReadFile(latePath(dir, windowID(14)))
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(ref, data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			m := restart(t, mgr, cat, dir, clock)
			segments.EnqueueCopyCheck(m, id, ref, 1)
			if !importRow(cat, dir, id, 1) {
				t.Fatal("import refused")
			}
			segments.DrainQueue(ctx, m, nil)
			wantSealedRaws(t, cat, "a", "b")
			wantImported(t, cat, id, catalog.StateRehydrated)
		})
	}
}

// #418: a WAL lies beside a reserved late file whose id has an import's
// row. The row does not say that the file is sealed, so the file still
// goes back to its old name and the WAL replays into it.
func TestImport418_StrayWALBesideReservedFile(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(13, 30, 0))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	_ = mgr.Close()
	const lid = lateWindow + "-late-1"
	path := plantB(t, dir, lateWindow, 2)
	if _, err := os.Stat(path + ".wal"); err != nil {
		t.Fatalf("the events are not in a WAL: %v", err)
	}
	if err := os.Rename(path, filepath.Join(filepath.Dir(path), lid+".duckdb.b")); err != nil {
		t.Fatal(err)
	}
	if !importRow(cat, dir, lid, 3) {
		t.Fatal("import refused")
	}
	if _, err := segments.RecoverAll(ctx, restart(t, mgr, cat, dir, clock)); err != nil {
		t.Fatal(err)
	}
	wantSealedRaws(t, cat, "a-0", "already-late", "b-0", "b-1")
	wantImported(t, cat, lid, catalog.StateRehydrated)
}

// #418: a seal finds an identical Parquet at its path, and an import has
// taken the id. The seal is not finished under the import's row.
func TestImport418_IdenticalParquetInTheWay(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, cat, dir := newTestManager(t, clock)
	id := windowID(14)
	flushRaw(t, mgr, clock.Now(), "a")
	segments.SetClockHooks(mgr, segments.ClockHooks{PlaceParquet: func(final string) {
		if final != latePath(dir, id) {
			return
		}
		data, err := os.ReadFile(filepath.Join(dir, "segments", "tmp", "segment-"+id+".parquet.tmp"))
		if err == nil {
			err = os.WriteFile(final, data, 0o644)
		}
		if err == nil {
			err = cat.DeleteSegment(ctx, id)
		}
		if err != nil || !importRow(cat, dir, id, 1) {
			t.Errorf("setting up the import: %v", err)
		}
	}})
	clock.Set(at(16, 0, 0))
	_, _ = mgr.SealOnce(ctx)
	segments.DrainQueue(ctx, mgr, nil)
	wantSealedRaws(t, cat, "a")
	wantImported(t, cat, id, catalog.StateRehydrated)
}

// #418: a reserved late file that this server has sealed but that cannot
// be read moves to orphans/, so it does not fail every later seal.
func TestImport418_UnreadableSealedReservedFile(t *testing.T) {
	ctx := context.Background()
	m, cat, dir, lid, path, clock := lateLeftover(t)
	segments.EnqueueSealReserved(m, lateWindow, lid, path)
	segments.DrainQueue(ctx, m, nil)
	want := []string{"a-0", "already-late", "b-0", "b-1"}
	wantSealedRaws(t, cat, want...)
	_ = m.Close()
	if err := os.WriteFile(path, []byte(strings.Repeat("not a duckdb file ", 1000)), 0o644); err != nil {
		t.Fatal(err)
	}
	m, logs := restartLogged(t, m, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, m); err != nil {
		t.Fatal(err)
	}
	if n := m.QueueLen(); n != 0 {
		t.Errorf("%d jobs left, want none", n)
	}
	if got := orphanNames(t, dir); len(got) != 1 || got[0] != filepath.Base(path) {
		t.Errorf("orphans/ holds %v, want %s", got, filepath.Base(path))
	}
	if got := logs.lines("a reserved late file cannot be read"); len(got) != 1 || !strings.Contains(got[0], "level=ERROR") {
		t.Errorf("logged %v, want one error", got)
	}
	wantSealedRaws(t, cat, want...)
}

// A count that fails for another reason than the file leaves it queued.
func TestImport418_CountInterrupted(t *testing.T) {
	m, _, dir, lid, path, _ := lateLeftover(t)
	ctx := context.Background()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	segments.EnqueueSealReserved(m, lateWindow, lid, path)
	segments.DrainQueue(ctx, m, nil)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(ctx)
	segments.SetDiskHooks(m, segments.DiskHooks{GetSegment: func(string) error { cancel(); return nil }})
	segments.EnqueueSealReserved(m, lateWindow, lid, path)
	segments.DrainQueue(cctx, m, nil)
	_ = m.Close()
	if _, err := os.Stat(path); err != nil {
		t.Errorf("the file: %v", err)
	}
	if got := orphanNames(t, dir); len(got) != 0 {
		t.Errorf("orphans/ holds %v, want nothing", got)
	}
}

// #418: a sealed Parquet that an earlier build left under an import's id
// is logged at each start. While leftover files with the id are queued
// the log does not say to rename it, and a renamed one is found.
func TestImport418_SealedParquetUnderImport(t *testing.T) {
	const msg, advice = "a sealed Parquet has the id of an imported segment", "rename it to"
	ctx := context.Background()
	m, cat, dir, lid, path, clock := lateLeftover(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	segments.EnqueueSealReserved(m, lateWindow, lid, path)
	segments.DrainQueue(ctx, m, nil)
	if err := cat.DeleteSegment(ctx, lid); err != nil {
		t.Fatal(err)
	}
	if !importRow(cat, dir, lid, 3) {
		t.Fatal("import refused")
	}
	wantSealedRaws(t, cat, "a-0")

	m, logs := restartLogged(t, m, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, m); err != nil {
		t.Fatal(err)
	}
	if got := logs.lines(msg); len(got) != 1 || !strings.Contains(got[0], "level=ERROR") ||
		!strings.Contains(got[0], latePath(dir, lid)) || !strings.Contains(got[0], advice) {
		t.Errorf("logged %v, want one error that names the file and how to recover it", got)
	}

	// Following the advice.
	_ = m.Close()
	const free = lateWindow + "-late-2"
	if err := os.Rename(latePath(dir, lid), latePath(dir, free)); err != nil {
		t.Fatal(err)
	}
	m, logs = restartLogged(t, m, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, m); err != nil {
		t.Fatal(err)
	}
	wantSealedRaws(t, cat, "a-0", "already-late", "b-0", "b-1")
	if got := logs.lines(msg); len(got) != 0 {
		t.Errorf("logged %v after the rename", got)
	}

	// The same Parquet with its source file still there.
	_ = m.Close()
	if err := cat.DeleteSegment(ctx, free); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(latePath(dir, free), latePath(dir, lid)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	m, logs = restartLogged(t, m, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, m); err != nil {
		t.Fatal(err)
	}
	if got := logs.lines(msg); len(got) != 1 || strings.Contains(got[0], advice) || !strings.Contains(got[0], "do not rename") {
		t.Errorf("logged %v, want no advice to rename", got)
	}
	wantSealedRaws(t, cat, "a-0", "already-late", "b-0", "b-1")

	// Its source file has the new late id already, and Logpond stopped
	// before that seal ended.
	_ = m.Close()
	if err := cat.DeleteSegment(ctx, free); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(latePath(dir, free)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), free+".duckdb.b"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	m, logs = restartLogged(t, m, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, m); err != nil {
		t.Fatal(err)
	}
	if got := logs.lines(msg); len(got) != 1 || strings.Contains(got[0], advice) {
		t.Errorf("logged %v with the source under %s, want no advice to rename", got, free)
	}
	wantSealedRaws(t, cat, "a-0", "already-late", "b-0", "b-1")
}

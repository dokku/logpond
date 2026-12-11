package segments_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// #229 PR review: the seal's backstops and recovery cases.

// sealedWithLate returns the raw lines in 13:00's late Parquets.
func sealedWithLate(t *testing.T, dir string) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	entries, _ := os.ReadDir(filepath.Join(dir, "segments", "sealed"))
	for _, en := range entries {
		if strings.HasPrefix(en.Name(), "segment-"+w13+"-late-") {
			for raw := range parquetRows(t, filepath.Join(dir, "segments", "sealed", en.Name())) {
				out[raw] = true
			}
		}
	}
	return out
}

func orphanNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, _ := os.ReadDir(filepath.Join(dir, "orphans"))
	var out []string
	for _, en := range entries {
		out = append(out, en.Name())
	}
	return out
}

// A seal whose Parquet path is already taken by another Parquet never
// replaces it, and never takes the segment's rows for a copy of it,
// whatever the counts: they are sealed late. This is reachable when a
// window's Parquet is on disk while its row is still active or missing
// (a registration deferred on a full disk, a restore by hand) and the
// window takes writes.
func TestClockBack_SealNeverReplacesParquet(t *testing.T) {
	for _, raws := range [][]string{{"c-0"}, {"c-0", "c-1"}} {
		t.Run(fmt.Sprintf("%d events", len(raws)), func(t *testing.T) {
			ctx := context.Background()
			e := newDiskEnv(t, 10*gib)
			e.flushAt(t, at(13, 30, 0), "a-0")
			e.clock.Set(at(14, 30, 0))
			if _, err := e.mgr.SealOnce(ctx); err != nil {
				t.Fatal(err)
			}
			before := fileBytes(t, windowParquet(e.dir))
			if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateActive); err != nil {
				t.Fatal(err)
			}
			for i, r := range raws {
				e.flushAt(t, at(13, 40+i, 0), r)
			}
			e.clock.Set(at(15, 1, 0))
			if _, err := e.mgr.SealOnce(ctx); err != nil {
				t.Fatal(err)
			}
			segments.DrainQueue(ctx, e.mgr, nil)
			if !bytes.Equal(fileBytes(t, windowParquet(e.dir)), before) {
				t.Fatal("the window's Parquet was replaced")
			}
			row, err := e.cat.GetSegment(ctx, w13)
			if err != nil || row.State != catalog.StateSealed || row.RowCount != 1 {
				t.Fatalf("window row %+v err=%v, want it registered sealed from its Parquet", row, err)
			}
			late := sealedWithLate(t, e.dir)
			for _, r := range raws {
				if !late[r] {
					t.Fatalf("%s is in no late Parquet: %v", r, late)
				}
			}
			if o := orphanNames(t, e.dir); len(o) != 0 {
				t.Fatalf("orphans %v, want none", o)
			}
		})
	}
}

// A Parquet at the seal's path identical to its export finishes the
// seal.
func TestClockBack_IdenticalParquetFinishesSeal(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.clock.Set(at(14, 30, 0))
	tmp := filepath.Join(e.dir, "segments", "tmp", "segment-"+w13+".parquet.tmp")
	segments.SetClockHooks(e.mgr, segments.ClockHooks{PlaceParquet: func(final string) {
		if err := os.WriteFile(final, fileBytes(t, tmp), 0o644); err != nil {
			t.Error(err)
		}
	}})
	sealed, err := e.mgr.SealOnce(ctx)
	if err != nil || fmt.Sprint(sealed) != "["+w13+"]" {
		t.Fatalf("sealed %v %v", sealed, err)
	}
	if s := rowState(t, e.cat, w13); s != catalog.StateSealed {
		t.Fatalf("row %s", s)
	}
	for _, n := range activeNames(t, e.dir) {
		if strings.HasPrefix(n, w13) {
			t.Fatalf("left %s", n)
		}
	}
	if e.mgr.QueueLen() != 0 {
		t.Fatal("handed off an identical export")
	}
}

// An unreadable file at the seal's path goes to orphans/ and the seal
// places its own Parquet, rather than retrying forever.
func TestClockBack_UnreadableParquetAtSealPath(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.clock.Set(at(14, 30, 0))
	var once sync.Once
	segments.SetClockHooks(e.mgr, segments.ClockHooks{PlaceParquet: func(final string) {
		once.Do(func() {
			if err := os.WriteFile(final, []byte("not a parquet"), 0o644); err != nil {
				t.Error(err)
			}
		})
	}})
	sealed, err := e.mgr.SealOnce(ctx)
	if err != nil || fmt.Sprint(sealed) != "["+w13+"]" {
		t.Fatalf("sealed %v %v", sealed, err)
	}
	if got := parquetRows(t, windowParquet(e.dir)); len(got) != 1 {
		t.Fatalf("window Parquet %v, want a-0", got)
	}
	if o := orphanNames(t, e.dir); fmt.Sprint(o) != "[segment-"+w13+".parquet]" {
		t.Fatalf("orphans %v", o)
	}
}

// An unreadable Parquet found at startup goes to orphans/; the start
// goes on.
func TestClockBack_UnreadableParquetAtStartup(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	_ = e.mgr.Close()
	if err := os.WriteFile(filepath.Join(e.dir, "segments", "sealed", "segment-"+windowID(10)+".parquet"), []byte("junk"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(windowParquet(e.dir), []byte("junk"), 0o644); err != nil {
		t.Fatal(err)
	}
	rec := e.restartAt(t, at(13, 35, 0))
	if len(rec.Queued) != 0 {
		t.Fatalf("queued %v; the active window's files should reopen", rec.Queued)
	}
	if o := orphanNames(t, e.dir); len(o) != 2 {
		t.Fatalf("orphans %v, want both junk files", o)
	}
	if n := e.countOpen(t, w13); n != 1 {
		t.Fatalf("%d rows in %s, want 1", n, w13)
	}
}

// A late seal whose row insert fails takes its Parquet back, so the
// retry seals without a restart.
func TestClockBack_LateSealRetriesAfterInsertFailure(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flush13(t, "a", 3)
	e.restart(t)
	if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateLost); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(at(14, 30, 0))
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	var fails atomic.Int32
	segments.SetClockHooks(e.mgr, segments.ClockHooks{LateInsert: func(string) error {
		if fails.Add(1) == 1 {
			return errors.New("injected insert failure")
		}
		return nil
	}})
	segments.DrainQueue(ctx, e.mgr, nil)
	e.clock.Set(at(14, 40, 0))
	segments.DrainQueue(ctx, e.mgr, nil)
	if fails.Load() < 2 {
		t.Fatalf("%d inserts, want the failed one retried", fails.Load())
	}
	if e.mgr.QueueLen() != 0 {
		t.Fatalf("%d jobs left", e.mgr.QueueLen())
	}
	segs, _ := e.cat.ListSegments(ctx)
	var rows int64
	for _, s := range segs {
		if strings.HasPrefix(s.ID, w13+"-late-") && s.State == catalog.StateSealed {
			rows += s.RowCount
		}
	}
	if rows != 3 {
		t.Fatalf("%d rows sealed late, want 3", rows)
	}
	for _, n := range activeNames(t, e.dir) {
		if strings.HasPrefix(n, w13) {
			t.Fatalf("left %s", n)
		}
	}
}

// A Flush inside the window while its seal hands the files off goes to
// a late segment and never opens the handed-off files.
func TestClockBack_FlushDuringHandOff(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.clock.Set(at(14, 30, 0))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(at(13, 40, 0))
	if err := segments.OpenSegment(ctx, e.mgr, w13); err != nil {
		t.Fatal(err)
	}
	e.flushAt(t, at(13, 40, 0), "c-0")
	e.clock.Set(at(15, 1, 0))
	var flushErr error
	var opened []string
	segments.SetClockHooks(e.mgr, segments.ClockHooks{HandOff: func(string) {
		segments.SetDiskHooks(e.mgr, segments.DiskHooks{OpenFile: func(path string) error {
			opened = append(opened, filepath.Base(path))
			return nil
		}})
		e.clock.Set(at(13, 50, 0))
		flushErr = e.tryFlush("d-0")
		e.clock.Set(at(15, 1, 0))
	}})
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if flushErr != nil {
		t.Fatalf("Flush during the hand-off: %v", flushErr)
	}
	if fmt.Sprint(opened) != "["+late1+".duckdb]" {
		t.Fatalf("opened %v, want only the late segment", opened)
	}
	if n := e.countOpen(t, late1); n != 1 {
		t.Fatalf("%d rows in %s, want d-0", n, late1)
	}
}

// A live late segment with no row, next to a stray window WAL, is
// reopened, never renamed back to the window's B.
func TestClockBack_LiveLateWithStrayWindowWAL(t *testing.T) {
	ctx := context.Background()
	e, _ := jumpBack(t)
	e.flushAt(t, at(13, 40, 0), "c-0")
	_ = e.mgr.Close()
	if err := e.cat.DeleteSegment(ctx, late1); err != nil {
		t.Fatal(err)
	}
	wal := filepath.Join(e.dir, "segments", "active", w13+".duckdb.b.wal")
	if err := os.WriteFile(wal, []byte("stray"), 0o644); err != nil {
		t.Fatal(err)
	}
	e.restartAt(t, at(13, 45, 0))
	if n := e.countOpen(t, late1); n != 1 {
		t.Fatalf("%d rows in %s, want 1", n, late1)
	}
	if _, err := os.Stat(filepath.Join(e.dir, "segments", "active", w13+".duckdb.b")); err == nil {
		t.Fatal("the live late file was renamed back to the window's B")
	}
}

// A live late segment whose reopen is deferred for a full disk keeps its
// WAL in place.
func TestClockBack_DeferredLateReopenKeepsWAL(t *testing.T) {
	ctx := context.Background()
	e, _ := jumpBack(t)
	e.flushAt(t, at(13, 40, 0), "c-0")
	_ = e.mgr.Close()
	wal := filepath.Join(e.dir, "segments", "active", late1+".duckdb.wal")
	if err := os.WriteFile(wal, []byte("rows"), 0o644); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(at(13, 45, 0))
	e.mgr = e.newManager(t)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{OpenFile: func(path string) error {
		if filepath.Base(path) == late1+".duckdb" {
			return syscall.ENOSPC
		}
		return nil
	}})
	rec, err := e.mgr.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rec.OpenPending) != "["+late1+"]" {
		t.Fatalf("open pending %v", rec.OpenPending)
	}
	if _, err := os.Stat(wal); err != nil {
		t.Fatalf("the deferred late segment's WAL moved: %v (orphans %v)", err, orphanNames(t, e.dir))
	}
	_ = os.Remove(wal)
}

// windowWithoutRow seals 13:00 and deletes its row, so the next start
// registers its Parquet as an unknown sealed one.
func windowWithoutRow(t *testing.T) (*diskEnv, []byte) {
	t.Helper()
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.clock.Set(at(14, 30, 0))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	_ = e.mgr.Close()
	if err := e.cat.DeleteSegment(ctx, w13); err != nil {
		t.Fatal(err)
	}
	return e, fileBytes(t, windowParquet(e.dir))
}

// A start that cannot open inspectParquet's in-memory instance fails as
// before; a good Parquet is never orphaned for it (#229 R2-1).
func TestClockBack_InspectOpenFailureKeepsParquet(t *testing.T) {
	e, before := windowWithoutRow(t)
	defer segments.SetInspectOpen(func(context.Context) error {
		return errors.New("injected: out of memory")
	})()
	e.mgr = e.newManager(t)
	if _, err := e.mgr.Recover(context.Background()); err == nil {
		t.Fatal("Recover succeeded; want the open failure to fail the start")
	}
	if !bytes.Equal(fileBytes(t, windowParquet(e.dir)), before) {
		t.Fatal("the window's Parquet moved or changed")
	}
	if o := orphanNames(t, e.dir); len(o) != 0 {
		t.Fatalf("orphans %v, want none", o)
	}
}

// A start cancelled while it reads a Parquet fails as before; the
// Parquet is never orphaned for it (#229 R2-1).
func TestClockBack_CancelledInspectKeepsParquet(t *testing.T) {
	e, before := windowWithoutRow(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer segments.SetInspectOpen(func(context.Context) error {
		cancel()
		return nil
	})()
	e.mgr = e.newManager(t)
	if _, err := e.mgr.Recover(ctx); err == nil {
		t.Fatal("Recover succeeded; want the cancellation to fail the start")
	}
	if !bytes.Equal(fileBytes(t, windowParquet(e.dir)), before) {
		t.Fatal("the window's Parquet moved or changed")
	}
	if o := orphanNames(t, e.dir); len(o) != 0 {
		t.Fatalf("orphans %v, want none", o)
	}
}

// A seal that cannot open inspectParquet's instance, with another
// Parquet at its path, is retried; that Parquet is never orphaned
// (#229 R2-1).
func TestClockBack_SealInspectOpenFailureKeepsParquet(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.clock.Set(at(14, 30, 0))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	before := fileBytes(t, windowParquet(e.dir))
	if err := e.cat.UpdateSegmentState(ctx, w13, catalog.StateActive); err != nil {
		t.Fatal(err)
	}
	e.flushAt(t, at(13, 40, 0), "c-0")
	e.clock.Set(at(15, 1, 0))
	undo := segments.SetInspectOpen(func(context.Context) error {
		return errors.New("injected: out of memory")
	})
	sealed, _ := e.mgr.SealOnce(ctx)
	undo()
	if len(sealed) != 0 {
		t.Fatalf("sealed %v; want the seal to fail and be retried", sealed)
	}
	if !bytes.Equal(fileBytes(t, windowParquet(e.dir)), before) {
		t.Fatal("the window's Parquet moved or changed")
	}
	if o := orphanNames(t, e.dir); len(o) != 0 {
		t.Fatalf("orphans %v, want none", o)
	}
	if s := rowState(t, e.cat, w13); s != catalog.StateActive {
		t.Fatalf("row %s, want still active", s)
	}
}

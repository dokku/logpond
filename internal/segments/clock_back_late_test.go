package segments_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #229: the clock goes back into a window that has already sealed. Its
// events go to a late segment, <window>-late-<n>, and the window's row
// and Parquet are never touched.

const clockMsg = "the clock is inside a window that has already sealed; writing its events to a late segment"

var late1 = w13 + "-late-1"

// jumpBack writes a-0 into 13:00 and b-0 into 14:00, seals 13:00 at
// 14:30, and sets the clock back to 13:40. Warnings go to the returned
// buffer.
func jumpBack(t *testing.T) (*diskEnv, *syncBuffer) {
	t.Helper()
	buf := &syncBuffer{}
	e := newDiskEnv(t, 10*gib)
	e.logger = slog.New(slog.NewTextHandler(buf, nil))
	e.restart(t)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.flushAt(t, at(14, 30, 0), "b-0")
	if sealed, err := e.mgr.SealOnce(context.Background()); err != nil || fmt.Sprint(sealed) != "["+w13+"]" {
		t.Fatalf("first seal: %v %v", sealed, err)
	}
	// A pass still running would make the next flush skip its own (#405).
	segments.WaitForShrink(e.mgr)
	e.clock.Set(at(13, 40, 0))
	return e, buf
}

// restartAt closes the manager, sets the clock and recovers.
func (e *diskEnv) restartAt(t *testing.T, now time.Time) segments.RecoverResult {
	t.Helper()
	_ = e.mgr.Close()
	e.clock.Set(now)
	e.mgr = e.newManager(t)
	rec, err := e.mgr.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func windowParquet(dir string) string {
	return filepath.Join(dir, "segments", "sealed", "segment-"+w13+".parquet")
}

func fileBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func rowState(t *testing.T, cat *catalog.Catalog, id string) string {
	t.Helper()
	row, err := cat.GetSegment(context.Background(), id)
	if err != nil {
		return "err:" + err.Error()
	}
	return row.State
}

// checkLateParquet checks that late id lid's Parquet holds exactly raws,
// each marked late for 13:00.
func checkLateParquet(t *testing.T, dir, lid string, raws ...string) {
	t.Helper()
	got := parquetRows(t, latePath(dir, lid))
	if len(got) != len(raws) {
		t.Fatalf("%s holds %v, want %v", lid, got, raws)
	}
	for _, r := range raws {
		attrs, ok := got[r]
		if !ok || !strings.Contains(attrs, `"logpond_late":true`) || !strings.Contains(attrs, w13) {
			t.Fatalf("%s: %s = %q, want it marked late for %s", lid, r, attrs, w13)
		}
	}
}

func TestClockBack_WarnsAndCountsOnce(t *testing.T) {
	e, buf := jumpBack(t)
	e.flushAt(t, at(13, 40, 0), "c-0")
	e.flushAt(t, at(13, 41, 0), "c-1")
	lines := buf.lines(clockMsg)
	if len(lines) != 1 {
		t.Fatalf("%d warnings, want 1: %v", len(lines), lines)
	}
	for _, want := range []string{"id=" + w13, "late_id=" + late1, "row_state=sealed", "newest_window=202605121400"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("warning %q lacks %s", lines[0], want)
		}
	}
	if n := e.obs.reopened.Load(); n != 1 {
		t.Fatalf("counted %d reopens, want 1", n)
	}
	if n := e.countOpen(t, late1); n != 2 {
		t.Fatalf("%d rows in %s, want 2", n, late1)
	}
	// The disk forecast counts the late segment as the current window's,
	// from the window's start, and the 14:00 segment as pending.
	st := e.mgr.DiskState()
	if st.Current != st.Files[late1] || st.Current == 0 {
		t.Fatalf("Current %d, want the late segment's %d (files %v)", st.Current, st.Files[late1], st.Files)
	}
	if st.Elapsed != 41*time.Minute {
		t.Fatalf("Elapsed %s, want 41m", st.Elapsed)
	}
	if st.Pending < st.Files[windowID(14)] {
		t.Fatalf("Pending %d, want at least 14:00's %d", st.Pending, st.Files[windowID(14)])
	}
}

// A window whose files are gone with no later window (deleted by hand,
// then a restart in the same hour) is not the clock: a neutral line, not
// counted.
func TestClockBack_NotWritableWithoutLaterWindow(t *testing.T) {
	buf := &syncBuffer{}
	e := newDiskEnv(t, 10*gib)
	e.logger = slog.New(slog.NewTextHandler(buf, nil))
	e.flushAt(t, at(13, 30, 0), "a-0")
	_ = e.mgr.Close()
	for _, suffix := range []string{".duckdb", ".duckdb.wal", ".duckdb.b", ".duckdb.b.wal"} {
		_ = os.Remove(filepath.Join(e.dir, "segments", "active", w13+suffix))
	}
	rec := e.restartAt(t, at(13, 35, 0))
	if fmt.Sprint(rec.LostMarked) != "["+w13+"]" {
		t.Fatalf("lost %v", rec.LostMarked)
	}
	e.flushAt(t, at(13, 36, 0), "c-0")
	if n := e.countOpen(t, late1); n != 1 {
		t.Fatalf("%d rows in %s, want 1", n, late1)
	}
	if got := buf.lines(clockMsg); len(got) != 0 {
		t.Fatalf("clock warning without a later window: %v", got)
	}
	if got := buf.lines("the current window is not writable"); len(got) != 1 {
		t.Fatalf("neutral lines %v, want 1", got)
	}
	if n := e.obs.reopened.Load(); n != 0 {
		t.Fatalf("counted %d, want 0", n)
	}
	if s := rowState(t, e.cat, w13); s != catalog.StateLost {
		t.Fatalf("window row %s, want it kept lost", s)
	}
}

func TestClockBack_WindowRowStates(t *testing.T) {
	for _, state := range []string{catalog.StateSealed, catalog.StateArchived, catalog.StateRehydrated, catalog.StateLost} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			e, _ := jumpBack(t)
			if state != catalog.StateSealed {
				if err := e.cat.UpdateSegmentState(ctx, w13, state); err != nil {
					t.Fatal(err)
				}
			}
			before := fileBytes(t, windowParquet(e.dir))
			e.flushAt(t, at(13, 40, 0), "c-0")
			if _, err := os.Stat(filepath.Join(e.dir, "segments", "active", w13+".duckdb")); err == nil {
				t.Fatal("the window's own file was opened")
			}
			e.clock.Set(at(15, 1, 0))
			if _, err := e.mgr.SealOnce(ctx); err != nil {
				t.Fatal(err)
			}
			if s := rowState(t, e.cat, w13); s != state {
				t.Fatalf("window row %s, want %s", s, state)
			}
			if !bytes.Equal(fileBytes(t, windowParquet(e.dir)), before) {
				t.Fatal("the window's Parquet changed")
			}
			checkLateParquet(t, e.dir, late1, "c-0")
			if e.obs.reopened.Load() != 1 {
				t.Fatalf("counted %d, want 1", e.obs.reopened.Load())
			}
		})
	}
}

func TestClockBack_WhileWindowSeals(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.flushAt(t, at(14, 30, 0), "b-0")
	entered := make(chan struct{})
	block := make(chan struct{})
	segments.SetTestHooks(e.mgr, segments.TestHooks{AfterExport: func(id string) {
		if id == w13 {
			close(entered)
			<-block
		}
	}})
	done := make(chan error, 1)
	go func() { _, err := e.mgr.SealOnce(ctx); done <- err }()
	<-entered
	e.clock.Set(at(13, 40, 0))
	if err := e.tryFlush("c-0"); err != nil {
		close(block)
		<-done
		t.Fatalf("Flush while the window seals: %v", err)
	}
	if n := e.countOpen(t, late1); n != 1 {
		t.Fatalf("%d rows in %s, want 1", n, late1)
	}
	close(block)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	e.clock.Set(at(15, 1, 0))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got := parquetRows(t, windowParquet(e.dir)); len(got) != 1 {
		t.Fatalf("window Parquet %v, want a-0 only", got)
	}
	checkLateParquet(t, e.dir, late1, "c-0")
}

// The current window starts sealing between Flush resolving it and the
// insert: the batch is written to the late segment, not failed.
func TestClockBack_SealStartsDuringFlush(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.flushAt(t, at(14, 30, 0), "b-0")
	e.clock.Set(at(13, 40, 0))
	// 13:00 is still open: the clock goes back before it seals.
	entered := make(chan struct{})
	block := make(chan struct{})
	done := make(chan error, 1)
	var once sync.Once
	segments.SetTestHooks(e.mgr, segments.TestHooks{
		AfterResolve: func([]string) {
			once.Do(func() {
				e.clock.Set(at(14, 30, 0))
				go func() { _, err := e.mgr.SealOnce(ctx); done <- err }()
				<-entered
				e.clock.Set(at(13, 40, 0))
			})
		},
		AfterExport: func(id string) {
			if id == w13 {
				close(entered)
				<-block
			}
		},
	})
	err := e.tryFlush("c-0")
	close(block)
	if serr := <-done; serr != nil {
		t.Fatal(serr)
	}
	if err != nil {
		t.Fatalf("Flush failed instead of writing to the late segment: %v", err)
	}
	if n := e.countOpen(t, late1); n != 1 {
		t.Fatalf("%d rows in %s, want 1", n, late1)
	}
}

func TestClockBack_RestartKeepsLateSegment(t *testing.T) {
	ctx := context.Background()
	e, _ := jumpBack(t)
	e.flushAt(t, at(13, 40, 0), "c-0")
	rec := e.restartAt(t, at(13, 45, 0))
	if len(rec.Queued) != 0 || len(rec.LostMarked) != 0 {
		t.Fatalf("recover %+v, want the late segment reopened", rec)
	}
	e.flushAt(t, at(13, 46, 0), "c-1")
	if n := e.countOpen(t, late1); n != 2 {
		t.Fatalf("%d rows in %s, want 2", n, late1)
	}
	if e.obs.reopened.Load() != 1 {
		t.Fatalf("counted %d, want only the first open", e.obs.reopened.Load())
	}
	// A restart after the window closed reopens it, and the next pass
	// seals it.
	rec = e.restartAt(t, at(15, 1, 0))
	if len(rec.Queued) != 0 || len(rec.LostMarked) != 0 {
		t.Fatalf("recover %+v", rec)
	}
	sealed, err := e.mgr.SealOnce(ctx)
	if err != nil || !strings.Contains(fmt.Sprint(sealed), late1) {
		t.Fatalf("sealed %v %v, want %s", sealed, err, late1)
	}
	checkLateParquet(t, e.dir, late1, "c-0", "c-1")
	if s := rowState(t, e.cat, w13); s != catalog.StateSealed {
		t.Fatalf("window row %s", s)
	}
}

func TestClockBack_TwiceIntoSameWindow(t *testing.T) {
	ctx := context.Background()
	e, buf := jumpBack(t)
	e.flushAt(t, at(13, 40, 0), "c-0")
	e.clock.Set(at(15, 1, 0))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	e.flushAt(t, at(13, 50, 0), "d-0")
	late2 := w13 + "-late-2"
	if n := e.countOpen(t, late2); n != 1 {
		t.Fatalf("%d rows in %s, want 1", n, late2)
	}
	e.clock.Set(at(15, 10, 0))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	checkLateParquet(t, e.dir, late1, "c-0")
	checkLateParquet(t, e.dir, late2, "d-0")
	if n := len(buf.lines(clockMsg)); n != 2 || e.obs.reopened.Load() != 2 {
		t.Fatalf("%d warnings, %d counted, want 2 each", n, e.obs.reopened.Load())
	}
}

func TestClockBack_ConcurrentFirstFlushes(t *testing.T) {
	e, buf := jumpBack(t)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- e.tryFlush(fmt.Sprintf("c-%d", i))
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var lates []string
	for _, id := range segments.StateOf(e.mgr).Active {
		if strings.HasPrefix(id, w13) {
			lates = append(lates, id)
		}
	}
	if fmt.Sprint(lates) != "["+late1+"]" {
		t.Fatalf("open %v, want one late segment", lates)
	}
	if n := len(buf.lines(clockMsg)); n != 1 || e.obs.reopened.Load() != 1 {
		t.Fatalf("%d warnings, %d counted, want 1 each", n, e.obs.reopened.Load())
	}
}

// Once the late segment is open, flushes read no catalog row.
func TestClockBack_NoCatalogReadOnHotPath(t *testing.T) {
	e, _ := jumpBack(t)
	var lookups atomic.Int32
	segments.SetClockHooks(e.mgr, segments.ClockHooks{WindowLookup: func(string) { lookups.Add(1) }})
	for i := 0; i < 100; i++ {
		if err := e.tryFlush(fmt.Sprintf("c-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if n := lookups.Load(); n > 1 {
		t.Fatalf("%d catalog reads for 100 flushes, want at most 1", n)
	}
}

// The window the clock was in before it went back is shrunk while it is
// ahead of the clock, and gets its full limit back once the clock
// reaches it.
func TestClockBack_AheadSegmentShrunkAndRestored(t *testing.T) {
	e, _ := jumpBack(t)
	w14 := windowID(14)
	e.flushAt(t, at(13, 40, 0), "c-0")
	segments.WaitForShrink(e.mgr)
	if !segments.IsAheadShrunk(e.mgr, w14) || segments.Conn(e.mgr, w14).MemoryLimit() == "128MB" {
		t.Fatalf("14:00 not shrunk while ahead: limit %s", segments.Conn(e.mgr, w14).MemoryLimit())
	}
	e.flushAt(t, at(14, 5, 0), "d-0")
	segments.WaitForShrink(e.mgr)
	if segments.IsAheadShrunk(e.mgr, w14) || segments.Conn(e.mgr, w14).MemoryLimit() != "128MB" {
		t.Fatalf("14:00 limit %s once current, want 128MB", segments.Conn(e.mgr, w14).MemoryLimit())
	}
}

// After a restart mid-window the forecast still projects from the
// window's start.
func TestClockBack_ElapsedAfterRestart(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 10, 0), "a-0")
	e.restartAt(t, at(13, 50, 0))
	e.flushAt(t, at(13, 50, 0), "a-1")
	if st := e.mgr.DiskState(); st.Elapsed != 50*time.Minute {
		t.Fatalf("Elapsed %s, want 50m", st.Elapsed)
	}
}

func TestClockBack_CrashPoints(t *testing.T) {
	ctx := context.Background()
	activeFile := func(e *diskEnv, name string) string { return filepath.Join(e.dir, "segments", "active", name) }

	t.Run("row without files", func(t *testing.T) {
		e, _ := jumpBack(t)
		e.flushAt(t, at(13, 40, 0), "c-0")
		_ = e.mgr.Close()
		for _, s := range []string{".duckdb", ".duckdb.wal", ".duckdb.b", ".duckdb.b.wal"} {
			_ = os.Remove(activeFile(e, late1+s))
		}
		rec := e.restartAt(t, at(13, 45, 0))
		if fmt.Sprint(rec.LostMarked) != "["+late1+"]" {
			t.Fatalf("lost %v, want %s", rec.LostMarked, late1)
		}
		e.flushAt(t, at(13, 46, 0), "c-1")
		if n := e.countOpen(t, w13+"-late-2"); n != 1 {
			t.Fatalf("%d rows in -late-2, want 1", n)
		}
	})

	t.Run("files without row", func(t *testing.T) {
		e, _ := jumpBack(t)
		e.flushAt(t, at(13, 40, 0), "c-0")
		_ = e.mgr.Close()
		if err := e.cat.DeleteSegment(ctx, late1); err != nil {
			t.Fatal(err)
		}
		rec := e.restartAt(t, at(13, 45, 0))
		if fmt.Sprint(rec.ActiveRegistered) != "["+late1+"]" || len(rec.Queued) != 0 {
			t.Fatalf("recover %+v, want %s registered and reopened", rec, late1)
		}
		if n := e.countOpen(t, late1); n != 1 {
			t.Fatalf("%d rows in %s, want 1", n, late1)
		}
	})

	t.Run("second file only, active row", func(t *testing.T) {
		e, _ := jumpBack(t)
		e.flushAt(t, at(13, 40, 0), "c-0")
		_ = e.mgr.Close()
		_ = os.Remove(activeFile(e, late1+".duckdb"))
		_ = os.Remove(activeFile(e, late1+".duckdb.wal"))
		rec := e.restartAt(t, at(13, 45, 0))
		if len(rec.Queued) != 0 || len(rec.LostMarked) != 0 {
			t.Fatalf("recover %+v, want %s reopened", rec, late1)
		}
		if fmt.Sprint(segments.StateOf(e.mgr).Active) != "["+late1+" "+windowID(14)+"]" {
			t.Fatalf("open %v", segments.StateOf(e.mgr).Active)
		}
		if _, err := os.Stat(activeFile(e, late1+".duckdb.b")); err != nil {
			t.Fatalf("the live second file was removed: %v", err)
		}
	})

	t.Run("tombstone", func(t *testing.T) {
		e, _ := jumpBack(t)
		e.flushAt(t, at(13, 40, 0), "c-0")
		_ = e.mgr.Close()
		if err := os.Rename(activeFile(e, late1+".duckdb"), activeFile(e, late1+".duckdb.removing")); err != nil {
			t.Fatal(err)
		}
		rec := e.restartAt(t, at(15, 1, 0))
		if fmt.Sprint(rec.Tombstones) != "["+late1+"]" {
			t.Fatalf("tombstones %v", rec.Tombstones)
		}
		for _, n := range activeNames(t, e.dir) {
			if strings.HasPrefix(n, late1) {
				t.Fatalf("left %s", n)
			}
		}
	})

	t.Run("parked seal", func(t *testing.T) {
		e, _ := jumpBack(t)
		e.flushAt(t, at(13, 40, 0), "c-0")
		e.clock.Set(at(15, 1, 0))
		segments.SetDiskHooks(e.mgr, segments.DiskHooks{
			MarkSealed: func(id string, err error) error {
				if id == late1 {
					return errors.New("injected")
				}
				return err
			},
			GetSegment: func(id string) error {
				if id == late1 {
					return errors.New("injected read failure")
				}
				return nil
			},
		})
		_, _ = e.mgr.SealOnce(ctx)
		if fmt.Sprint(segments.StateOf(e.mgr).Unresolved) != "["+late1+"]" {
			t.Fatalf("state %+v", segments.StateOf(e.mgr))
		}
		// Stopped now: the late segment's files, its Parquet and its
		// active row are all there.
		_ = e.mgr.Close()
		e.clock.Set(at(15, 2, 0))
		e.mgr = e.newManager(t)
		if _, err := segments.RecoverAll(ctx, e.mgr); err != nil {
			t.Fatal(err)
		}
		if s := rowState(t, e.cat, late1); s != catalog.StateSealed {
			t.Fatalf("%s row %s, want sealed", late1, s)
		}
		checkLateParquet(t, e.dir, late1, "c-0")
		for _, n := range activeNames(t, e.dir) {
			if strings.HasPrefix(n, w13) {
				t.Fatalf("left %s", n)
			}
		}
	})

	t.Run("reserve skips a live late segment with no row", func(t *testing.T) {
		e, _ := jumpBack(t)
		e.flushAt(t, at(13, 40, 0), "c-0")
		if err := e.cat.DeleteSegment(ctx, late1); err != nil {
			t.Fatal(err)
		}
		path := activeFile(e, w13+".duckdb")
		c, err := duckdb.Open(ctx, path, "")
		if err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		lid, err := segments.ReserveLateFile(ctx, e.mgr, w13, path)
		if err != nil {
			t.Fatal(err)
		}
		if lid == late1 {
			t.Fatalf("reserved %s, the live late segment's number", lid)
		}
	})
}

// A window file opened next to its sealed row (an older Logpond, a file
// restored by hand) is sealed late, never over the window's Parquet.
func TestClockBack_SealBackstopHandsOff(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.clock.Set(at(14, 30, 0))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	before := fileBytes(t, windowParquet(e.dir))
	e.clock.Set(at(13, 40, 0))
	if err := segments.OpenSegment(ctx, e.mgr, w13); err != nil {
		t.Fatal(err)
	}
	e.flushAt(t, at(13, 40, 0), "c-0")
	e.clock.Set(at(15, 1, 0))
	sealed, err := e.mgr.SealOnce(ctx)
	if err != nil || strings.Contains(fmt.Sprint(sealed), w13) {
		t.Fatalf("sealed %v %v, want 13:00 handed off", sealed, err)
	}
	segments.DrainQueue(ctx, e.mgr, nil)
	if !bytes.Equal(fileBytes(t, windowParquet(e.dir)), before) {
		t.Fatal("the window's Parquet changed")
	}
	if s := rowState(t, e.cat, w13); s != catalog.StateSealed {
		t.Fatalf("window row %s", s)
	}
	found := false
	entries, _ := os.ReadDir(filepath.Join(e.dir, "segments", "sealed"))
	for _, en := range entries {
		if strings.HasPrefix(en.Name(), "segment-"+w13+"-late-") {
			if _, ok := parquetRows(t, filepath.Join(e.dir, "segments", "sealed", en.Name()))["c-0"]; ok {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("c-0 is in no late Parquet")
	}
}

// A seal's rollback removes only the Parquet it placed.
func TestClockBack_RollbackLeavesOtherFile(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flushAt(t, at(13, 30, 0), "a-0")
	e.clock.Set(at(14, 30, 0))
	other := []byte("not this seal's parquet")
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(id string, err error) error {
		tmp := windowParquet(e.dir) + ".other"
		if werr := os.WriteFile(tmp, other, 0o644); werr != nil {
			t.Error(werr)
		}
		if rerr := os.Rename(tmp, windowParquet(e.dir)); rerr != nil {
			t.Error(rerr)
		}
		_ = e.cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
		return errors.New("injected")
	}})
	_, _ = e.mgr.SealOnce(ctx)
	if got := fileBytes(t, windowParquet(e.dir)); !bytes.Equal(got, other) {
		t.Fatalf("the rollback removed or changed a file it did not place: %q", got)
	}
}

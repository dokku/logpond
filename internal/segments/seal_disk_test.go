package segments_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #144: the seal and recovery on a full disk, with a fake free-space
// function.

const gib = int64(1) << 30

type diskEnv struct {
	mgr      *segments.Manager
	cat      *catalog.Catalog
	dir      string
	clock    *fakeClock
	free     *atomic.Int64
	mon      *diskspace.Monitor
	retained atomic.Int32
	obs      *diskObs
	logger   *slog.Logger // nil: the default; set before restart
}

type diskObs struct {
	delayed  atomic.Int32
	pending  atomic.Int32
	reopened atomic.Int32 // #229
}

func (o *diskObs) ObserveSealDelayed(string)    { o.delayed.Add(1) }
func (o *diskObs) ObserveRemovalsPending(n int) { o.pending.Store(int32(n)) }
func (o *diskObs) ObserveWindowReopened()       { o.reopened.Add(1) }

func newDiskEnv(t *testing.T, free int64) *diskEnv {
	t.Helper()
	e := &diskEnv{clock: &fakeClock{}, free: &atomic.Int64{}, obs: &diskObs{}}
	e.clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	e.free.Store(free)
	ctx := context.Background()
	e.dir = t.TempDir()
	var err error
	e.cat, err = catalog.Open(ctx, filepath.Join(e.dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.cat.Close() })
	e.mon, err = diskspace.New(diskspace.Options{
		Dirs:  []diskspace.Dir{{Name: "data", Path: e.dir}},
		Terms: diskspace.Terms{ExpectedGrowth: 1000, SealSeconds: 1, Window: time.Hour},
		Measure: func(string) (diskspace.Usage, error) {
			return diskspace.Usage{Free: e.free.Load(), Total: 100 * gib}, nil
		},
		Device: func(string) (uint64, error) { return 1, nil },
		Now:    e.clock.Now,
	})
	if err != nil || e.mon == nil {
		t.Fatalf("monitor: %v", err)
	}
	e.mgr = e.newManager(t)
	return e
}

func (e *diskEnv) newManager(t *testing.T) *segments.Manager {
	t.Helper()
	m, err := segments.New(segments.Options{
		DataDir: e.dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: e.cat, Now: e.clock.Now, Disk: e.mon, DiskObserver: e.obs, ClockObserver: e.obs, Logger: e.logger,
		RetentionPass: func(context.Context) error { e.retained.Add(1); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	e.mon.SetSegments(m)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func (e *diskEnv) restart(t *testing.T) {
	t.Helper()
	_ = e.mgr.Close()
	e.mgr = e.newManager(t)
}

// flush13 writes n events into the 13:00 window.
func (e *diskEnv) flush13(t *testing.T, prefix string, n int) {
	t.Helper()
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: time.Date(2026, 5, 12, 13, 10, 0, i*1000, time.UTC), Source: "default", Attributes: map[string]any{}, Rest: fmt.Sprintf("%s-%d", prefix, i)}
	}
	if err := e.mgr.Flush(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
}

func (e *diskEnv) countOpen(t *testing.T, id string) int64 {
	t.Helper()
	rows, open, err := e.mgr.QueryActive(context.Background(), id, "SELECT count(*) FROM events")
	if err != nil || !open {
		t.Fatalf("query %s: open=%v err=%v", id, open, err)
	}
	defer rows.Close()
	var n int64
	rows.Next()
	if err := rows.Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

const w13 = "202605121300"

func parquet13(dir string) string {
	return filepath.Join(dir, "segments", "sealed", "segment-"+w13+".parquet")
}

func TestSeal_DelayedUntilSpaceReturns(t *testing.T) {
	e := newDiskEnv(t, gib)
	e.flush13(t, "a", 10)
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	sealed, err := e.mgr.SealOnce(context.Background())
	if err != nil || len(sealed) != 0 {
		t.Fatalf("seal with too little space: %v %v", sealed, err)
	}
	if e.retained.Load() != 1 || e.obs.delayed.Load() != 1 {
		t.Fatalf("retention passes %d, delayed %d; want 1 and 1", e.retained.Load(), e.obs.delayed.Load())
	}
	if n := e.countOpen(t, w13); n != 10 {
		t.Fatalf("the delayed segment has %d rows, want 10", n)
	}
	e.free.Store(10 * gib)
	sealed, err = e.mgr.SealOnce(context.Background())
	if err != nil || len(sealed) != 1 {
		t.Fatalf("seal once space returned: %v %v", sealed, err)
	}
	if _, err := os.Stat(parquet13(e.dir)); err != nil {
		t.Fatal(err)
	}
	if e.mon.Reserved() != 0 {
		t.Fatalf("the seal's reservation leaked: %d", e.mon.Reserved())
	}
}

// A catalog write that fails with the row still active rolls back: the
// Parquet goes, and the segment is back in m.active, thawed, searchable
// and writable, retried after its backoff.
func TestSeal_FailureRollsBackAndPutsSegmentBack(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	fail := atomic.Bool{}
	fail.Store(true)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(id string, err error) error {
		if fail.Load() {
			return errors.New("injected: database or disk is full")
		}
		return err
	}})
	e.flush13(t, "a", 10)
	// The injected error fires after a real write; undo it by putting
	// the row back to active, as a failed write would leave it.
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(id string, err error) error {
		if fail.Load() {
			_ = e.cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
			return errors.New("injected: database or disk is full")
		}
		return err
	}})
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if _, err := e.mgr.SealOnce(context.Background()); err == nil {
		t.Fatal("seal succeeded with a failing catalog write")
	}
	if _, err := os.Stat(parquet13(e.dir)); !os.IsNotExist(err) {
		t.Fatalf("Parquet left after the rollback: %v", err)
	}
	if left, _ := filepath.Glob(filepath.Join(e.dir, "segments", "tmp", "*")); len(left) != 0 {
		t.Fatalf("scratch left: %v", left)
	}
	st := segments.StateOf(e.mgr)
	if fmt.Sprint(st.Active) != "["+w13+"]" || len(st.Sealing) != 0 {
		t.Fatalf("state %+v", st)
	}
	row, _ := e.cat.GetSegment(context.Background(), w13)
	if row.State != catalog.StateActive {
		t.Fatalf("row %s", row.State)
	}
	if _, err := os.Stat(duckdb.SpillDir(filepath.Join(e.dir, "segments", "active", w13+".duckdb"))); !os.IsNotExist(err) {
		t.Fatalf("spill folder left: %v", err)
	}
	// A late event for the window is written to it.
	if err := e.mgr.Flush(context.Background(), []ingest.Event{{Timestamp: time.Date(2026, 5, 12, 13, 50, 0, 0, time.UTC), Source: "default", Attributes: map[string]any{}, Rest: "late"}}); err != nil {
		t.Fatal(err)
	}
	if n := e.countOpen(t, w13); n != 11 {
		t.Fatalf("%d rows after the rollback and a late event, want 11", n)
	}
	// In backoff: the next pass does not seal it.
	if ids := e.mgr.SealableNow(); len(ids) != 0 {
		t.Fatalf("sealable during the backoff: %v", ids)
	}
	fail.Store(false)
	e.clock.Set(time.Date(2026, 5, 12, 14, 32, 0, 0, time.UTC))
	if sealed, err := e.mgr.SealOnce(context.Background()); err != nil || len(sealed) != 1 {
		t.Fatalf("retry: %v %v", sealed, err)
	}
	if n := parquetCount(t, parquet13(e.dir)); n != 11 {
		t.Fatalf("Parquet has %d rows, want 11", n)
	}
}

func parquetCount(t *testing.T, path string) int64 {
	t.Helper()
	return int64(len(parquetRows(t, path)))
}

// A catalog write that commits and then returns an error is a success.
func TestSeal_CatalogErrorAfterCommitKeepsSeal(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(string, error) error { return context.Canceled }})
	e.flush13(t, "a", 5)
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if sealed, err := e.mgr.SealOnce(context.Background()); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
	if _, err := os.Stat(parquet13(e.dir)); err != nil {
		t.Fatal(err)
	}
	if names := activeNames(t, e.dir); len(names) != 0 {
		t.Fatalf("active files left: %v", names)
	}
}

// After a failing catalog write whose row cannot be read, the segment
// waits in m.sealUnresolved; the next pass resolves it each way.
func TestSeal_UnresolvedResolvedByNextPass(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprint("committed=", committed), func(t *testing.T) {
			e := newDiskEnv(t, 10*gib)
			readFails := atomic.Bool{}
			segments.SetDiskHooks(e.mgr, segments.DiskHooks{
				MarkSealed: func(id string, err error) error {
					if !committed {
						_ = e.cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
					}
					readFails.Store(true)
					return errors.New("injected")
				},
				GetSegment: func(string) error {
					if readFails.Load() {
						return errors.New("injected read failure")
					}
					return nil
				},
			})
			e.flush13(t, "a", 5)
			e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
			_, _ = e.mgr.SealOnce(context.Background())
			if st := segments.StateOf(e.mgr); fmt.Sprint(st.Unresolved) != "["+w13+"]" || len(st.Active) != 0 {
				t.Fatalf("state %+v", st)
			}
			readFails.Store(false)
			segments.SetDiskHooks(e.mgr, segments.DiskHooks{})
			_, _ = e.mgr.SealOnce(context.Background())
			st := segments.StateOf(e.mgr)
			_, perr := os.Stat(parquet13(e.dir))
			if committed {
				if len(st.Unresolved) != 0 || len(st.Active) != 0 || perr != nil || len(activeNames(t, e.dir)) != 0 {
					t.Fatalf("committed: state %+v, parquet %v, active files %v", st, perr, activeNames(t, e.dir))
				}
				return
			}
			if len(st.Unresolved) != 0 || fmt.Sprint(st.Active) != "["+w13+"]" || !os.IsNotExist(perr) {
				t.Fatalf("rolled back: state %+v, parquet %v", st, perr)
			}
			if n := e.countOpen(t, w13); n != 5 {
				t.Fatalf("%d rows", n)
			}
		})
	}
}

// A reopen that fails keeps the segment out of m.active, reported as
// unavailable; the next pass reopens it. Close closes one still pending.
func TestSeal_FailedReopenIsRetried(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	reopenFails := atomic.Bool{}
	reopenFails.Store(true)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{
		MarkSealed: func(id string, err error) error {
			_ = e.cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
			return errors.New("injected")
		},
		BeforeReopen: func(string) error {
			if reopenFails.Load() {
				return syscall.ENOSPC
			}
			return nil
		},
	})
	e.flush13(t, "a", 5)
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	_, _ = e.mgr.SealOnce(context.Background())
	if st := segments.StateOf(e.mgr); fmt.Sprint(st.ReopenPending) != "["+w13+"]" || len(st.Active) != 0 {
		t.Fatalf("state %+v", st)
	}
	if _, _, err := e.mgr.QueryActive(context.Background(), w13, "SELECT 1"); !errors.Is(err, segments.ErrSegmentUnavailable) {
		t.Fatalf("query a segment waiting for its reopen: %v", err)
	}
	if _, _, err := e.mgr.CountActive(context.Background(), w13, "SELECT 1"); !errors.Is(err, segments.ErrSegmentUnavailable) {
		t.Fatalf("count a segment waiting for its reopen: %v", err)
	}
	reopenFails.Store(false)
	_, _ = e.mgr.SealOnce(context.Background())
	if st := segments.StateOf(e.mgr); len(st.ReopenPending) != 0 || fmt.Sprint(st.Active) != "["+w13+"]" {
		t.Fatalf("state after the retry %+v", st)
	}
	if n := e.countOpen(t, w13); n != 5 {
		t.Fatalf("%d rows", n)
	}

	// Close closes a segment still waiting for its reopen.
	reopenFails.Store(true)
	e.clock.Set(time.Date(2026, 5, 12, 15, 30, 0, 0, time.UTC))
	_, _ = e.mgr.SealOnce(context.Background())
	if st := segments.StateOf(e.mgr); fmt.Sprint(st.ReopenPending) != "["+w13+"]" {
		t.Fatalf("state %+v", st)
	}
	if err := e.mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if st := segments.StateOf(e.mgr); len(st.ReopenPending)+len(st.Active) != 0 {
		t.Fatalf("after Close: %+v", st)
	}
}

// An empty segment's row goes first; a delete that fails leaves the
// file and row, and one that commits and errors finishes.
func TestSeal_EmptySegmentDeleteFirst(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	// Open the 13:00 window without rows.
	e.flush13(t, "x", 1)
	c := segments.Conn(e.mgr, w13)
	if _, err := c.DB().ExecContext(ctx, "DELETE FROM a.events; DELETE FROM b.events"); err != nil {
		t.Fatal(err)
	}
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{DeleteSegment: func(string, func() error) error { return errors.New("injected") }})
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	_, _ = e.mgr.SealOnce(ctx)
	if st := segments.StateOf(e.mgr); fmt.Sprint(st.Active) != "["+w13+"]" {
		t.Fatalf("state %+v", st)
	}
	if _, err := os.Stat(filepath.Join(e.dir, "segments", "active", w13+".duckdb")); err != nil {
		t.Fatalf("file gone after a failed delete: %v", err)
	}
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{DeleteSegment: func(_ string, del func() error) error {
		if err := del(); err != nil {
			return err
		}
		return errors.New("injected after commit")
	}})
	e.clock.Set(time.Date(2026, 5, 12, 14, 35, 0, 0, time.UTC))
	if sealed, err := e.mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
	if names := activeNames(t, e.dir); len(names) != 0 {
		t.Fatalf("files left: %v", names)
	}
}

// The tombstone is removed last: with B impossible to remove it stays,
// counted, and a later pass finishes once B can go.
func TestSeal_TombstoneWaitsForEveryFile(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 5)
	b := filepath.Join(e.dir, "segments", "active", w13+".duckdb.b")
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(_ string, err error) error {
		if err == nil {
			// B's WAL, which the removal tries first, becomes a folder
			// with a file in it, which os.Remove cannot remove.
			_ = os.Remove(b + ".wal")
			_ = os.MkdirAll(filepath.Join(b+".wal", "x"), 0o755)
		}
		return err
	}})
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if sealed, err := e.mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
	tomb := filepath.Join(e.dir, "segments", "active", w13+".duckdb.removing")
	if _, err := os.Stat(tomb); err != nil {
		t.Fatalf("tombstone gone while B's WAL could not be removed: %v", err)
	}
	if st := segments.StateOf(e.mgr); fmt.Sprint(st.Removals) != "["+w13+"]" || e.obs.pending.Load() != 1 {
		t.Fatalf("removals %+v, gauge %d", st.Removals, e.obs.pending.Load())
	}
	// A restart keeps it, and queues nothing for B.
	e.restart(t)
	rec, err := e.mgr.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Queued) != 0 {
		t.Fatalf("queued %v", rec.Queued)
	}
	if _, err := os.Stat(tomb); err != nil {
		t.Fatalf("tombstone gone: %v", err)
	}
	_ = os.RemoveAll(b + ".wal")
	_, _ = e.mgr.SealOnce(ctx)
	if names := activeNames(t, e.dir); len(names) != 0 {
		t.Fatalf("files left: %v", names)
	}
	if e.obs.pending.Load() != 0 {
		t.Fatal("gauge not back at 0")
	}
}

// A reopen at startup that fails on a full disk does not stop startup:
// the id is deferred, the level is flood, search reports it unavailable,
// and a pass after space frees reopens it, once.
func TestRecover_DeferredReopenOnFullDisk(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.clock.Set(time.Date(2026, 5, 12, 13, 40, 0, 0, time.UTC))
	e.flush13(t, "a", 5)
	e.restart(t)
	full := atomic.Bool{}
	full.Store(true)
	opens := atomic.Int32{}
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{OpenFile: func(string) error {
		if full.Load() {
			return fmt.Errorf("IO Error: Could not write file: %w", syscall.ENOSPC)
		}
		opens.Add(1)
		return nil
	}})
	rec, err := e.mgr.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover failed on a full disk: %v", err)
	}
	if fmt.Sprint(rec.OpenPending) != "["+w13+"]" || e.mgr.Deferred() != 1 {
		t.Fatalf("open pending %v, deferred %d", rec.OpenPending, e.mgr.Deferred())
	}
	if l := e.mon.Sample().Level; l != diskspace.LevelFlood {
		t.Fatalf("level %s with a deferred reopen", l)
	}
	if _, _, err := e.mgr.QueryActive(ctx, w13, "SELECT 1"); !errors.Is(err, segments.ErrSegmentUnavailable) {
		t.Fatalf("query: %v", err)
	}
	if _, _, err := e.mgr.CountActive(ctx, w13, "SELECT 1"); !errors.Is(err, segments.ErrSegmentUnavailable) {
		t.Fatalf("count: %v", err)
	}
	// A flush for the current window and the seal pass race after space
	// frees: one instance opens.
	full.Store(false)
	done := make(chan error, 1)
	go func() {
		done <- e.mgr.Flush(ctx, []ingest.Event{{Timestamp: e.clock.Now(), Source: "default", Attributes: map[string]any{}, Rest: "b"}})
	}()
	_, _ = e.mgr.SealOnce(ctx)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := opens.Load(); n != 1 {
		t.Fatalf("opened %d times, want 1", n)
	}
	if st := segments.StateOf(e.mgr); len(st.OpenPending) != 0 || fmt.Sprint(st.Active) != "["+w13+"]" {
		t.Fatalf("state %+v", st)
	}
	if n := e.countOpen(t, w13); n != 6 {
		t.Fatalf("%d rows", n)
	}
	if l := e.mon.Sample().Level; l == diskspace.LevelFlood {
		t.Fatal("still flood after the reopen")
	}
}

// A copy check against an archived row: matching counts remove the
// files and leave the row; other counts seal them late, once.
func TestRecover_CopyCheckAgainstArchivedRow(t *testing.T) {
	for _, match := range []bool{true, false} {
		t.Run(fmt.Sprint("match=", match), func(t *testing.T) {
			e := newDiskEnv(t, 10*gib)
			ctx := context.Background()
			e.flush13(t, "a", 7)
			e.restart(t)
			count := int64(7)
			if !match {
				count = 3
			}
			if _, err := e.cat.DB().ExecContext(ctx, "UPDATE segments SET state = ?, row_count = ?, archive_ref = 'ref' WHERE id = ?", catalog.StateArchived, count, w13); err != nil {
				t.Fatal(err)
			}
			e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
			rec, err := segments.RecoverAll(ctx, e.mgr)
			if err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(rec.Queued) != "["+w13+"]" {
				t.Fatalf("queued %v", rec.Queued)
			}
			if names := activeNames(t, e.dir); len(names) != 0 {
				t.Fatalf("files left: %v", names)
			}
			row, _ := e.cat.GetSegment(ctx, w13)
			if row.State != catalog.StateArchived || row.ArchiveRef.String != "ref" {
				t.Fatalf("window row changed: %+v", row)
			}
			if match {
				if len(rec.LateSealed) != 0 {
					t.Fatalf("late sealed %v", rec.LateSealed)
				}
				return
			}
			var total int64
			for _, lid := range rec.LateSealed {
				total += parquetCount(t, latePath(e.dir, lid))
			}
			if total != 7 {
				t.Fatalf("late seals %v hold %d rows, want 7", rec.LateSealed, total)
			}
			e.restart(t)
			again, err := segments.RecoverAll(ctx, e.mgr)
			if err != nil || len(again.Queued)+len(again.LateSealed) != 0 || len(segments.StateOf(e.mgr).Active) != 0 {
				t.Fatalf("second start: %+v %v", again, err)
			}
		})
	}
}

// Recover opens no leftover file: a sealed row's leftover A is queued.
func TestRecover_OpensNoLeftover(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 4)
	e.restart(t)
	if _, err := e.cat.DB().ExecContext(ctx, "UPDATE segments SET state = ? WHERE id = ?", catalog.StateLost, w13); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	var opened, folded atomic.Int32
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{OpenFile: func(string) error { opened.Add(1); return nil }, Fold: func(string) { folded.Add(1) }})
	rec, err := e.mgr.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if opened.Load() != 0 || folded.Load() != 0 || fmt.Sprint(rec.Queued) != "["+w13+"]" {
		t.Fatalf("opened %d, folded %d, queued %v", opened.Load(), folded.Load(), rec.Queued)
	}
}

// The checkpoint hold is manager state: a segment opened during a hold
// is held, and the release restores it.
func TestHold_SegmentOpenedDuringHold(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	release := segments.HoldCheckpoints(e.mgr)
	e.flush13(t, "a", 1)
	c := segments.Conn(e.mgr, w13)
	if got := c.CheckpointThreshold(); got != 32_000_000 && got != 32<<20 {
		t.Fatalf("threshold %d during the hold", got)
	}
	release()
	if got := c.CheckpointThreshold(); got == 32_000_000 || got == 32<<20 {
		t.Fatalf("threshold %d after the release", got)
	}
}

// Sweeps: a lone WAL moves to orphans/, scratch in segments/tmp goes.
func TestRecover_Sweeps(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	active := filepath.Join(e.dir, "segments", "active")
	tmp := filepath.Join(e.dir, "segments", "tmp")
	for _, p := range []string{
		filepath.Join(active, "202605121100.duckdb.wal"),
		filepath.Join(tmp, "segment-202605121100.parquet.tmp"),
	} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []string{filepath.Join(active, "202605121100.duckdb.tmp"), filepath.Join(tmp, "202605121100.late.spill")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.mgr.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if names := activeNames(t, e.dir); len(names) != 0 {
		t.Fatalf("active left: %v", names)
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Fatalf("tmp left: %v", left)
	}
	if _, err := os.Stat(filepath.Join(e.dir, "orphans", "202605121100.duckdb.wal")); err != nil {
		t.Fatalf("WAL not in orphans/: %v", err)
	}
}

// No queue job starts while a closed window is sealable, and Close
// stops a running job and returns within its bound.
func TestQueue_BehindClosedHourAndClose(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 4)
	e.restart(t)
	if _, err := e.cat.DB().ExecContext(ctx, "UPDATE segments SET state = ? WHERE id = ?", catalog.StateLost, w13); err != nil {
		t.Fatal(err)
	}
	// The 14:00 window is open and closed by 15:30.
	e.clock.Set(time.Date(2026, 5, 12, 14, 10, 0, 0, time.UTC))
	if _, err := e.mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.mgr.Flush(ctx, []ingest.Event{{Timestamp: e.clock.Now(), Source: "default", Attributes: map[string]any{}, Rest: "c"}}); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 15, 30, 0, 0, time.UTC))
	if e.mgr.RunQueueOnce(ctx) {
		t.Fatal("a job ran while a closed window was sealable")
	}
	if sealed, err := e.mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
	defer segments.SetJobCloseWait(200 * time.Millisecond)()
	entered := make(chan struct{})
	block := make(chan struct{})
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{QueueJob: func(string) { close(entered); <-block }})
	jobDone := make(chan struct{})
	go func() { e.mgr.RunQueueOnce(ctx); close(jobDone) }()
	<-entered
	start := time.Now()
	if err := e.mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Close took %s", d)
	}
	// The abandoned job goes on once unblocked, with its context
	// cancelled: it renames nothing and writes no catalog row.
	before := activeNames(t, e.dir)
	close(block)
	<-jobDone
	if after := activeNames(t, e.dir); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("the job changed segments/active after Close: %v -> %v", before, after)
	}
	if late, _ := filepath.Glob(filepath.Join(e.dir, "segments", "sealed", "segment-"+w13+"-late-*")); len(late) != 0 {
		t.Fatalf("the job sealed after Close: %v", late)
	}
	if _, err := e.cat.GetSegment(ctx, w13+"-late-1"); err == nil {
		t.Fatal("the job wrote a catalog row after Close")
	}
}

// #284: a late seal of a reserved file is still admitted against the
// reserve: on an idle instance with nothing projected for the open
// window, it waits while its need does not fit beside the reserve and
// runs once space frees.
func TestRecover_LateSealWaitsForSpaceWhenIdle(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 7)
	e.restart(t)
	if _, err := e.cat.DB().ExecContext(ctx, "UPDATE segments SET state = ?, row_count = 3, archive_ref = 'ref' WHERE id = ?", catalog.StateArchived, w13); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	e.free.Store(gib + 1024)
	rec, err := segments.RecoverAll(ctx, e.mgr)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.LateSealed) != 0 || e.obs.delayed.Load() == 0 {
		t.Fatalf("late sealed %v, delayed %d with 1KiB above the reserve", rec.LateSealed, e.obs.delayed.Load())
	}
	if s := e.mon.Sample(); s.Level != diskspace.LevelOK || s.LowWatermark != s.Reserve {
		t.Fatalf("level %s, low watermark %d, reserve %d; want ok with nothing projected", s.Level, s.LowWatermark, s.Reserve)
	}
	e.free.Store(10 * gib)
	e.clock.Set(time.Date(2026, 5, 12, 14, 40, 0, 0, time.UTC)) // past the delay's backoff
	var out segments.RecoverAllResult
	segments.DrainQueue(ctx, e.mgr, &out)
	var total int64
	for _, lid := range out.LateSealed {
		total += parquetCount(t, latePath(e.dir, lid))
	}
	if total != 7 {
		t.Fatalf("late seals %v hold %d rows once space freed, want 7", out.LateSealed, total)
	}
}

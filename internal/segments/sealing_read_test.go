package segments_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
	duckdbdriver "github.com/duckdb/duckdb-go/v2"
)

// Reads of a sealing segment (#209): the 14:00 window holds sealRows
// events, the clock is past its grace, and a seal pass seals it while
// reads run.

const sealRows = 300

func sealingSetup(t *testing.T) (*segments.Manager, *catalog.Catalog, string, *fakeClock) {
	return sealingSetupWith(t, nil)
}

// sealingSetupWith is sealingSetup with before run on the manager
// before the segment opens.
func sealingSetupWith(t *testing.T, before func(*segments.Manager)) (*segments.Manager, *catalog.Catalog, string, *fakeClock) {
	t.Helper()
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	if before != nil {
		before(mgr)
	}
	evs := make([]ingest.Event, sealRows)
	for i := range evs {
		evs[i] = raceEvent(clock.Now().Add(time.Duration(i)*time.Millisecond), fmt.Sprintf("row-%d", i))
	}
	// Several flushes, so the WAL holds rows at the seal.
	for i := 0; i < sealRows; i += 50 {
		if err := mgr.Flush(ctx, evs[i:i+50]); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}
	clock.Set(time.Date(2026, 5, 12, 15, 0, 5, 0, time.UTC))
	return mgr, cat, dir, clock
}

// readAll reads the 14:00 segment by every form and returns the counts.
func readAll(t *testing.T, ctx context.Context, mgr *segments.Manager) (query, count, unordered int64, open bool) {
	t.Helper()
	rows, open, err := mgr.QueryActive(ctx, raceClosedID, "SELECT rest FROM events")
	if err != nil {
		t.Fatalf("QueryActive: %v", err)
	}
	if !open {
		return 0, 0, 0, false
	}
	for rows.Next() {
		query++
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	count, open, err = mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
	if err != nil || !open {
		t.Fatalf("CountActive: %v open=%v", err, open)
	}
	open, err = mgr.QueryActiveUnordered(ctx, raceClosedID, func(r *sql.Rows) error {
		unordered = 0
		for r.Next() {
			unordered++
		}
		return r.Err()
	}, "SELECT rest FROM events")
	if err != nil || !open {
		t.Fatalf("QueryActiveUnordered: %v open=%v", err, open)
	}
	return query, count, unordered, true
}

func wantAll(t *testing.T, ctx context.Context, mgr *segments.Manager, when string) {
	t.Helper()
	q, c, u, open := readAll(t, ctx, mgr)
	if !open || q != sealRows || c != sealRows || u != sealRows {
		t.Fatalf("%s: open=%v query=%d count=%d unordered=%d, want %d each", when, open, q, c, u, sealRows)
	}
}

// fakeGate is a SealingReadGate that records its grants.
type fakeGate struct {
	mu       sync.Mutex
	acquired int
	released int
	replays  int
	reserved int64
	refuse   bool
}

func (g *fakeGate) Acquire(ctx context.Context, bytesPerThread int64, maxThreads int) (segments.SealingGrant, error) {
	if err := ctx.Err(); err != nil {
		return segments.SealingGrant{}, err
	}
	g.mu.Lock()
	g.acquired++
	g.mu.Unlock()
	var once sync.Once
	return segments.SealingGrant{Threads: 1, Bytes: bytesPerThread, SpillCap: 0, Release: func() {
		once.Do(func() {
			g.mu.Lock()
			g.released++
			g.mu.Unlock()
		})
	}}, nil
}

func (g *fakeGate) AcquireReplay(ctx context.Context, bytes, headroom int64) (segments.SealingGrant, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.refuse {
		return segments.SealingGrant{}, false
	}
	g.replays++
	return segments.SealingGrant{Threads: 1, Bytes: bytes, SpillCap: 256 << 20, Release: func() {}}, true
}

func (g *fakeGate) ReserveSpill(n int64) func() {
	g.mu.Lock()
	g.reserved += n
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.reserved -= n
			g.mu.Unlock()
		})
	}
}

func (g *fakeGate) counts() (acquired, released, replays int, reserved int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.acquired, g.released, g.replays, g.reserved
}

// holdAfterExport stops the seal once its export has returned, until
// the returned function runs.
func holdAfterExport(mgr *segments.Manager) (reached <-chan struct{}, release func()) {
	r, l := make(chan struct{}), make(chan struct{})
	var once, lonce sync.Once
	segments.SetTestHooks(mgr, segments.TestHooks{AfterExport: func(id string) {
		if id == raceClosedID {
			closeOnce(&once, r)
			<-l
		}
	}})
	return r, func() { closeOnce(&lonce, l) }
}

// A QueryActive statement on a sealing segment keeps the reader's
// semaphore and its grant until its rows close: a CountActive on the
// same segment waits, and the grant is released only at the close.
func TestSealing_OpenRowsHoldTheReader(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	gate := &fakeGate{}
	mgr.SetSealingReads(gate)
	reached, release := holdAfterExport(mgr)
	defer release()
	done := startSeal(mgr)
	waitFor(t, reached, "the export")

	rows, open, err := mgr.QueryActive(ctx, raceClosedID, "SELECT rest FROM events")
	if err != nil || !open {
		t.Fatalf("QueryActive: %v open=%v", err, open)
	}
	if !rows.Next() {
		t.Fatalf("no first row: %v", rows.Err())
	}
	if acq, rel, _, _ := gate.counts(); acq != 1 || rel != 0 {
		t.Fatalf("with the rows open: grants acquired %d, released %d, want 1 and 0", acq, rel)
	}
	got := make(chan int64, 1)
	go func() {
		n, _, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
		if err != nil {
			t.Errorf("count: %v", err)
		}
		got <- n
	}()
	select {
	case n := <-got:
		t.Fatalf("the count returned %d while the rows were open", n)
	case <-time.After(150 * time.Millisecond):
	}
	if acq, rel, _, _ := gate.counts(); acq != 1 || rel != 0 {
		t.Fatalf("while the count waits: grants acquired %d, released %d, want 1 and 0", acq, rel)
	}
	for rows.Next() {
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case n := <-got:
		if n != sealRows {
			t.Fatalf("count after the rows closed = %d, want %d", n, sealRows)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the count still waits after the rows closed")
	}
	acq, rel, _, _ := gate.counts()
	for i := 0; i < 100 && rel < 2; i++ {
		time.Sleep(10 * time.Millisecond)
		acq, rel, _, _ = gate.counts()
	}
	if acq != 2 || rel != 2 {
		t.Fatalf("after both statements: grants acquired %d, released %d, want 2 and 2", acq, rel)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
}

// During the seal every read form answers every row from the reader,
// one grant per statement, each released; after it the segment is gone
// from the manager and its files are removed.
func TestSealing_ReadsThroughTheSeal(t *testing.T) {
	ctx := context.Background()
	mgr, cat, dir, _ := sealingSetup(t)
	gate := &fakeGate{}
	mgr.SetSealingReads(gate)
	wantAll(t, ctx, mgr, "before the seal")
	reached, release := holdAfterExport(mgr)
	defer release()
	done := startSeal(mgr)
	waitFor(t, reached, "the export")

	wantAll(t, ctx, mgr, "during the seal")
	if !segments.ReaderOpen(mgr, raceClosedID) {
		t.Fatal("no reader open during the seal")
	}
	// QueryActive's grant goes once its rows are closed, on the rows'
	// own goroutine.
	acq, rel, replays, _ := gate.counts()
	for i := 0; i < 100 && rel < 3; i++ {
		time.Sleep(10 * time.Millisecond)
		acq, rel, replays, _ = gate.counts()
	}
	if acq != 3 || rel != 3 {
		t.Fatalf("grants acquired %d, released %d, want 3 and 3", acq, rel)
	}
	if replays != 0 {
		t.Fatalf("replay grants = %d after a checkpoint at freeze", replays)
	}
	if n := segments.SealingConnForTest(mgr, raceClosedID).WALBytes(); n != 0 {
		t.Fatalf("WAL bytes after the checkpoint at freeze = %d", n)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
	if got := segments.RetiredIDs(mgr); len(got) != 0 {
		t.Fatalf("retired = %v with no query holding it", got)
	}
	if _, _, _, open := readAll(t, ctx, mgr); open {
		t.Fatal("the sealed segment still answers as open")
	}
	if _, err := os.Stat(filepath.Join(dir, "segments", "active", raceClosedID+".duckdb")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the sealed segment's file is still there: %v", err)
	}
	row, err := cat.GetSegment(ctx, raceClosedID)
	if err != nil || row.State != catalog.StateSealed || row.RowCount != sealRows {
		t.Fatalf("catalog row = %+v, %v", row, err)
	}
}

// B2: a read between the seal's start and the end of its checkpoint at
// freeze waits, holding no grant, and no reader opens before the
// checkpoint ends; then it reads every row from the reader.
func TestSealing_ReadsWaitForTheCheckpointAtFreeze(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	gate := &fakeGate{}
	mgr.SetSealingReads(gate)
	inCk, letCk := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var opened atomic.Int32
	var routes atomic.Int32
	reached, release := holdAfterExport(mgr)
	defer release()
	segments.SetSealingHooks(mgr, segments.SealingHooks{
		CheckpointFrozen: func(id string) (bool, error) {
			closeOnce(&once, inCk)
			<-letCk
			return false, nil
		},
		OpenReader: func(id string) error {
			opened.Add(1)
			return nil
		},
		Route: func(id string) { routes.Add(1) },
	})
	done := startSeal(mgr)
	waitFor(t, inCk, "the checkpoint at freeze")
	routes.Store(0)
	got := make(chan int64, 1)
	go func() {
		n, _, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
		if err != nil {
			t.Errorf("count: %v", err)
		}
		got <- n
	}()
	select {
	case n := <-got:
		t.Fatalf("a read returned %d during the checkpoint at freeze", n)
	case <-time.After(100 * time.Millisecond):
	}
	if acq, _, _, _ := gate.counts(); acq != 0 || opened.Load() != 0 {
		t.Fatalf("while preparing: %d grants, %d reader opens; want none", acq, opened.Load())
	}
	close(letCk)
	if n := <-got; n != sealRows {
		t.Fatalf("count after the checkpoint at freeze = %d, want %d", n, sealRows)
	}
	if r := routes.Load(); r > 2 {
		t.Fatalf("the waiting read was routed %d times, want at most 2", r)
	}
	waitFor(t, reached, "the export")
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
}

// A checkpoint at freeze that fails leaves the WAL: the reader replays
// it under a replay grant that lasts only for its attach, reserves what
// it spilled, and reads every row; the seal finishes.
func TestSealing_FailedCheckpointAtFreezeReplaysTheWAL(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	gate := &fakeGate{}
	mgr.SetSealingReads(gate)
	reached, release := holdAfterExport(mgr)
	defer release()
	segments.SetSealingHooks(mgr, segments.SealingHooks{
		CheckpointFrozen: func(id string) (bool, error) { return false, errors.New("checkpoint failed (test)") },
	})
	done := startSeal(mgr)
	waitFor(t, reached, "the export")
	if n := segments.SealingConnForTest(mgr, raceClosedID).WALBytes(); n == 0 {
		t.Fatal("expected a WAL left after the failed checkpoint")
	}
	wantAll(t, ctx, mgr, "over the WAL")
	if _, _, replays, _ := gate.counts(); replays != 1 {
		t.Fatalf("replay grants = %d, want 1", replays)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
	if _, _, _, reserved := gate.counts(); reserved != 0 {
		t.Fatalf("replay spill still reserved after the close: %d", reserved)
	}
}

// A replay the pool has no room for answers unavailable for the rest of
// the seal, logged once, and the seal finishes.
func TestSealing_ReplayRefusedIsUnavailable(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	gate := &fakeGate{refuse: true}
	mgr.SetSealingReads(gate)
	reached, release := holdAfterExport(mgr)
	defer release()
	segments.SetSealingHooks(mgr, segments.SealingHooks{
		CheckpointFrozen: func(id string) (bool, error) { return false, errors.New("checkpoint failed (test)") },
	})
	done := startSeal(mgr)
	waitFor(t, reached, "the export")
	for range 2 {
		_, open, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
		if !open || !errors.Is(err, segments.ErrSegmentUnavailable) || !errors.Is(err, duckdb.ErrReaderUnavailable) {
			t.Fatalf("count with the replay refused: open=%v err=%v, want unavailable", open, err)
		}
	}
	if acq, _, _, _ := gate.counts(); acq != 0 {
		t.Fatalf("statement grants = %d with no reader", acq)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
}

// A checkpoint at freeze that invalidated the database reopens the
// frozen writer and the seal goes on; reads replay the WAL.
func TestSealing_InvalidatingCheckpointAtFreezeReopens(t *testing.T) {
	ctx := context.Background()
	mgr, cat, _, _ := sealingSetup(t)
	reached, release := holdAfterExport(mgr)
	defer release()
	segments.SetSealingHooks(mgr, segments.SealingHooks{
		CheckpointFrozen: func(id string) (bool, error) { return true, errors.New("fatal checkpoint (test)") },
	})
	done := startSeal(mgr)
	waitFor(t, reached, "the export")
	wantAll(t, ctx, mgr, "after the reopen at freeze")
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
	if row, err := cat.GetSegment(ctx, raceClosedID); err != nil || row.RowCount != sealRows {
		t.Fatalf("catalog row = %+v, %v", row, err)
	}
}

// A reopen at freeze that fails fails the seal; the segment waits for a
// reopen like any failed seal's.
func TestSealing_FailedReopenAtFreezeFailsTheSeal(t *testing.T) {
	var failAttach atomic.Bool
	mgr, _, _, _ := sealingSetupWith(t, func(mgr *segments.Manager) {
		segments.SetDiskHooks(mgr, segments.DiskHooks{BeforeAttach: func(id string) error {
			if id == raceClosedID && failAttach.Load() {
				return errors.New("attach failed (test)")
			}
			return nil
		}})
	})
	failAttach.Store(true)
	segments.SetSealingHooks(mgr, segments.SealingHooks{
		CheckpointFrozen: func(id string) (bool, error) { return true, errors.New("fatal checkpoint (test)") },
	})
	if _, err := mgr.SealOnce(context.Background()); err == nil {
		t.Fatal("the seal succeeded with its reopen at freeze failing")
	}
	st := segments.StateOf(mgr)
	if len(st.ReopenPending) != 1 || st.ReopenPending[0] != raceClosedID {
		t.Fatalf("state = %+v, want 14:00 waiting for a reopen", st)
	}
}

// The seal reads the segment through a new instance: the writer reopens
// after its checkpoint at freeze, before the seal lets reads go on
// (#449). A reopen that fails there fails the seal, and the next pass
// reopens the segment and seals every row.
func TestSealing_ReopensAfterTheCheckpointAtFreeze(t *testing.T) {
	ctx := context.Background()
	var attaches atomic.Int32
	var failAttach atomic.Bool
	mgr, cat, _, clock := sealingSetupWith(t, func(mgr *segments.Manager) {
		segments.SetDiskHooks(mgr, segments.DiskHooks{BeforeAttach: func(id string) error {
			if id != raceClosedID {
				return nil
			}
			attaches.Add(1)
			if failAttach.Load() {
				return errors.New("attach failed (test)")
			}
			return nil
		}})
	})
	var atReady atomic.Int32
	segments.SetSealingHooks(mgr, segments.SealingHooks{SealReady: func(string) { atReady.Store(attaches.Load()) }})

	attaches.Store(0)
	failAttach.Store(true)
	if _, err := mgr.SealOnce(ctx); err == nil {
		t.Fatal("the seal succeeded with its reopen at freeze failing")
	}
	if st := segments.StateOf(mgr); len(st.ReopenPending) != 1 || st.ReopenPending[0] != raceClosedID {
		t.Fatalf("state = %+v, want 14:00 waiting for a reopen", st)
	}
	if got := atReady.Load(); got != 0 {
		t.Fatalf("reads went on after a failed reopen (%d attaches)", got)
	}

	failAttach.Store(false)
	for range 5 {
		clock.Set(clock.Now().Add(time.Hour))
		attaches.Store(0)
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatalf("seal after the failed reopen: %v", err)
		}
		if atReady.Load() != 0 {
			break
		}
	}
	// One attach restores the segment, one is the reopen at freeze.
	if got := atReady.Load(); got != 2 {
		t.Fatalf("attaches before reads went on = %d, want 2", got)
	}
	if row, err := cat.GetSegment(ctx, raceClosedID); err != nil || row.RowCount != sealRows {
		t.Fatalf("catalog row = %+v, %v", row, err)
	}
}

// A lease held across the catalog write keeps the segment retired and
// readable, files and all; the next pass after the release closes it; a
// lease after that fails.
func TestSealing_LeaseKeepsRetiredSegment(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir, _ := sealingSetup(t)
	rel, ok := mgr.Lease(raceClosedID)
	if !ok {
		t.Fatal("no lease on the open segment")
	}
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	if got := segments.RetiredIDs(mgr); len(got) != 1 {
		t.Fatalf("retired = %v, want 14:00", got)
	}
	wantAll(t, ctx, mgr, "retired")
	path := filepath.Join(dir, "segments", "active", raceClosedID+".duckdb")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the retired segment's file: %v", err)
	}
	rel()
	rel()
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("pass: %v", err)
	}
	if got := segments.RetiredIDs(mgr); len(got) != 0 {
		t.Fatalf("retired = %v after the release", got)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the file is still there after the reaper: %v", err)
	}
	if _, ok := mgr.Lease(raceClosedID); ok {
		t.Fatal("a lease on a closed segment")
	}
	if _, _, _, open := readAll(t, ctx, mgr); open {
		t.Fatal("the closed segment answers as open")
	}
}

// Fifteen minutes after its retirement a segment is closed although a
// query still holds it.
func TestSealing_RetiredMaxClosesALeasedSegment(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, clock := sealingSetup(t)
	rel, _ := mgr.Lease(raceClosedID)
	defer rel()
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	clock.Set(clock.Now().Add(segments.RetiredMax - time.Second))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got := segments.RetiredIDs(mgr); len(got) != 1 {
		t.Fatalf("retired = %v before retiredMax", got)
	}
	clock.Set(clock.Now().Add(time.Second))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got := segments.RetiredIDs(mgr); len(got) != 0 {
		t.Fatalf("retired = %v at retiredMax", got)
	}
	if _, _, _, open := readAll(t, ctx, mgr); open {
		t.Fatal("the closed segment answers as open")
	}
}

// Close closes a leased retired segment and removes its files.
func TestSealing_CloseClosesRetired(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir, _ := sealingSetup(t)
	rel, _ := mgr.Lease(raceClosedID)
	defer rel()
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if got := segments.RetiredIDs(mgr); len(got) != 0 {
		t.Fatalf("retired = %v after Close", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "segments", "active", raceClosedID+".duckdb")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the file is still there after Close: %v", err)
	}
}

// failSeal with a reader open and rows held: the reader is closed and
// drained before the writer reopens, the held rows end, and reads wait
// for the segment to be back, then read its writer.
func TestSealing_FailedSealClosesTheReaderFirst(t *testing.T) {
	ctx := context.Background()
	mgr, cat, _, _ := sealingSetup(t)
	reached, release := holdAfterExport(mgr)
	defer release()
	inReopen, letReopen := make(chan struct{}), make(chan struct{})
	var once sync.Once
	readerOpenAtReopen := make(chan bool, 1)
	segments.SetDiskHooks(mgr, segments.DiskHooks{
		MarkSealed: func(id string, err error) error {
			_ = cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
			return errors.New("catalog write failed (test)")
		},
		BeforeReopen: func(id string) error {
			readerOpenAtReopen <- segments.ReaderOpen(mgr, id)
			closeOnce(&once, inReopen)
			<-letReopen
			return nil
		},
	})
	var routes atomic.Int32
	segments.SetSealingHooks(mgr, segments.SealingHooks{Route: func(id string) { routes.Add(1) }})
	done := startSeal(mgr)
	waitFor(t, reached, "the export")
	held, open, err := mgr.QueryActive(ctx, raceClosedID, "SELECT rest FROM events")
	if err != nil || !open {
		t.Fatalf("query: %v", err)
	}
	release()
	waitFor(t, inReopen, "the reopen")
	if <-readerOpenAtReopen {
		t.Fatal("the reader was open when the writer reopened")
	}
	for held.Next() {
	}
	_ = held.Close()
	routes.Store(0)
	got := make(chan int64, 1)
	go func() {
		n, _, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
		if err != nil {
			t.Errorf("count: %v", err)
		}
		got <- n
	}()
	select {
	case n := <-got:
		t.Fatalf("a read returned %d during the reopen", n)
	case <-time.After(100 * time.Millisecond):
	}
	close(letReopen)
	if n := <-got; n != sealRows {
		t.Fatalf("count after the failed seal = %d", n)
	}
	if r := routes.Load(); r > 2 {
		t.Fatalf("the waiting read was routed %d times, want at most 2", r)
	}
	if err := <-done; err == nil {
		t.Fatal("the seal succeeded")
	}
	if st := segments.StateOf(mgr); len(st.Active) == 0 || st.Active[0] != raceClosedID {
		t.Fatalf("state = %+v, want 14:00 open again", st)
	}
}

// A read on the writer when the seal freezes it is routed to the reader
// and returns every row (B1).
func TestSealing_ReadAtTheFreezeGoesToTheReader(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	reached, release := holdAfterExport(mgr)
	defer release()
	ready := make(chan struct{})
	var once sync.Once
	segments.SetSealingHooks(mgr, segments.SealingHooks{SealReady: func(id string) { closeOnce(&once, ready) }})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var reads atomic.Int64
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				n, open, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
				if err != nil || !open || n != sealRows {
					t.Errorf("count across the freeze = %d, open=%v, %v", n, open, err)
					return
				}
				reads.Add(1)
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	done := startSeal(mgr)
	waitFor(t, ready, "the reader ready")
	waitFor(t, reached, "the export")
	time.Sleep(20 * time.Millisecond)
	close(stop)
	wg.Wait()
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
	if reads.Load() == 0 {
		t.Fatal("no read ran")
	}
}

// A parked seal keeps its reader: reads answer every row while the
// catalog write is unresolved. Resolved as committed, the segment is
// retired and closed; resolved as rolled back, its reader closes and it
// is read on its writer again.
func TestSealing_ParkedSealKeepsTheReader(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprintf("committed=%v", committed), func(t *testing.T) {
			ctx := context.Background()
			mgr, cat, _, _ := sealingSetup(t)
			var readFails atomic.Bool
			segments.SetDiskHooks(mgr, segments.DiskHooks{
				MarkSealed: func(id string, err error) error {
					if !committed {
						_ = cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
					}
					readFails.Store(true)
					return errors.New("catalog write failed (test)")
				},
				GetSegment: func(string) error {
					if readFails.Load() {
						return errors.New("catalog read failed (test)")
					}
					return nil
				},
			})
			if _, err := mgr.SealOnce(ctx); err == nil {
				t.Fatal("the seal returned no error")
			}
			if st := segments.StateOf(mgr); len(st.Unresolved) != 1 {
				t.Fatalf("state = %+v, want the seal parked", st)
			}
			wantAll(t, ctx, mgr, "parked")
			if !segments.ReaderOpen(mgr, raceClosedID) {
				t.Fatal("no reader on the parked segment")
			}
			readFails.Store(false)
			if _, err := mgr.SealOnce(ctx); err != nil && committed {
				t.Fatal(err)
			}
			st := segments.StateOf(mgr)
			if len(st.Unresolved) != 0 || len(segments.RetiredIDs(mgr)) != 0 {
				t.Fatalf("state = %+v after resolving", st)
			}
			if committed {
				if _, _, _, open := readAll(t, ctx, mgr); open {
					t.Fatal("the sealed segment answers as open")
				}
				return
			}
			wantAll(t, ctx, mgr, "rolled back")
		})
	}
}

// A seal handed to a leftover job closes the reader with the writer.
func TestSealing_HandOffClosesTheReader(t *testing.T) {
	ctx := context.Background()
	mgr, cat, _, _ := sealingSetup(t)
	segments.SetSealingHooks(mgr, segments.SealingHooks{SealReady: func(id string) {
		if _, _, err := mgr.CountActive(ctx, id, "SELECT count(*) FROM events"); err != nil {
			t.Errorf("count: %v", err)
		}
		// The seal's row check then finds the row no longer active.
		_ = cat.UpdateSegmentState(ctx, id, catalog.StateSealed)
	}})
	_, _ = mgr.SealOnce(ctx)
	if segments.ReaderOpen(mgr, raceClosedID) {
		t.Fatal("the reader is still open after the hand-off")
	}
	if _, open, _ := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events"); open {
		t.Fatal("the handed-off segment answers as open")
	}
}

// blockGate is a SealingReadGate whose Acquire waits for its context,
// as a real pool's does while it is busy.
type blockGate struct {
	fakeGate
	entered chan struct{}
	once    sync.Once
}

func (g *blockGate) Acquire(ctx context.Context, bytesPerThread int64, maxThreads int) (segments.SealingGrant, error) {
	g.once.Do(func() { close(g.entered) })
	<-ctx.Done()
	return segments.SealingGrant{}, ctx.Err()
}

// A seal that ends while a read on its reader waits for its grant does
// not wait for the pool: the close cancels the wait, the seal returns,
// and the read routes again and finds the segment sealed (#209 review
// B1).
func TestSealing_CloseDoesNotWaitOnThePool(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	gate := &blockGate{entered: make(chan struct{})}
	mgr.SetSealingReads(gate)
	reached, release := holdAfterExport(mgr)
	defer release()
	done := startSeal(mgr)
	waitFor(t, reached, "the export")
	type res struct {
		open bool
		err  error
	}
	read := make(chan res, 1)
	go func() {
		_, open, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
		read <- res{open, err}
	}()
	waitFor(t, gate.entered, "the read's grant wait")
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("seal: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the seal waited on the read's grant")
	}
	select {
	case r := <-read:
		if r.err != nil || r.open {
			t.Fatalf("read after the seal: open=%v err=%v, want not open", r.open, r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read did not route again")
	}
}

// A failed seal's recovery does not wait for a read waiting for its
// grant either: the read routes to the reopened writer and counts every
// row.
func TestSealing_FailedSealDoesNotWaitOnThePool(t *testing.T) {
	ctx := context.Background()
	mgr, cat, _, _ := sealingSetup(t)
	gate := &blockGate{entered: make(chan struct{})}
	mgr.SetSealingReads(gate)
	reached, release := holdAfterExport(mgr)
	defer release()
	segments.SetDiskHooks(mgr, segments.DiskHooks{
		MarkSealed: func(id string, err error) error {
			_ = cat.UpdateSegmentState(context.Background(), id, catalog.StateActive)
			return errors.New("catalog write failed (test)")
		},
	})
	done := startSeal(mgr)
	waitFor(t, reached, "the export")
	type res struct {
		n    int64
		open bool
		err  error
	}
	read := make(chan res, 1)
	go func() {
		n, open, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
		read <- res{n, open, err}
	}()
	waitFor(t, gate.entered, "the read's grant wait")
	release()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the seal succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the failed seal waited on the read's grant")
	}
	select {
	case r := <-read:
		if r.err != nil || !r.open || r.n != sealRows {
			t.Fatalf("read after the failed seal: n=%d open=%v err=%v", r.n, r.open, r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read did not route again")
	}
}

// A seal that reaches its spill cap retries from a reopened writer with
// a reader statement running: the statement is interrupted, the reader
// is closed while the writer reopens, and a later read opens a new
// reader and answers every row (#209 review S1).
func TestSealing_TempCapRetryWithAReaderOpen(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	gate := &fakeGate{}
	mgr.SetSealingReads(gate)
	reached, release := holdAfterExport(mgr)
	defer release()
	type held struct {
		n   int
		err error
	}
	heldDone := make(chan held, 1)
	started := make(chan struct{})
	var readerOpenAtCap []bool
	var mu sync.Mutex
	segments.SetDiskHooks(mgr, segments.DiskHooks{TempCap: func(id string, c int64) int64 {
		mu.Lock()
		readerOpenAtCap = append(readerOpenAtCap, segments.ReaderOpen(mgr, id))
		mu.Unlock()
		return c
	}})
	var once sync.Once
	segments.SetSealingHooks(mgr, segments.SealingHooks{ExportErr: func(id string) error {
		var err error
		once.Do(func() {
			go func() {
				rows, open, err := mgr.QueryActive(ctx, raceClosedID, "SELECT rest FROM events")
				if err != nil || !open {
					close(started)
					heldDone <- held{err: fmt.Errorf("query: %v open=%v", err, open)}
					return
				}
				n := 0
				if rows.Next() {
					n++
				}
				close(started)
				<-reached
				for rows.Next() {
					n++
				}
				err = rows.Err()
				_ = rows.Close()
				heldDone <- held{n, err}
			}()
			<-started
			err = &duckdbdriver.Error{Type: duckdbdriver.ErrorTypeOutOfMemory,
				Msg: "Out of Memory Error: failed to offload data block: could not write: max_temp_directory_size reached (test)"}
		})
		return err
	}})
	done := startSeal(mgr)
	waitFor(t, reached, "the retried export")
	h := <-heldDone
	if h.err == nil || h.n >= sealRows {
		t.Fatalf("the statement running at the retry read %d rows, err %v; want it interrupted", h.n, h.err)
	}
	mu.Lock()
	for i, open := range readerOpenAtCap {
		if open && i > 0 {
			t.Errorf("a reader was open when the reopened writer's spill cap was set")
		}
	}
	mu.Unlock()
	wantAll(t, ctx, mgr, "after the retry")
	if !segments.ReaderOpen(mgr, raceClosedID) {
		t.Fatal("no new reader after the retry")
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
}

// A read that finds the segment open, then loses it to the seal's move
// before it reads it, is read on the reader, not answered "not open"
// (#209 review stress run).
func TestSealing_SealBetweenRouteAndRead(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	reached, release := holdAfterExport(mgr)
	defer release()
	var once sync.Once
	var done <-chan error
	segments.SetSealingHooks(mgr, segments.SealingHooks{RouteActive: func(id string) {
		once.Do(func() {
			done = startSeal(mgr)
			waitFor(t, reached, "the export")
		})
	}})
	n, open, err := mgr.CountActive(ctx, raceClosedID, "SELECT count(*) FROM events")
	if err != nil || !open || n != sealRows {
		t.Fatalf("count across the seal's move = %d, open=%v, err=%v; want %d", n, open, err, sealRows)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
}

// lineStub is a duckdb.LineMatcher that reads every line whole and
// matches none.
type lineStub struct{}

func (lineStub) Conds() int      { return 1 }
func (lineStub) Prefix() int     { return -1 }
func (lineStub) Skip(int64) bool { return false }
func (lineStub) Match(_ string, _ bool, out []byte) {
	out[0] = '0'
}

// #394: a sealing segment's reader builds no line for a filter on raw
// that is longer than one thread's grant, which is all the memory its
// statement was given: the statement fails as out of memory. The same
// statement is answered before the seal.
func TestSealing_ReaderBuildsNoLineOverItsGrant(t *testing.T) {
	old := duckdb.LineMatch
	defer func() { duckdb.LineMatch = old }()
	duckdb.LineMatch = func(string) (duckdb.LineMatcher, error) { return lineStub{}, nil }
	ctx := context.Background()
	mgr, _, _, _ := sealingSetup(t)
	mgr.SetSealingReads(&fakeGate{})
	// A message of n control characters makes a line of 6n+8 bytes.
	grant := limits.ReaderThreadBytes(0)
	stmt := func(line int64) string {
		return fmt.Sprintf(`SELECT count(*) FROM (SELECT %s(repeat(chr(1), %d), '{"m":}', 5, -1, 0, 'x') AS m) WHERE m = '0'`, duckdb.MaskFunction, (line-8)/6)
	}
	if n, open, err := mgr.CountActive(ctx, raceClosedID, stmt(grant+600)); err != nil || !open || n != 1 {
		t.Fatalf("before the seal: %d, open %v, %v", n, open, err)
	}
	reached, release := holdAfterExport(mgr)
	defer release()
	done := startSeal(mgr)
	waitFor(t, reached, "the export")
	if n, open, err := mgr.CountActive(ctx, raceClosedID, stmt(grant-600)); err != nil || !open || n != 1 {
		t.Errorf("a line under the grant during the seal: %d, open %v, %v", n, open, err)
	}
	_, _, err := mgr.CountActive(ctx, raceClosedID, stmt(grant+600))
	if err == nil || !strings.Contains(err.Error(), duckdb.ErrLineMemory.Error()) {
		t.Errorf("a line over the grant during the seal: %v", err)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
}

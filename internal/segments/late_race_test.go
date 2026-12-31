package segments_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Late events that race a seal (#208). The 14:00 window closes, the
// clock is at 15:00:05, and the next seal pass seals 14:00 while a flush
// writes events for it. Every event a flush reports stored must end up
// once in 14:00's Parquet or in the current (15:00) segment.

const (
	raceClosedID  = "202605121400"
	raceCurrentID = "202605121500"
)

var (
	raceLateTime    = time.Date(2026, 5, 12, 14, 45, 0, 0, time.UTC)
	raceCurrentTime = time.Date(2026, 5, 12, 15, 0, 1, 0, time.UTC)
)

// raceSetup writes early events into the 14:00 window and moves the
// clock past its seal grace.
func raceSetup(t *testing.T, early int) (*segments.Manager, *catalog.Catalog, string) {
	t.Helper()
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	var evs []ingest.Event
	for i := 0; i < early; i++ {
		evs = append(evs, raceEvent(clock.Now().Add(time.Duration(i)*time.Millisecond), fmt.Sprintf("early-%d", i)))
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatalf("flush early: %v", err)
	}
	clock.Set(time.Date(2026, 5, 12, 15, 0, 5, 0, time.UTC))
	return mgr, cat, dir
}

func raceEvent(ts time.Time, raw string) ingest.Event {
	return ingest.Event{Timestamp: ts, Source: "default", Level: "info", Attributes: map[string]any{}, Rest: raw}
}

// waitFor fails the test when ch is not closed within a few seconds.
func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func closeOnce(once *sync.Once, ch chan struct{}) { once.Do(func() { close(ch) }) }

func sealedPath(dir string) string {
	return filepath.Join(dir, "segments", "sealed", "segment-"+raceClosedID+".parquet")
}

// storedCounts counts the rows with raw in 14:00's Parquet (0 when it
// has none) and in the current segment, and returns the intended
// segment the current segment's copy names.
func storedCounts(t *testing.T, mgr *segments.Manager, dir, raw string) (sealed, current int, intended string) {
	t.Helper()
	ctx := context.Background()
	if _, err := os.Stat(sealedPath(dir)); err == nil {
		conn, err := duckdb.Open(ctx, "", "")
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := conn.DB().QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?) WHERE rest = ?", sealedPath(dir), raw).Scan(&sealed); err != nil {
			t.Fatalf("reading parquet: %v", err)
		}
	}
	rows, open, err := mgr.QueryActive(ctx, raceCurrentID,
		`SELECT count(*), coalesce(max(json_extract_string(attributes, '$.logpond_intended_segment')), '') FROM events WHERE rest = ?`, raw)
	if err != nil || !open {
		t.Fatalf("querying current segment: open=%v err=%v", open, err)
	}
	defer rows.Close()
	rows.Next()
	if err := rows.Scan(&current, &intended); err != nil {
		t.Fatal(err)
	}
	return sealed, current, intended
}

// wantRerouted checks raw is stored once, in the current segment, as a
// late event for 14:00.
func wantRerouted(t *testing.T, mgr *segments.Manager, dir, raw string) {
	t.Helper()
	sealed, current, intended := storedCounts(t, mgr, dir, raw)
	if sealed != 0 || current != 1 {
		t.Fatalf("%s stored %d times in the Parquet and %d in the current segment, want once in the current segment", raw, sealed, current)
	}
	if intended != raceClosedID {
		t.Errorf("%s has logpond_intended_segment %q, want %q", raw, intended, raceClosedID)
	}
}

func startSeal(mgr *segments.Manager) <-chan error {
	done := make(chan error, 1)
	go func() {
		ids, err := mgr.SealOnce(context.Background())
		if err == nil && (len(ids) != 1 || ids[0] != raceClosedID) {
			err = fmt.Errorf("sealed %v, want [%s]", ids, raceClosedID)
		}
		done <- err
	}()
	return done
}

func recvErr(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

// TestSeal_LateInsertAfterExportIsStored: a flush has looked up the
// closed window's segment, the seal exports it, and then the flush
// writes. On main the write landed in the exported database and was
// deleted with it.
func TestSeal_LateInsertAfterExportIsStored(t *testing.T) {
	mgr, _, dir := raceSetup(t, 1)
	ctx := context.Background()

	inInsert, releaseInsert := make(chan struct{}), make(chan struct{})
	exported, releaseSeal := make(chan struct{}), make(chan struct{})
	var once1, once2 sync.Once
	segments.SetTestHooks(mgr, segments.TestHooks{
		BeforeInsert: func(id string) error {
			if id == raceClosedID {
				closeOnce(&once1, inInsert)
				<-releaseInsert
			}
			return nil
		},
		AfterExport: func(string) {
			closeOnce(&once2, exported)
			<-releaseSeal
		},
	})

	flushDone := make(chan error, 1)
	go func() { flushDone <- mgr.Flush(ctx, []ingest.Event{raceEvent(raceLateTime, "late")}) }()
	waitFor(t, inInsert, "the flush to look up the closed segment")

	sealDone := startSeal(mgr)
	waitFor(t, exported, "the export")
	close(releaseInsert)
	if err := recvErr(t, flushDone, "the flush"); err != nil {
		t.Errorf("flush: %v", err)
	}
	close(releaseSeal)
	if err := recvErr(t, sealDone, "the seal"); err != nil {
		t.Fatalf("seal: %v", err)
	}
	wantRerouted(t, mgr, dir, "late")
}

// TestSeal_LateInsertIntoEmptySegmentIsStored: the same race when the
// closed window holds no rows, so the seal removes its file and catalog
// row instead of exporting it.
func TestSeal_LateInsertIntoEmptySegmentIsStored(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)

	// Open 14:00 without storing anything in it.
	segments.SetTestHooks(mgr, segments.TestHooks{
		BeforeInsert: func(string) error { return errors.New("injected") },
	})
	if err := mgr.Flush(ctx, []ingest.Event{raceEvent(clock.Now(), "dropped")}); err == nil {
		t.Fatal("flush with an injected error succeeded")
	}
	clock.Set(time.Date(2026, 5, 12, 15, 0, 5, 0, time.UTC))

	inInsert, releaseInsert := make(chan struct{}), make(chan struct{})
	var once sync.Once
	segments.SetTestHooks(mgr, segments.TestHooks{
		BeforeInsert: func(id string) error {
			if id == raceClosedID {
				closeOnce(&once, inInsert)
				<-releaseInsert
			}
			return nil
		},
	})
	flushDone := make(chan error, 1)
	go func() { flushDone <- mgr.Flush(ctx, []ingest.Event{raceEvent(raceLateTime, "late")}) }()
	waitFor(t, inInsert, "the flush to look up the closed segment")

	if err := recvErr(t, startSeal(mgr), "the seal"); err != nil {
		t.Fatalf("seal: %v", err)
	}
	close(releaseInsert)
	if err := recvErr(t, flushDone, "the flush"); err != nil {
		t.Errorf("flush: %v", err)
	}
	if _, err := cat.GetSegment(ctx, raceClosedID); err == nil {
		t.Errorf("the empty segment's catalog row is still there")
	}
	wantRerouted(t, mgr, dir, "late")
}

// TestSeal_NoSecondOpenWhileSealing: a flush resolves the closed window
// while it is still open, the seal starts, and the flush then writes.
// On main the flush opened the file a second time.
func TestSeal_NoSecondOpenWhileSealing(t *testing.T) {
	mgr, _, dir := raceSetup(t, 1)
	ctx := context.Background()

	resolved, releaseFlush := make(chan struct{}), make(chan struct{})
	exported, releaseSeal := make(chan struct{}), make(chan struct{})
	var once1, once2 sync.Once
	var opens atomic.Int32
	segments.SetTestHooks(mgr, segments.TestHooks{
		AfterResolve: func(ids []string) {
			for _, id := range ids {
				if id == raceClosedID {
					closeOnce(&once1, resolved)
					<-releaseFlush
				}
			}
		},
		BeforeOpen: func(id string) {
			if id == raceClosedID {
				opens.Add(1)
			}
		},
		AfterExport: func(string) {
			closeOnce(&once2, exported)
			<-releaseSeal
		},
	})

	flushDone := make(chan error, 1)
	go func() { flushDone <- mgr.Flush(ctx, []ingest.Event{raceEvent(raceLateTime, "late")}) }()
	waitFor(t, resolved, "the flush to resolve the closed window")

	sealDone := startSeal(mgr)
	waitFor(t, exported, "the export")
	close(releaseFlush)
	if err := recvErr(t, flushDone, "the flush"); err != nil {
		t.Errorf("flush: %v", err)
	}
	close(releaseSeal)
	if err := recvErr(t, sealDone, "the seal"); err != nil {
		t.Fatalf("seal: %v", err)
	}

	if n := opens.Load(); n != 0 {
		t.Errorf("the sealing segment's file was opened again %d times", n)
	}
	if ids := mgr.SealableNow(); len(ids) != 0 {
		t.Errorf("segments open again after the seal: %v", ids)
	}
	wantRerouted(t, mgr, dir, "late")
}

// TestManager_ConcurrentOpenOpensOnce: two flushes open the same new
// window at once. The second must wait for the first instead of opening
// the file too.
func TestManager_ConcurrentOpenOpensOnce(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, _ := newTestManager(t, clock)

	var opens, lockCalls atomic.Int32
	firstOpen, bothOnMissPath, releaseOpen := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once1, once2 sync.Once
	segments.SetTestHooks(mgr, segments.TestHooks{
		BeforeOpenLock: func(string) {
			if lockCalls.Add(1) == 2 {
				closeOnce(&once2, bothOnMissPath)
			}
		},
		BeforeOpen: func(string) {
			if opens.Add(1) == 1 {
				closeOnce(&once1, firstOpen)
				<-releaseOpen
			}
		},
	})

	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { done <- mgr.Flush(ctx, []ingest.Event{raceEvent(clock.Now(), fmt.Sprintf("open-%d", i))}) }()
	}
	waitFor(t, firstOpen, "the first open")
	waitFor(t, bothOnMissPath, "the second flush to reach the open path")
	// The second caller is past its lookup; without the open lock it
	// opens the file at once.
	time.Sleep(50 * time.Millisecond)
	close(releaseOpen)
	for i := 0; i < 2; i++ {
		if err := recvErr(t, done, "the flushes"); err != nil {
			t.Errorf("flush: %v", err)
		}
	}
	if n := opens.Load(); n != 1 {
		t.Errorf("the segment's file was opened %d times, want 1", n)
	}
	// At 14:30 the 14:00 window is the current one in this test.
	const currentID = "202605121400"
	rows, open, err := mgr.QueryActive(ctx, currentID, "SELECT count(*) FROM events")
	if err != nil || !open {
		t.Fatalf("querying segment: open=%v err=%v", open, err)
	}
	defer rows.Close()
	var n int
	rows.Next()
	if err := rows.Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("segment holds %d rows, want 2", n)
	}
}

// TestSeal_LateEventsRaceSeal flushes late and current events in a loop,
// retrying what a flush reports unstored as the flusher does, while the
// closed window seals, with the seal started at different points.
func TestSeal_LateEventsRaceSeal(t *testing.T) {
	const batches, perBatch = 30, 5
	for offset := 0; offset < 8; offset++ {
		t.Run(fmt.Sprintf("offset-%d", offset), func(t *testing.T) {
			mgr, cat, dir := raceSetup(t, 200)
			ctx := context.Background()

			started := make(chan struct{})
			var once sync.Once
			flushDone := make(chan error, 1)
			go func() {
				for b := 0; b < batches; b++ {
					if b == offset*3 {
						closeOnce(&once, started)
					}
					var evs []ingest.Event
					for i := 0; i < perBatch; i++ {
						evs = append(evs, raceEvent(raceLateTime.Add(time.Duration(b*perBatch+i)*time.Millisecond), fmt.Sprintf("late-%d-%d", b, i)))
					}
					evs = append(evs, raceEvent(raceCurrentTime, fmt.Sprintf("current-%d", b)))
					for tries := 0; len(evs) > 0; tries++ {
						err := mgr.Flush(ctx, evs)
						if err == nil {
							break
						}
						var fe *segments.FlushError
						if !errors.As(err, &fe) || tries > 20 {
							flushDone <- err
							return
						}
						evs = fe.Unstored
					}
				}
				closeOnce(&once, started)
				flushDone <- nil
			}()
			waitFor(t, started, "the flushes")
			if err := recvErr(t, startSeal(mgr), "the seal"); err != nil {
				t.Fatalf("seal: %v", err)
			}
			if err := recvErr(t, flushDone, "the flushes"); err != nil {
				t.Fatalf("flush: %v", err)
			}

			// Every event once, across the Parquet and the current segment.
			conn, err := duckdb.Open(ctx, "", "")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			var parquetRows int64
			if err := conn.DB().QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", sealedPath(dir)).Scan(&parquetRows); err != nil {
				t.Fatal(err)
			}
			seg, err := cat.GetSegment(ctx, raceClosedID)
			if err != nil {
				t.Fatal(err)
			}
			if seg.RowCount != parquetRows {
				t.Errorf("catalog row_count %d, Parquet holds %d rows", seg.RowCount, parquetRows)
			}
			counts := map[string]int{}
			r, err := conn.DB().QueryContext(ctx, "SELECT rest FROM read_parquet(?)", sealedPath(dir))
			if err != nil {
				t.Fatal(err)
			}
			for r.Next() {
				var raw string
				if err := r.Scan(&raw); err != nil {
					t.Fatal(err)
				}
				counts[raw]++
			}
			r.Close()
			cr, open, err := mgr.QueryActive(ctx, raceCurrentID,
				`SELECT rest, coalesce(json_extract_string(attributes, '$.logpond_intended_segment'), '') FROM events`)
			if err != nil || !open {
				t.Fatalf("querying current segment: open=%v err=%v", open, err)
			}
			for cr.Next() {
				var raw, intended string
				if err := cr.Scan(&raw, &intended); err != nil {
					t.Fatal(err)
				}
				counts[raw]++
				if raw[:5] == "late-" && intended != raceClosedID {
					t.Errorf("%s in the current segment names intended segment %q", raw, intended)
				}
			}
			cr.Close()
			want := 200 + batches*(perBatch+1)
			if len(counts) != want {
				t.Errorf("%d distinct events stored, want %d", len(counts), want)
			}
			for raw, n := range counts {
				if n != 1 {
					t.Errorf("%s stored %d times", raw, n)
				}
			}
		})
	}
}

// TestSeal_RerouteBookkeeping: the FlushError of a flush whose group was
// rerouted names exactly what was stored, so a retry stores nothing
// twice.
func TestSeal_RerouteBookkeeping(t *testing.T) {
	ctx := context.Background()
	injected := errors.New("injected")

	// freezeUnder starts a seal of 14:00 while a flush is held before its
	// insert into 14:00, and returns once the export is done.
	freezeUnder := func(t *testing.T, mgr *segments.Manager, failCurrentOn int32, evs []ingest.Event) (chan struct{}, <-chan error, error) {
		inInsert, releaseInsert := make(chan struct{}), make(chan struct{})
		exported, releaseSeal := make(chan struct{}), make(chan struct{})
		var once1, once2 sync.Once
		var currentCalls atomic.Int32
		segments.SetTestHooks(mgr, segments.TestHooks{
			BeforeInsert: func(id string) error {
				switch id {
				case raceClosedID:
					closeOnce(&once1, inInsert)
					<-releaseInsert
				case raceCurrentID:
					if currentCalls.Add(1) == failCurrentOn {
						return injected
					}
				}
				return nil
			},
			AfterExport: func(string) {
				closeOnce(&once2, exported)
				<-releaseSeal
			},
		})
		flushDone := make(chan error, 1)
		go func() { flushDone <- mgr.Flush(ctx, evs) }()
		waitFor(t, inInsert, "the flush to look up the closed segment")
		sealDone := startSeal(mgr)
		waitFor(t, exported, "the export")
		close(releaseInsert)
		return releaseSeal, sealDone, recvErr(t, flushDone, "the flush")
	}
	finish := func(t *testing.T, mgr *segments.Manager, releaseSeal chan struct{}, sealDone <-chan error) {
		close(releaseSeal)
		if err := recvErr(t, sealDone, "the seal"); err != nil {
			t.Fatalf("seal: %v", err)
		}
		segments.SetTestHooks(mgr, segments.TestHooks{})
	}

	t.Run("reroute fails", func(t *testing.T) {
		mgr, _, dir := raceSetup(t, 1)
		late := raceEvent(raceLateTime, "late")
		releaseSeal, sealDone, err := freezeUnder(t, mgr, 1, []ingest.Event{late})
		finish(t, mgr, releaseSeal, sealDone)
		var fe *segments.FlushError
		if !errors.As(err, &fe) || !errors.Is(err, injected) {
			t.Fatalf("flush returned %v, want a FlushError for the injected error", err)
		}
		if len(fe.Stored) != 0 || len(fe.Unstored) != 1 {
			t.Fatalf("stored %d, unstored %d; want 0 and 1", len(fe.Stored), len(fe.Unstored))
		}
		if _, ok := fe.Unstored[0].Attributes["logpond_late"]; ok {
			t.Errorf("unstored event is annotated: %v", fe.Unstored[0].Attributes)
		}
		if err := mgr.Flush(ctx, fe.Unstored); err != nil {
			t.Fatalf("retry: %v", err)
		}
		wantRerouted(t, mgr, dir, "late")
	})

	t.Run("reroute stored, later group fails", func(t *testing.T) {
		mgr, _, dir := raceSetup(t, 1)
		evs := []ingest.Event{raceEvent(raceLateTime, "late"), raceEvent(raceCurrentTime, "current")}
		// The reroute is the first insert into 15:00, the current group's
		// own the second.
		releaseSeal, sealDone, err := freezeUnder(t, mgr, 2, evs)
		finish(t, mgr, releaseSeal, sealDone)
		var fe *segments.FlushError
		if !errors.As(err, &fe) || !errors.Is(err, injected) {
			t.Fatalf("flush returned %v, want a FlushError for the injected error", err)
		}
		if len(fe.Stored) != 1 || fe.Stored[0].RawLine() != "late" || len(fe.Unstored) != 1 || fe.Unstored[0].RawLine() != "current" {
			t.Fatalf("stored %v, unstored %v; want late stored and current unstored", fe.Stored, fe.Unstored)
		}
		if err := mgr.Flush(ctx, fe.Unstored); err != nil {
			t.Fatalf("retry: %v", err)
		}
		wantRerouted(t, mgr, dir, "late")
		if _, current, _ := storedCounts(t, mgr, dir, "current"); current != 1 {
			t.Errorf("current event stored %d times, want 1", current)
		}
	})
}

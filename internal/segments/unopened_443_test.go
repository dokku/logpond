package segments_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

const (
	w14 = "202605121400"
	// low443 is a limit the WALs below do not replay under, and enough443
	// one they do. A checkpoint of events of big443 needs about 15MB, and
	// of size443, which also seal under 64MB, about as much as low443.
	low443    = 10_000_000
	enough443 = 128_000_000
	size443   = 80_000
	big443    = 100_000
)

func events443(n, size int, at time.Time) []ingest.Event {
	r := rand.New(rand.NewSource(int64(n + size)))
	out := make([]ingest.Event, n)
	for i := range out {
		b := make([]byte, size)
		for j := range b {
			b[j] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[r.Intn(64)]
		}
		out[i] = ingest.Event{Timestamp: at.Add(time.Duration(i) * time.Second), Source: "old", Message: string(b), Rest: string(b), Attributes: map[string]any{}}
	}
	return out
}

// bigHour443 writes the files of the open hour 14:00 into dir: 100 events
// of 32KB in its database, and 100 of 100KB in one transaction in its WAL.
func bigHour443(t *testing.T, dir string) { hourOf443(t, dir, 100, big443, 1) }

// hour443 is bigHour443 with pre events in the database and 80KB events in
// the WAL.
func hour443(t *testing.T, dir string, pre int) { hourOf443(t, dir, pre, size443, 1) }

// hourOf443 is hour443 with txs transactions in the WAL, each of 100
// events of size bytes.
func hourOf443(t *testing.T, dir string, pre, size, txs int) {
	t.Helper()
	ctx := context.Background()
	src := filepath.Join(t.TempDir(), "src.duckdb")
	c, err := duckdb.OpenWith(ctx, src, duckdb.OpenOptions{CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	at := time.Date(2026, 5, 12, 14, 1, 0, 0, time.UTC)
	if err := c.InsertBatch(ctx, events443(pre, 32000, at)); err != nil {
		t.Fatal(err)
	}
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	for range txs {
		at = at.Add(5 * time.Minute)
		if err := c.InsertBatch(ctx, events443(100, size, at)); err != nil {
			t.Fatal(err)
		}
	}
	active := filepath.Join(dir, "segments", "active")
	if err := os.MkdirAll(active, 0o755); err != nil {
		t.Fatal(err)
	}
	to := duckdb.FilePaths(filepath.Join(active, w14+".duckdb"))
	for i, p := range duckdb.FilePaths(src) {
		b, err := os.ReadFile(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err == nil {
			err = os.WriteFile(to[i], b, 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func hourFiles443(t *testing.T, dir string) []byte {
	t.Helper()
	var all []byte
	for _, p := range duckdb.FilePaths(filepath.Join(dir, "segments", "active", w14+".duckdb")) {
		b, err := os.ReadFile(p)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		all = append(append(all, b...), 0)
	}
	return all
}

type env443 struct {
	disk      *diskspace.Monitor
	t         *testing.T
	dir       string
	clock     *fakeClock
	cat       *catalog.Catalog
	mgr       *segments.Manager
	ceiling   atomic.Int64
	logger    *slog.Logger
	hooks     *segments.DiskHooks
	ceilingOf func(limits.ReplayUse) int64
	spare     int // SpareOpen, 0 for no limit
}

func newEnv443(t *testing.T) *env443 {
	e := &env443{t: t, dir: t.TempDir(), clock: &fakeClock{}}
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	cat, err := catalog.Open(context.Background(), filepath.Join(e.dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	e.cat = cat
	t.Cleanup(func() {
		if e.mgr != nil {
			_ = e.mgr.Close()
		}
		_ = cat.Close()
	})
	return e
}

// start is a server's start under the limits open and seal.
func (e *env443) start(open, seal string) segments.RecoverResult {
	e.t.Helper()
	if e.mgr != nil {
		if err := e.mgr.Close(); err != nil {
			e.t.Fatal(err)
		}
	}
	var spare func() int
	if e.spare > 0 {
		spare = func() int { return e.spare }
	}
	mgr, err := segments.New(segments.Options{
		SpareOpen: spare, Disk: e.disk,
		DataDir: e.dir, Window: time.Hour, SealGrace: time.Second,
		MemoryLimit: open, SealMemoryLimit: seal, CheckpointBytes: 1 << 40,
		Catalog: e.cat, Now: e.clock.Now, Logger: e.logger,
		ReplayCeiling: func(u limits.ReplayUse) int64 {
			if e.ceilingOf != nil {
				return e.ceilingOf(u)
			}
			return e.ceiling.Load()
		},
	})
	if err != nil {
		e.t.Fatal(err)
	}
	e.mgr = mgr
	if e.hooks != nil {
		segments.SetDiskHooks(mgr, *e.hooks)
	}
	rec, err := mgr.Recover(context.Background())
	if err != nil {
		e.t.Fatalf("the start failed: %v", err)
	}
	return rec
}

func (e *env443) count(id string) int64 {
	e.t.Helper()
	n, ok, err := e.mgr.CountActive(context.Background(), id, "SELECT count(*) FROM events")
	if err != nil || !ok {
		e.t.Fatalf("counting %s: open %v, %v", id, ok, err)
	}
	return n
}

func (e *env443) flush(n int) {
	e.t.Helper()
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: e.clock.Now(), Source: "new", Message: "m", Rest: "m", Attributes: map[string]any{}}
	}
	if err := e.mgr.Flush(context.Background(), evs); err != nil {
		e.t.Fatalf("flush: %v", err)
	}
}

func (e *env443) assertUnopened(want bool) {
	e.t.Helper()
	us := e.mgr.Unopened()
	if !want {
		if len(us) != 0 {
			e.t.Fatalf("Unopened() = %+v, want none", us)
		}
		return
	}
	if len(us) != 1 || us[0].ID != w14 || us[0].GivenBytes == 0 {
		e.t.Fatalf("Unopened() = %+v, want %s", us, w14)
	}
	if ids := e.mgr.UnavailableIDs(); fmt.Sprint(ids) != "["+w14+"]" {
		e.t.Errorf("UnavailableIDs() = %v, want [%s]", ids, w14)
	}
	_, open, err := e.mgr.QueryActive(context.Background(), w14, "SELECT 1")
	if !open || !errors.Is(err, diskspace.ErrNeedsMemory) || !errors.Is(err, segments.ErrSegmentUnavailable) {
		e.t.Errorf("reading %s = open %v, %v; want unavailable for memory", w14, open, err)
	}
	if n := e.mgr.Deferred(); n != 0 {
		e.t.Errorf("%d deferred actions, which would pause ingest and seals", n)
	}
}

func (e *env443) sealed() (rows int64, ids []string) {
	e.t.Helper()
	segs, err := e.cat.ListSegments(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	for _, s := range segs {
		if s.State == catalog.StateSealed {
			rows += s.RowCount
			ids = append(ids, s.ID)
		}
	}
	return rows, ids
}

// The start opens an hour whose replay needs more than its limit, and
// the hour then runs under that limit and seals.
func TestRecover443_RaisesMemoryForAnOpenHour(t *testing.T) {
	e := newEnv443(t)
	bigHour443(t, e.dir)
	e.ceiling.Store(enough443)
	rec := e.start("10MB", "64MB")
	if len(rec.Unopened) != 0 {
		t.Fatalf("Unopened = %v, want none", rec.Unopened)
	}
	e.assertUnopened(false)
	if n := e.count(w14); n != 200 {
		t.Errorf("%d events, want 200", n)
	}
	if l := segments.Conn(e.mgr, w14).MemoryLimit(); l != "10MB" {
		t.Errorf("open under %s, want its normal 10MB", l)
	}
	e.start("10MB", "64MB")
	if n := e.count(w14); n != 200 {
		t.Errorf("%d events after another start, want 200", n)
	}
}

// An hour that cannot be opened does not stop the start. Its files stay
// as they are, its new events are stored beside it and survive a
// restart, and once there is memory it opens and both seal.
func TestRecover443_HourThatNeverFits(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	bigHour443(t, e.dir)
	before := hourFiles443(t, e.dir)
	e.ceiling.Store(low443)
	for round := 1; round <= 2; round++ {
		rec := e.start("10MB", "128MB")
		if fmt.Sprint(rec.Unopened) != "["+w14+"]" || len(rec.OpenPending) != 0 {
			t.Fatalf("start %d: Unopened %v, OpenPending %v; want [%s] and none", round, rec.Unopened, rec.OpenPending, w14)
		}
		e.assertUnopened(true)
		// Its events' times are not known: late ones can be of any time
		// before its window's end, and none is after it.
		if lo, hi, ok := e.mgr.ActiveBounds(w14); !ok || !lo.IsZero() || !hi.Equal(time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC)) {
			t.Errorf("bounds %v to %v, known %v; want everything up to the window's end", lo, hi, ok)
		}
		e.flush(10)
		if n := e.count(w14 + "-late-1"); n != int64(10*round) {
			t.Fatalf("start %d: the late segment holds %d events, want %d", round, n, 10*round)
		}
	}
	// A pass before the next try is due leaves it alone, and one after
	// it, still without the memory, waits longer.
	next := e.mgr.Unopened()[0].NextTry
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.mgr.Unopened()[0].NextTry; !got.Equal(next) {
		t.Errorf("tried before its time: next try %v, was %v", got, next)
	}
	e.clock.Set(next)
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.mgr.Unopened()[0].NextTry; got.Sub(next) != 2*time.Minute {
		t.Errorf("next try %v after the second failure, want 2m", got.Sub(next))
	}
	if !bytes.Equal(before, hourFiles443(t, e.dir)) {
		t.Fatal("the files of the hour that cannot be opened changed")
	}

	// The hour ends: its late segment seals while it waits.
	e.clock.Set(time.Date(2026, 5, 12, 15, 0, 5, 0, time.UTC))
	if ids, err := e.mgr.SealOnce(ctx); err != nil || fmt.Sprint(ids) != "["+w14+"-late-1]" {
		t.Fatalf("SealOnce = %v, %v; want the late segment", ids, err)
	}
	if n, lag := e.mgr.SealBacklog(e.clock.Now()); n != 1 || lag <= 0 {
		t.Errorf("seal backlog = %d, %v; want the hour that waits", n, lag)
	}
	if !bytes.Equal(before, hourFiles443(t, e.dir)) {
		t.Fatal("sealing the late segment changed the files of the hour that cannot be opened")
	}

	e.ceiling.Store(enough443)
	e.clock.Set(time.Date(2026, 5, 12, 15, 45, 0, 0, time.UTC))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	e.assertUnopened(false)
	if rows, ids := e.sealed(); rows != 220 || len(ids) != 2 {
		t.Errorf("sealed %d events in %v, want 220 in two segments", rows, ids)
	}
}

// A seal whose first checkpoint runs out of memory reopens the hour with
// more, and does not try the limit that failed again.
func TestSeal443_RaisesAfterItsCheckpointRunsOut(t *testing.T) {
	e := newEnv443(t)
	bigHour443(t, e.dir)
	e.ceiling.Store(enough443)
	e.start("128MB", "10MB")
	e.clock.Set(time.Date(2026, 5, 12, 15, 1, 0, 0, time.UTC))
	if ids, err := e.mgr.SealOnce(context.Background()); err != nil || fmt.Sprint(ids) != "["+w14+"]" {
		t.Fatalf("SealOnce = %v, %v; want %s", ids, err, w14)
	}
	if rows, _ := e.sealed(); rows != 200 {
		t.Errorf("sealed %d events, want 200", rows)
	}
}

// A seal that leaves an hour that cannot be reopened keeps its files. A
// restart, which has more to give, opens it again.
func TestSeal443_HourThatNeverFits(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	bigHour443(t, e.dir)
	e.ceiling.Store(low443)
	e.start("128MB", "10MB")
	if n := e.count(w14); n != 200 {
		t.Fatalf("%d events, want 200", n)
	}
	e.clock.Set(time.Date(2026, 5, 12, 15, 1, 0, 0, time.UTC))
	if ids, err := e.mgr.SealOnce(ctx); err == nil {
		t.Fatalf("SealOnce = %v; the fixture no longer runs out of memory", ids)
	}
	e.assertUnopened(true)
	if lo, hi, ok := e.mgr.ActiveBounds(w14); !ok || lo.IsZero() || lo.After(time.Date(2026, 5, 12, 14, 1, 0, 0, time.UTC)) || hi.IsZero() {
		t.Errorf("bounds %v to %v, known %v; want those it had while it was open", lo, hi, ok)
	}
	// An event of that hour goes to the current one, marked late.
	if err := e.mgr.Flush(ctx, []ingest.Event{{Timestamp: time.Date(2026, 5, 12, 14, 59, 0, 0, time.UTC), Source: "new", Rest: "x", Attributes: map[string]any{}}}); err != nil {
		t.Fatal(err)
	}
	if n := e.count("202605121500"); n != 1 {
		t.Errorf("the current hour holds %d events, want 1", n)
	}
	e.start("128MB", "64MB")
	e.assertUnopened(false)
	if n := e.count(w14); n != 200 {
		t.Errorf("%d events after a restart, want 200", n)
	}
}

// The current hour, broken by a background checkpoint that ran out of
// memory while the server runs, stops taking writes, not ingest.
func TestFlush443_CurrentHourRunsOutOfMemory(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	bigHour443(t, e.dir)
	e.ceiling.Store(low443)
	e.start("128MB", "128MB")
	conn := segments.Conn(e.mgr, w14)
	if err := conn.SetMemoryLimit(ctx, "10MB"); err != nil {
		t.Fatal(err)
	}
	if err := conn.CheckpointAll(ctx); err == nil {
		t.Fatal("the fixture's checkpoint no longer runs out of memory")
	}
	if broken, _ := conn.ReopenState(); !broken {
		t.Fatal("the hour is not broken")
	}
	_, _, err := e.mgr.QueryActive(ctx, w14, "SELECT 1")
	if !errors.Is(err, diskspace.ErrNeedsMemory) {
		t.Errorf("reading the broken hour = %v, want unavailable for memory", err)
	}
	// Before a write or a seal pass closes it, it is named too.
	if us := e.mgr.Unopened(); len(us) != 1 || us[0].ID != w14 || us[0].GivenBytes != low443 {
		t.Errorf("Unopened() of the broken hour = %+v, want %s", us, w14)
	}
	if m := err.Error(); !strings.Contains(m, "above 10MB") || strings.Contains(m, "disk") {
		t.Errorf("its error is %q, want the limit to go above", m)
	}
	e.flush(7)
	e.assertUnopened(true)
	if n := e.count(w14 + "-late-1"); n != 7 {
		t.Errorf("the late segment holds %d events, want 7", n)
	}
	// It opens again once a try is due and there is memory.
	e.ceiling.Store(enough443)
	e.clock.Set(e.mgr.Unopened()[0].NextTry)
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	e.assertUnopened(false)
	if n := e.count(w14); n != 200 {
		t.Errorf("%d events, want 200", n)
	}
	e.flush(3)
	if n := e.count(w14); n != 203 {
		t.Errorf("%d events after a flush, want 203: the hour takes its writes again", n)
	}
}

// Writes, searches and the seal loop beside an hour that opens and
// closes: each event is stored once and no read sees a part. Run with
// -race.
func TestUnopened443_Concurrent(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	bigHour443(t, e.dir)
	e.ceiling.Store(low443)
	e.start("10MB", "10MB")
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			n, _, err := e.mgr.CountActive(ctx, w14, "SELECT count(*) FROM events")
			if err == nil && n < 200 {
				t.Errorf("a read saw %d of the hour's events, want at least 200", n)
			}
			_ = e.mgr.UnavailableIDs()
			_, _ = e.mgr.SealBacklog(e.clock.Now())
		}
	}()
	flushed := make(chan struct{})
	go func() {
		defer close(flushed)
		for range 30 {
			evs := []ingest.Event{{Timestamp: e.clock.Now(), Source: "new", Rest: "x", Attributes: map[string]any{}}}
			if err := e.mgr.Flush(ctx, evs); err != nil {
				t.Errorf("flush: %v", err)
			}
		}
	}()
	e.clock.Set(e.clock.Now().Add(2 * time.Minute))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	e.ceiling.Store(enough443)
	e.clock.Set(e.clock.Now().Add(10 * time.Minute))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	<-flushed
	close(stop)
	<-done
	e.assertUnopened(false)
	if n := e.count(w14) + e.count(w14+"-late-1"); n != 230 {
		t.Errorf("%d events, want 230", n)
	}
}

// A leftover file whose count and fold need more than the seal limit
// gets it, and is reserved for its late seal.
func TestLateSeal443_RaisesForTheFold(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	bigHour443(t, e.dir)
	// The hour's row says it is archived with other contents, so its
	// files are counted, differ, and are sealed late.
	if err := e.cat.InsertSegment(ctx, catalog.Segment{ID: w14, State: catalog.StateArchived, RowCount: 5,
		TimeStart: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), TimeEnd: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC), CreatedAt: e.clock.Now()}); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 16, 30, 0, 0, time.UTC))
	late := filepath.Join(e.dir, "segments", "active", w14+"-late-2.duckdb.b")
	run := func() {
		e.start("128MB", "10MB")
		for range 3 {
			e.mgr.RunQueueOnce(ctx)
			e.clock.Set(e.clock.Now().Add(time.Hour))
		}
	}
	e.ceiling.Store(low443)
	run()
	if _, err := os.Stat(late); err == nil {
		t.Fatal("folded without the memory; the fixture no longer needs a raise")
	}
	e.ceiling.Store(enough443)
	run()
	n, err := duckdb.CountFiles(ctx, []string{late}, duckdb.PrivateOptions{TempDir: t.TempDir()})
	if err != nil || n[0] != 200 {
		t.Errorf("the reserved late file holds %v events, %v; want 200", n, err)
	}
	if _, err := os.Stat(late + ".wal"); err == nil {
		t.Error("a WAL is left next to the reserved late file")
	}
}

// An hour that waited for disk at the start and then turns out to need
// memory stops waiting for disk, which would hold every seal and all
// ingest back until a restart: whether the seal loop finds out or a write
// does, for the hour's own files and for a late segment's.
func TestDeferred443_DiskFullThenMemory(t *testing.T) {
	ctx := context.Background()
	for _, by := range []string{"seal loop", "write"} {
		for _, late := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, late %v", by, late), func(t *testing.T) {
				e := newEnv443(t)
				bigHour443(t, e.dir)
				id := w14
				if late {
					id = w14 + "-late-1"
					active := filepath.Join(e.dir, "segments", "active")
					to := duckdb.FilePaths(filepath.Join(active, id+".duckdb"))
					for i, p := range duckdb.FilePaths(filepath.Join(active, w14+".duckdb")) {
						if err := os.Rename(p, to[i]); err != nil && !errors.Is(err, os.ErrNotExist) {
							t.Fatal(err)
						}
					}
					// The window's own row says it has sealed, so its
					// writes go to the late segment.
					if err := e.cat.InsertSegment(ctx, catalog.Segment{ID: w14, State: catalog.StateArchived, RowCount: 1,
						TimeStart: e.clock.Now(), TimeEnd: e.clock.Now(), CreatedAt: e.clock.Now()}); err != nil {
						t.Fatal(err)
					}
				}
				var full atomic.Bool
				full.Store(true)
				e.hooks = &segments.DiskHooks{OpenFile: func(path string) error {
					if full.Load() && strings.HasSuffix(path, string(filepath.Separator)+id+".duckdb") {
						return diskspace.ErrDiskFull
					}
					return nil
				}}
				e.ceiling.Store(low443)
				rec := e.start("10MB", "64MB")
				if fmt.Sprint(rec.OpenPending) != "["+id+"]" || e.mgr.Deferred() != 1 {
					t.Fatalf("OpenPending %v, %d deferred; want %s to wait for disk", rec.OpenPending, e.mgr.Deferred(), id)
				}
				full.Store(false)
				if by == "write" {
					e.flush(5)
				} else if _, err := e.mgr.SealOnce(ctx); err != nil {
					t.Fatal(err)
				}
				if n := e.mgr.Deferred(); n != 0 {
					t.Fatalf("%d actions still wait for disk, which pauses ingest and seals", n)
				}
				if us := e.mgr.Unopened(); len(us) != 1 || us[0].ID != id {
					t.Fatalf("Unopened() = %+v, want %s", us, id)
				}
				e.flush(5)
				// Later windows seal.
				e.clock.Set(time.Date(2026, 5, 12, 15, 10, 0, 0, time.UTC))
				if ids, err := e.mgr.SealOnce(ctx); err != nil || len(ids) != 1 {
					t.Errorf("SealOnce = %v, %v; want the late segment sealed", ids, err)
				}
			})
		}
	}
}

// watch443 looks at the manager when the line about a closed hour is
// logged.
type watch443 struct {
	slog.Handler
	seen func(slog.Record)
}

func (h watch443) Handle(_ context.Context, r slog.Record) error { h.seen(r); return nil }

func (h watch443) Enabled(context.Context, slog.Level) bool { return true }

// A closed hour leaves the open ones in the same step, so no seal takes
// it in between and is left with a closed database. The log line gives
// the figure to go above.
func TestUnopened443_ClosesInOneStep(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	bigHour443(t, e.dir)
	lines := 0
	e.logger = slog.New(watch443{slog.DiscardHandler, func(r slog.Record) {
		if !strings.HasPrefix(r.Message, "an open segment needs more memory") {
			return
		}
		lines++
		if st := segments.StateOf(e.mgr); len(st.Active) != 0 {
			t.Errorf("%v still open when it is marked closed", st.Active)
		}
		if !strings.Contains(r.Message, "above the memory given") {
			t.Errorf("the log does not say what to go above: %s", r.Message)
		}
		given := ""
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "given" {
				given = a.Value.String()
			}
			return true
		})
		if given != "10MB" {
			t.Errorf("given = %q, want 10MB", given)
		}
	}})
	e.ceiling.Store(low443)
	e.start("128MB", "128MB")
	conn := segments.Conn(e.mgr, w14)
	if err := conn.SetMemoryLimit(ctx, "10MB"); err != nil {
		t.Fatal(err)
	}
	_ = conn.CheckpointAll(ctx)
	e.flush(1)
	if lines != 1 {
		t.Errorf("%d lines about the closed hour, want 1", lines)
	}
}

// An hour whose replay fits a raised limit opens though its checkpoint
// does not, at a start and from the seal loop.
func TestUnopened443_OpensWhenOnlyTheCheckpointDoesNotFit(t *testing.T) {
	e := newEnv443(t)
	// The replay needs 11MB and is estimated at 20MB, and the checkpoint
	// needs all three transactions' 27MB.
	hourOf443(t, e.dir, 200, 45000, 3)
	e.ceiling.Store(low443)
	e.start("10MB", "10MB")
	e.assertUnopened(true)
	e.ceiling.Store(20_000_000)
	e.clock.Set(e.mgr.Unopened()[0].NextTry)
	if _, err := e.mgr.SealOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.assertUnopened(false)
	if n := e.count(w14); n != 500 {
		t.Errorf("%d events, want 500", n)
	}
	if l := segments.Conn(e.mgr, w14).MemoryLimit(); l != "10MB" {
		t.Errorf("open under %s, want its normal 10MB", l)
	}
}

// Two tries that ended with the process are told apart from too little
// memory: the marker to delete, and when it is tried again.
func TestUnopened443_AfterTheProcessEndedTwice(t *testing.T) {
	err := &duckdb.ReplayMemoryError{Path: "x/202605121400.duckdb.b", Need: 17e6, Ceiling: 128e6, Deaths: 2, Marker: "x/202605121400.duckdb.b.replaying"}
	u := segments.DescribeUnopened(w14, err)
	if u.Deaths != 2 || u.Marker != "202605121400.duckdb.b.replaying" || u.NeedBytes != 0 {
		t.Errorf("%+v", u)
	}
	if a := u.Advice(); strings.Contains(a, "memory_limits") || !strings.Contains(a, "Admin view or the log") {
		t.Errorf("advice %q sends the reader to a setting that does not help", a)
	}
}

// Large events at a steady rate on a host with nothing to spare, whose
// checkpoints, under less than the writes, run out again and again: no hour is closed, its own files
// or a late segment's, and every event that was stored stays searchable,
// also after a restart and once the hour has ended.
func TestFlush443_LargeEventsCloseNoHour(t *testing.T) {
	ctx := context.Background()
	const limit, low = "32MB", "11MB"
	for _, late := range []bool{false, true} {
		for _, sh := range []struct{ size, flush int }{{32 << 10, 25}, {120 << 10, 6}, {512 << 10, 2}} {
			t.Run(fmt.Sprintf("%dKB, late %v", sh.size>>10, late), func(t *testing.T) {
				e := newEnv443(t)
				e.logger = slog.New(slog.DiscardHandler)
				id := w14
				if late {
					id = w14 + "-late-1"
					if err := e.cat.InsertSegment(ctx, catalog.Segment{ID: w14, State: catalog.StateArchived, RowCount: 1,
						TimeStart: e.clock.Now(), TimeEnd: e.clock.Now(), CreatedAt: e.clock.Now()}); err != nil {
						t.Fatal(err)
					}
				}
				e.ceiling.Store(11e6)
				e.start(limit, limit)
				stored, failed := int64(0), 0
				check := func(when string) {
					t.Helper()
					if us := e.mgr.Unopened(); len(us) != 0 {
						t.Fatalf("%s: closed %+v", when, us)
					}
					if n := e.count(id); n != stored {
						t.Fatalf("%s: %d events, want the %d stored", when, n, stored)
					}
				}
				// The checkpoint runs after a write and not by itself, so
				// nothing here depends on timing: after each one, once the
				// WAL alone is more than a checkpoint can hold.
				for i := 0; failed < 4; i += sh.flush {
					if i*sh.size > 64<<20 {
						t.Fatalf("no checkpoint failed in %d events; the shape no longer tests anything", i)
					}
					evs := events443(sh.flush, sh.size, e.clock.Now())
					for j := range evs {
						evs[j].Rest = ""
					}
					// One that DuckDB refuses is not stored, and is retried
					// by the flusher.
					if e.mgr.Flush(ctx, evs) == nil {
						stored += int64(sh.flush)
					}
					if us := e.mgr.Unopened(); len(us) != 0 {
						t.Fatalf("closed after %d events: %+v", i, us)
					}
					conn := segments.Conn(e.mgr, id)
					if conn.WALBytes() < 26e6 {
						continue
					}
					if err := conn.SetMemoryLimit(ctx, low); err != nil {
						t.Fatal(err)
					}
					if conn.CheckpointAll(ctx) != nil {
						failed++
					}
					if err := conn.SetMemoryLimit(ctx, limit); err != nil {
						t.Fatal(err)
					}
				}
				check("after the writes")
				e.start(limit, limit)
				check("after a restart")
				e.clock.Set(time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC))
				e.flush(1)
				check("once the hour has ended")
				t.Logf("%d stored, %d failed checkpoints", stored, failed)
			})
		}
	}
}

// Large events that JSON escapes to six times their size, one to a flush,
// stay searchable through checkpoints that run out of memory under the
// seal's limit, and after a restart: the replay after each needs more
// than the least its WAL says it may.
func TestReopen443_EscapedEventsStaySearchable(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	e.logger = slog.New(slog.DiscardHandler)
	e.ceiling.Store(128e6)
	e.start("128MB", "128MB") // to write them without a checkpoint
	lt := strings.Repeat("<", 2<<20)
	for range 6 {
		if err := e.mgr.Flush(ctx, []ingest.Event{{Timestamp: e.clock.Now(), Source: "new", Rest: lt, Attributes: map[string]any{"m": lt}}}); err != nil {
			t.Fatal(err)
		}
	}
	// As a kill leaves them: a close checkpoints.
	files := duckdb.FilePaths(filepath.Join(e.dir, "segments", "active", w14+".duckdb"))
	kept := map[string][]byte{}
	for _, p := range files {
		b, err := os.ReadFile(p)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		kept[p] = b
	}
	if err := e.mgr.Close(); err != nil {
		t.Fatal(err)
	}
	e.mgr = nil
	for p, b := range kept {
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	e.ceiling.Store(38e6)
	check := func(when string) {
		t.Helper()
		if us := e.mgr.Unopened(); len(us) != 0 {
			t.Fatalf("%s: closed %+v", when, us)
		}
		if n := e.count(w14); n != 6 {
			t.Fatalf("%s: %d events, want 6", when, n)
		}
	}
	for range 2 {
		e.start("38MB", "19MB")
		check("after a start")
		for i := range 3 {
			conn := segments.Conn(e.mgr, w14)
			if err := conn.SetMemoryLimit(ctx, "19MB"); err != nil {
				t.Fatal(err)
			}
			// Only the file that is due: the other one, empty, would do.
			if err := conn.SetCheckpointThreshold(ctx, "1MB"); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.CheckpointIfDue(ctx); err == nil {
				t.Fatal("the checkpoint no longer runs out of memory; the fixture shows nothing")
			}
			check(fmt.Sprintf("after failed checkpoint %d", i+1))
		}
	}
}

// moveTo443 renames the files of the hour in dir to id's.
func moveTo443(t *testing.T, dir, id string) {
	t.Helper()
	active := filepath.Join(dir, "segments", "active")
	to := duckdb.FilePaths(filepath.Join(active, id+".duckdb"))
	for i, p := range duckdb.FilePaths(filepath.Join(active, w14+".duckdb")) {
		if err := os.Rename(p, to[i]); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
}

// A start with several segments of one hour opens the ones that take the
// writes first, always in the same order, and only as many as there is
// memory for. The rest are named by searches and open as the others seal.
func TestRecover443_OpensNoMoreThanFit(t *testing.T) {
	ctx := context.Background()
	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk full first %v", disk), func(t *testing.T) {
			e := newEnv443(t)
			for _, n := range []int{1, 2, 3, 4} {
				hour443(t, e.dir, n)
				moveTo443(t, e.dir, fmt.Sprintf("%s-late-%d", w14, n))
			}
			hour443(t, e.dir, 5)
			hour443(t, filepath.Join(e.dir, "x"), 6)
			prev := filepath.Join(e.dir, "x", "segments", "active")
			for i, p := range duckdb.FilePaths(filepath.Join(prev, w14+".duckdb")) {
				b, err := os.ReadFile(p)
				if err == nil {
					err = os.WriteFile(duckdb.FilePaths(filepath.Join(e.dir, "segments", "active", "202605121300.duckdb"))[i], b, 0o644)
				}
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
			}
			var opened []string
			var full atomic.Bool
			full.Store(disk)
			e.hooks = &segments.DiskHooks{OpenFile: func(p string) error {
				if full.Load() {
					return diskspace.ErrDiskFull
				}
				opened = append(opened, strings.TrimSuffix(filepath.Base(p), ".duckdb"))
				return nil
			}}
			e.spare = 1
			e.ceiling.Store(enough443)
			rec := e.start("64MB", "64MB")
			if disk {
				full.Store(false)
				if _, err := e.mgr.SealOnce(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if got := fmt.Sprint(opened); got != "["+w14+" "+w14+"-late-4 202605121300]" {
				t.Fatalf("opened %s", got)
			}
			if !disk && fmt.Sprint(rec.Waiting) != fmt.Sprintf("[%[1]s-late-3 %[1]s-late-2 %[1]s-late-1]", w14) {
				t.Errorf("Waiting = %v", rec.Waiting)
			}
			us := e.mgr.Unopened()
			if len(us) != 3 || !us[0].Waits || !strings.Contains(us[0].Advice(), "wait for its turn") {
				t.Fatalf("Unopened() = %+v, want three that wait", us)
			}
			if _, open, err := e.mgr.QueryActive(ctx, w14+"-late-2", "SELECT 1"); !open || !errors.Is(err, diskspace.ErrNeedsMemory) {
				t.Errorf("reading one that waits = open %v, %v; want unavailable", open, err)
			}
			if n := e.mgr.Deferred(); n != 0 {
				t.Errorf("%d deferred, which pauses ingest", n)
			}
			// While the hour is open they stay closed, and nothing is lost.
			if _, err := e.mgr.SealOnce(ctx); err != nil {
				t.Fatal(err)
			}
			e.flush(1)
			if n := len(e.mgr.Unopened()); n != 3 {
				t.Errorf("%d closed after a pass, want 3", n)
			}
			for i := range 6 {
				e.clock.Set(time.Date(2026, 5, 12, 15, 1+i, 0, 0, time.UTC))
				if _, err := e.mgr.SealOnce(ctx); err != nil {
					t.Fatal(err)
				}
				if st := segments.StateOf(e.mgr); len(st.Active) > 2 {
					t.Errorf("%v open at once", st.Active)
				}
			}
			e.assertUnopened(false)
			if rows, ids := e.sealed(); rows != 1+2+3+4+5+6+6*100+1 || len(ids) != 6 {
				t.Errorf("sealed %d events in %v, want 622 in 6 segments", rows, ids)
			}
		})
	}
}

// An hour whose segments keep running out of memory gets a few late ones
// at once, and then one after a wait, so writes cannot make a segment
// each. The events wait for it and are not lost.
func TestFlush443_LateSegmentsArePaced(t *testing.T) {
	ctx := context.Background()
	e := newEnv443(t)
	bigHour443(t, e.dir)
	e.ceiling.Store(low443)
	e.start("128MB", "128MB")
	closeIt := func(id string) {
		t.Helper()
		conn := segments.Conn(e.mgr, id)
		if err := conn.SetMemoryLimit(ctx, "10MB"); err != nil {
			t.Fatal(err)
		}
		if err := conn.CheckpointAll(ctx); err == nil {
			t.Fatal("the fixture's checkpoint no longer runs out of memory")
		}
	}
	big := func(id string) {
		t.Helper()
		for i := range 2 {
			if err := e.mgr.Flush(ctx, events443(100, big443, e.clock.Now())); err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				if err := segments.Conn(e.mgr, id).CheckpointAll(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	id := w14
	for n := 1; n <= 3; n++ {
		closeIt(id)
		id = fmt.Sprintf("%s-late-%d", w14, n)
		big(id)
	}
	for _, wait := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 4 * time.Minute} {
		closeIt(id)
		evs := []ingest.Event{{Timestamp: e.clock.Now(), Source: "new", Rest: "held", Attributes: map[string]any{}}}
		for i := range 3 {
			err := e.mgr.Flush(ctx, evs)
			if i == 0 && err != nil {
				continue // the write that finds the segment broken
			}
			if err == nil || !strings.Contains(err.Error(), "until "+e.clock.Now().Add(wait).Format(time.RFC3339)) {
				t.Fatalf("flush = %v; want it held for %v", err, wait)
			}
		}
		e.clock.Set(e.clock.Now().Add(wait))
		if err := e.mgr.Flush(ctx, evs); err != nil {
			t.Fatalf("flush after the wait: %v", err)
		}
		var n int
		_, _ = fmt.Sscanf(strings.TrimPrefix(id, w14+"-late-"), "%d", &n)
		id = fmt.Sprintf("%s-late-%d", w14, n+1)
		if got := e.count(id); got != 1 {
			t.Fatalf("%s holds %d events, want the one that was held", id, got)
		}
		big(id)
	}
}

// Tries that ended with the process stop a raise only: a segment closed
// under its seal's lower limit opens under the open limit its replay
// fits.
func TestUnopened443_DeathsDoNotKeepAnHourThatFits(t *testing.T) {
	e := newEnv443(t)
	bigHour443(t, e.dir)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(exe)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range duckdb.FilePaths(filepath.Join(e.dir, "segments", "active", w14+".duckdb")) {
		if strings.HasSuffix(p, ".wal") {
			continue
		}
		mark := fmt.Sprintf(`{"deaths":2,"ceiling":%d,"build":"%d %d","wals":[0]}`, int64(1e12), st.Size(), st.ModTime().UnixNano())
		if err := os.WriteFile(p+".replaying", []byte(mark), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	reopened := false
	e.logger = slog.New(watch443{slog.DiscardHandler, func(r slog.Record) {
		reopened = reopened || strings.HasPrefix(r.Message, "opened a segment that was closed for memory")
	}})
	e.ceiling.Store(enough443)
	e.start("64MB", "10MB")
	e.clock.Set(time.Date(2026, 5, 12, 15, 1, 0, 0, time.UTC))
	if ids, err := e.mgr.SealOnce(context.Background()); err == nil {
		t.Fatalf("SealOnce = %v; the fixture no longer runs out of memory", ids)
	}
	us := e.mgr.Unopened()
	if len(us) != 1 || us[0].Deaths != 2 {
		t.Fatalf("Unopened() = %+v, want the hour closed for its deaths", us)
	}
	e.clock.Set(us[0].NextTry)
	_, _ = e.mgr.SealOnce(context.Background())
	if !reopened {
		t.Errorf("the hour stayed closed: %+v", e.mgr.Unopened())
	}
}

// The ceiling a marker records is the same however many segments are open
// and whether the server is starting.
func TestReplayGrant443_MarkIsSteady(t *testing.T) {
	e := newEnv443(t)
	e.ceilingOf = func(u limits.ReplayUse) int64 {
		c := int64(500e6) - int64(u.Open)*100e6
		if !u.Startup {
			c -= 200e6
		}
		return c
	}
	e.start("64MB", "64MB")
	before := segments.ReplayGrant443(e.mgr, w14)
	e.flush(1)
	after := segments.ReplayGrant443(e.mgr, w14)
	if before.Ceiling == after.Ceiling || before.Mark != 500e6 || after.Mark != before.Mark {
		t.Errorf("before %+v, after %+v; want a lower ceiling with the same mark", before, after)
	}
}

// turns443 is a start with an ended hour of four segments, its own of
// 105 events and late ones of 101 to 103, of which two may be open.
func turns443(t *testing.T, fail func(id string) error) (e *env443, opens map[string]int) {
	t.Helper()
	e = newEnv443(t)
	for _, n := range []int{1, 2, 3} {
		hour443(t, e.dir, n)
		moveTo443(t, e.dir, fmt.Sprintf("%s-late-%d", w14, n))
	}
	hour443(t, e.dir, 5)
	opens = map[string]int{}
	e.hooks = &segments.DiskHooks{OpenFile: func(p string) error {
		opens[strings.TrimSuffix(filepath.Base(p), ".duckdb")]++
		return nil
	}}
	e.logger = slog.New(slog.DiscardHandler)
	e.spare = 1
	e.ceiling.Store(enough443)
	e.start("64MB", "64MB")
	segments.SetSealingHooks(e.mgr, segments.SealingHooks{ExportErr: fail})
	clear(opens)
	e.clock.Set(time.Date(2026, 5, 12, 15, 0, 5, 0, time.UTC))
	return e, opens
}

// The segments of an ended hour whose seals keep failing take turns with
// the ones that wait: one that can seal does, none is left out, places do
// not change with every pass, and each event is readable or its segment
// is named.
func TestSeal443_FailingSealsTakeTurns(t *testing.T) {
	t.Run("one can seal", func(t *testing.T) { takeTurns443(t, w14+"-late-1") })
	t.Run("none can seal", func(t *testing.T) { takeTurns443(t, "") })
}

func takeTurns443(t *testing.T, fits string) {
	ctx := context.Background()
	var broken atomic.Bool
	broken.Store(true)
	e, opens := turns443(t, func(id string) error {
		if broken.Load() && id != fits {
			return errors.New("this one cannot seal")
		}
		return nil
	})
	rows := map[string]int64{w14: 105, w14 + "-late-2": 102, w14 + "-late-3": 103}
	if fits == "" {
		rows[w14+"-late-1"] = 101
	}
	sealedAt, idle := -1, map[string]int{}
	const passes = 300 // one a minute
	for i := range passes {
		_, _ = e.mgr.SealOnce(ctx)
		if _, ids := e.sealed(); sealedAt < 0 && len(ids) == 1 && ids[0] == fits {
			sealedAt = i
		}
		if st := segments.StateOf(e.mgr); len(st.Active) > 2 || sealedAt >= 0 && i > sealedAt && len(st.Active) != 2 {
			t.Fatalf("pass %d: %v open, want two", i, st.Active)
		}
		closed := fmt.Sprint(e.mgr.UnavailableIDs())
		for id, want := range rows {
			if strings.Contains(closed, id+" ") || strings.Contains(closed, id+"]") {
				if idle[id]++; idle[id] > 90 {
					t.Fatalf("pass %d: %s has been closed for %d minutes", i, id, idle[id])
				}
				if _, _, err := e.mgr.QueryActive(ctx, id, "SELECT 1"); !errors.Is(err, diskspace.ErrNeedsMemory) {
					t.Fatalf("pass %d: reading %s = %v, want unavailable", i, id, err)
				}
				continue
			}
			idle[id] = 0
			if n := e.count(id); n != want {
				t.Fatalf("pass %d: %s has %d events, want %d", i, id, n, want)
			}
		}
		e.clock.Set(e.clock.Now().Add(time.Minute))
	}
	if fits != "" && (sealedAt < 0 || sealedAt > 5) {
		t.Errorf("the segment that can seal did so in pass %d, want one of the first", sealedAt)
	}
	lo, hi := passes, 0
	for id := range rows {
		lo, hi = min(lo, opens[id]), max(hi, opens[id])
	}
	// Each open counts twice. Seals back off to one in 30 minutes each,
	// so that is at most about 15 opens of a segment in 5 hours.
	if lo < 10 || hi > 36 || hi > lo+lo/2 {
		t.Errorf("opened %v times in 5 hours, want even turns that follow the seals", opens)
	}
	broken.Store(false)
	for range 90 {
		_, _ = e.mgr.SealOnce(ctx)
		e.clock.Set(e.clock.Now().Add(time.Minute))
	}
	e.assertUnopened(false)
	if n, ids := e.sealed(); n != 105+101+102+103 || len(ids) != 4 {
		t.Errorf("sealed %d events in %v, want 411 in 4", n, ids)
	}
}

// The places beside the first segment of each hour are for all hours: the
// segments of an ended hour that cannot seal do not keep the late one of
// another closed, before or after that one has ended.
func TestSeal443_TurnsAcrossHours(t *testing.T) {
	const w15 = "202605121500"
	for _, tc := range []struct {
		name   string
		hour   time.Time // when the server starts
		passes int
	}{
		{"the other hour is still open", time.Date(2026, 5, 12, 15, 30, 0, 0, time.UTC), 5},
		{"both have ended", time.Date(2026, 5, 12, 16, 0, 5, 0, time.UTC), 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			e := newEnv443(t)
			for _, id := range []string{w14 + "-late-1", w14 + "-late-2", w15, w15 + "-late-1"} {
				hour443(t, e.dir, 1)
				moveTo443(t, e.dir, id)
			}
			hour443(t, e.dir, 5)
			e.logger = slog.New(slog.DiscardHandler)
			e.spare = 1
			e.ceiling.Store(enough443)
			// The ended hour takes the spare place first, as it does when
			// the server runs as it ends.
			e.start("64MB", "64MB")
			segments.SetSealingHooks(e.mgr, segments.SealingHooks{ExportErr: func(id string) error {
				if strings.HasPrefix(id, w14) {
					return errors.New("this one cannot seal")
				}
				return nil
			}})
			e.clock.Set(tc.hour)
			opened := map[string]bool{}
			for i := range 120 {
				_, _ = e.mgr.SealOnce(ctx)
				st := segments.StateOf(e.mgr)
				if len(st.Active) > 3 {
					t.Fatalf("pass %d: %v open, want no more than three", i, st.Active)
				}
				for _, id := range st.Active {
					opened[id] = true
				}
				if _, ids := e.sealed(); len(ids) > 0 {
					opened[w15+"-late-1"] = opened[w15+"-late-1"] || strings.Contains(fmt.Sprint(ids), w15+"-late-1")
				}
				if i == tc.passes && !opened[w15+"-late-1"] {
					t.Errorf("the late segment of the other hour had no turn in %d passes; open: %v", i, st.Active)
				}
				e.clock.Set(e.clock.Now().Add(time.Minute))
			}
			for _, id := range []string{w14, w14 + "-late-1", w14 + "-late-2", w15 + "-late-1"} {
				if !opened[id] {
					t.Errorf("%s had no turn", id)
				}
			}
			if _, ids := e.sealed(); fmt.Sprint(ids) != "["+w15+" "+w15+"-late-1]" && fmt.Sprint(ids) != "["+w15+"-late-1 "+w15+"]" {
				t.Errorf("sealed %v, want both of the other hour", ids)
			}
		})
	}
}

// openNow443 is the open segments of e, sorted.
func openNow443(e *env443) string { return fmt.Sprint(segments.StateOf(e.mgr).Active) }

// An open segment keeps its place while its hour is open, though a seal on
// demand fails.
func TestSeal443_NoTurnsWhileTheHourIsOpen(t *testing.T) {
	ctx := context.Background()
	e, _ := turns443(t, func(string) error { return errors.New("no seal") })
	e.clock.Set(time.Date(2026, 5, 12, 14, 40, 0, 0, time.UTC))
	before := openNow443(e)
	sealing := make(chan struct{})
	go func() {
		defer close(sealing)
		if res, err := e.mgr.SealNow(ctx, segments.SealWatch{}); err != nil || len(res) == 0 || res[0].Err == nil {
			t.Errorf("SealNow = %+v, %v; want a failed seal", res, err)
		}
	}()
	for running := true; running; {
		_, _ = e.mgr.SealOnce(ctx)
		select {
		case <-sealing:
			running = false
		case <-time.After(10 * time.Millisecond):
		}
	}
	_, _ = e.mgr.SealOnce(ctx)
	if got := openNow443(e); got != before {
		t.Errorf("%s open, want %s", got, before)
	}
}

// Once the hour has ended an open segment keeps its place until its own
// seal has failed, a waiting one whose replay does not fit takes none, and
// the one open the longest leaves first.
func TestSeal443_WhoKeepsItsPlace(t *testing.T) {
	ctx := context.Background()
	e, _ := turns443(t, func(string) error { return errors.New("no seal") })
	first := "[" + w14 + " " + w14 + "-late-3]"
	pass := func(why, want string) {
		t.Helper()
		_, _ = e.mgr.SealOnce(ctx)
		if got := openNow443(e); got != want {
			t.Fatalf("%s: %s open, want %s", why, got, want)
		}
		e.clock.Set(e.clock.Now().Add(10 * time.Second))
	}
	pass("before a seal had failed", first)
	for _, id := range []string{w14 + "-late-1", w14 + "-late-2"} {
		segments.SetReplayNeedsMemory443(e.mgr, id)
	}
	pass("neither waiting one fits, and both have failed to seal", first)
	segments.SetDiskHooks(e.mgr, *e.hooks)
	segments.SetReplayNeedsMemory443(e.mgr, w14+"-late-2")
	e.clock.Set(e.clock.Now().Add(time.Hour))
	pass("one fits", "["+w14+"-late-1 "+w14+"-late-3]")
}

// Late events and reads of a segment that gives its place are stored once
// and see all of it or none. Run with -race.
func TestSeal443_GivesItsPlaceUnderLoad(t *testing.T) {
	ctx := context.Background()
	e, _ := turns443(t, func(string) error { return errors.New("no seal") })
	stop, done := make(chan struct{}), make(chan struct{})
	stored := 0
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			ev := ingest.Event{Timestamp: time.Date(2026, 5, 12, 14, 59, 0, 0, time.UTC), Source: "late", Rest: "x", Attributes: map[string]any{}}
			if err := e.mgr.Flush(ctx, []ingest.Event{ev}); err != nil {
				t.Errorf("flush: %v", err)
				return
			}
			stored++
			for _, id := range []string{w14, w14 + "-late-3"} {
				n, _, err := e.mgr.CountActive(ctx, id, "SELECT count(*) FROM events")
				if err == nil && n < 103 || err != nil && !errors.Is(err, diskspace.ErrNeedsMemory) {
					t.Errorf("reading %s: %d, %v", id, n, err)
				}
			}
		}
	}()
	for range 40 {
		_, _ = e.mgr.SealOnce(ctx)
		e.clock.Set(e.clock.Now().Add(time.Minute))
	}
	close(stop)
	<-done
	segments.SetSealingHooks(e.mgr, segments.SealingHooks{})
	for range 90 {
		_, _ = e.mgr.SealOnce(ctx)
		e.clock.Set(e.clock.Now().Add(time.Minute))
	}
	if n, _ := e.sealed(); n != int64(411+stored) {
		t.Errorf("sealed %d events, want 411 and the %d late ones", n, stored)
	}
}

// A seal delayed for disk gives its place too, after a while.
func TestSeal443_DelayedSealGivesItsPlace(t *testing.T) {
	ctx := context.Background()
	var free atomic.Int64
	free.Store(50 * gib)
	e, opens := turns443(t, nil)
	mon, err := diskspace.New(diskspace.Options{
		Dirs:  []diskspace.Dir{{Name: "data", Path: e.dir}},
		Terms: diskspace.Terms{ExpectedGrowth: 1000, SealSeconds: 1, Window: time.Hour},
		Measure: func(string) (diskspace.Usage, error) {
			return diskspace.Usage{Free: free.Load(), Total: 100 * gib}, nil
		},
		Device: func(string) (uint64, error) { return 1, nil },
		Now:    e.clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	e.disk = mon
	e.start("64MB", "64MB")
	clear(opens)
	free.Store(1 << 20)
	for i := range 11 {
		if len(opens) != 0 {
			t.Fatalf("opened %v after %d minutes", opens, i)
		}
		_, _ = e.mgr.SealOnce(ctx)
		e.clock.Set(e.clock.Now().Add(time.Minute))
	}
	_, _ = e.mgr.SealOnce(ctx)
	if opens[w14+"-late-1"] == 0 {
		t.Errorf("opened %v after 11 minutes, want a waiting segment", opens)
	}
}

// A write that had chosen a segment just before it gives its place goes
// to the current one.
func TestSeal443_WriteAsItGivesItsPlace(t *testing.T) {
	ctx := context.Background()
	e, _ := turns443(t, func(string) error { return errors.New("no seal") })
	_, _ = e.mgr.SealOnce(ctx) // its seal fails
	e.clock.Set(e.clock.Now().Add(time.Second))
	segments.SetTestHooks(e.mgr, segments.TestHooks{AfterResolve: func(ids []string) {
		if fmt.Sprint(ids) != "["+w14+"]" {
			t.Fatalf("the write chose %v", ids)
		}
		_, _ = e.mgr.SealOnce(ctx)
		if fmt.Sprint(segments.StateOf(e.mgr).Active) == "" || !strings.Contains(fmt.Sprint(e.mgr.UnavailableIDs()), w14+" ") {
			t.Fatalf("%s did not give its place", w14)
		}
	}})
	late := time.Date(2026, 5, 12, 14, 59, 0, 0, time.UTC)
	if err := e.mgr.Flush(ctx, []ingest.Event{{Timestamp: late, Source: "late", Rest: "x", Attributes: map[string]any{}}}); err != nil {
		t.Fatal(err)
	}
	if n := e.count("202605121500"); n != 1 {
		t.Errorf("the current hour has %d events, want the late one", n)
	}
}

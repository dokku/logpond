package query_test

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

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// Reads of a sealing hour (#209): the 13:00 hour holds sealRows209
// events and seals while search, count, histogram, export and event
// lookups run; every one reads each row once.

const (
	sealRows209 = 40
	sealHour209 = "202605121300"
)

func sealingFixture209(t *testing.T) (*hourFixture, *query.Executor, string) {
	t.Helper()
	fx := newHourFixture(t, 0)
	fx.write(t, 13, sealRows209, "h13", map[string]any{"k": "a"})
	fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	exec := query.NewExecutor(fx.cat, fx.mgr, nil)
	t.Cleanup(exec.Close)
	return fx, exec, fx.dir
}

var range209 = query.Request{
	From: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 13, 59, 59, 0, time.UTC),
	MaxTimeRange: 24 * time.Hour, Limit: query.ExportMaxRows,
}

func count209(t *testing.T, exec *query.Executor) int64 {
	t.Helper()
	n, _, _, _, err := exec.Count(context.Background(), range209, 0)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

// holdSeal209 stops the seal of 13:00 after its export, until release.
func holdSeal209(fx *hourFixture) (reached <-chan struct{}, release func()) {
	r, l := make(chan struct{}), make(chan struct{})
	var once, lonce sync.Once
	segments.SetSealingTestHooks(fx.mgr, segments.SealingTestHooks{AfterExport: func(id string) {
		if id == sealHour209 {
			once.Do(func() { close(r) })
			<-l
		}
	}})
	return r, func() { lonce.Do(func() { close(l) }) }
}

func startSeal209(fx *hourFixture) <-chan error {
	done := make(chan error, 1)
	go func() {
		ids, err := fx.mgr.SealOnce(context.Background())
		if err == nil && (len(ids) != 1 || ids[0] != sealHour209) {
			err = fmt.Errorf("sealed %v", ids)
		}
		done <- err
	}()
	return done
}

// During a held seal, search, count, histogram, export and the event
// lookup read the sealing hour's rows, each once, and the event lookup
// answers at once.
func TestSealing209_ReadsDuringTheSeal(t *testing.T) {
	ctx := context.Background()
	fx, exec, _ := sealingFixture209(t)
	req := range209
	req.Form, req.DisplayLimit, req.Limit = query.FormUI, 300, 10
	page, err := exec.Run(ctx, req)
	if err != nil || len(page.Events) == 0 {
		t.Fatalf("page before the seal: %v", err)
	}
	id := page.Events[0].ID

	reached, release := holdSeal209(fx)
	defer release()
	done := startSeal209(fx)
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the seal did not reach its export")
	}

	if n := count209(t, exec); n != sealRows209 {
		t.Fatalf("count during the seal = %d, want %d", n, sealRows209)
	}
	resp, err := exec.Run(ctx, req)
	if err != nil || len(resp.Events) != 10 || len(resp.Unavailable) != 0 {
		t.Fatalf("search during the seal: %v, %d events, unavailable %v", err, len(resp.Events), resp.Unavailable)
	}
	h, err := exec.Histogram(ctx, range209)
	if err != nil {
		t.Fatalf("histogram: %v", err)
	}
	var hn int64
	for _, b := range h.Buckets {
		hn += b.Count
	}
	if hn != sealRows209 || h.Total != sealRows209 || len(h.Unavailable) != 0 {
		t.Fatalf("histogram during the seal = %d (total %d, unavailable %v), want %d", hn, h.Total, h.Unavailable, sealRows209)
	}
	got, err := stream(t, exec, range209, query.StreamAll, nil)
	if err != nil || got["h13"] != sealRows209 {
		t.Fatalf("export during the seal = %v, %v", got, err)
	}
	start := time.Now()
	res, err := exec.Event(ctx, id)
	if err != nil || res.Event.Message.String != page.Events[0].Message.String {
		t.Fatalf("event during the seal: %v, %q", err, res.Event.Message.String)
	}
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Fatalf("the event lookup took %s during the seal", d)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("seal: %v", err)
	}
	if n := count209(t, exec); n != sealRows209 {
		t.Fatalf("count after the seal = %d, want %d", n, sealRows209)
	}
}

// An export prepared before the seal holds its lease across the switch:
// its second pass, after the seal has committed, reads the same rows
// from the retired segment, whose files stay until the export closes.
// With leases off the same export fails, so the lease is what carries
// it.
func TestSealing209_ExportAcrossTheSwitch(t *testing.T) {
	for _, leases := range []bool{true, false} {
		t.Run(fmt.Sprintf("leases=%v", leases), func(t *testing.T) {
			defer query.SetActiveExportPageForTest(7)()
			fx, exec, dir := sealingFixture209(t)
			segments.SetSealingTestHooks(fx.mgr, segments.SealingTestHooks{LeasesOff: !leases})
			x, err := exec.PrepareExport(context.Background(), range209)
			if err != nil {
				t.Fatal(err)
			}
			defer x.Close()
			first, err := streamPrepared(t, x, query.StreamAll, nil)
			if err != nil || first["h13"] != sealRows209 {
				t.Fatalf("first pass = %v, %v", first, err)
			}
			if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
				t.Fatalf("seal: %v", err)
			}
			second, err := streamPrepared(t, x, query.StreamAll, nil)
			if !leases {
				if !errors.Is(err, query.ErrSegmentSealing) {
					t.Fatalf("second pass with leases off = %v, %v; want ErrSegmentSealing", second, err)
				}
				return
			}
			if err != nil || second["h13"] != sealRows209 {
				t.Fatalf("second pass after the switch = %v, %v", second, err)
			}
			file := filepath.Join(dir, "segments", "active", sealHour209+".duckdb")
			if _, err := os.Stat(file); err != nil {
				t.Fatalf("the retired segment's file went while the export held it: %v", err)
			}
			x.Close()
			if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the retired segment's file is still there after the export closed: %v", err)
			}
		})
	}
}

// A seal that commits between segmentsFor's catalog read and its lease
// is read from its Parquet, once; an empty segment whose seal removed
// its row is dropped.
func TestSealing209_LeaseRace(t *testing.T) {
	fx, exec, _ := sealingFixture209(t)
	var once sync.Once
	defer query.SetSegmentsForHookForTest(func(id string) {
		if id == sealHour209 {
			once.Do(func() {
				if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
					t.Errorf("seal: %v", err)
				}
			})
		}
	})()
	if n := count209(t, exec); n != sealRows209 {
		t.Fatalf("count across the lease race = %d, want %d", n, sealRows209)
	}
}

// Counts, searches and exports of the hour's own events run in a loop
// from before the seal to after the retired segment closes, beside live
// ingest into the next hour and late events for the sealing hour (which
// go to its late segment), with the seal's switch widened at its
// catalog write; every answer is the hour's rows, each once, and every
// late event is found once. With leases off the same run must fail: a
// count or search that finds the segment gone re-reads its row and
// reads the Parquet, but an export reading the hour page by page across
// the switch has only the lease to carry it.
func TestSealing209_SwitchStress(t *testing.T) {
	for _, leases := range []bool{true, false} {
		t.Run(fmt.Sprintf("leases=%v", leases), func(t *testing.T) {
			failures := switchStress209(t, leases)
			if leases && failures != 0 {
				t.Fatalf("%d reads were off with leases on", failures)
			}
			if !leases && failures == 0 {
				t.Fatal("no read was off with leases off; the run does not exercise the switch")
			}
		})
	}
}

func switchStress209(t *testing.T, leases bool) (failures int64) {
	// One row a page, each a few ms, so an export spans the switch.
	defer query.SetActiveExportPageForTest(1)()
	defer query.SetExportQueriesForTest(func(kind, id string) {
		if id == sealHour209 {
			time.Sleep(2 * time.Millisecond)
		}
	})()
	fx, exec, _ := sealingFixture209(t)
	segments.SetSealingTestHooks(fx.mgr, segments.SealingTestHooks{
		LeasesOff:    !leases,
		BeforeRetire: func(string) { time.Sleep(30 * time.Millisecond) },
	})
	// Longer than the widened switch, so a query that read the catalog
	// before the seal's write reads the segment after it.
	defer query.SetSegmentsForHookForTest(func(string) { time.Sleep(40 * time.Millisecond) })()
	own := range209
	own.Search = "h13"
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var reads, off atomic.Int64
	bad := func(format string, args ...any) {
		off.Add(1)
		if leases {
			t.Errorf(format, args...)
		}
	}
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				switch g % 3 {
				case 0:
					n, _, _, _, err := exec.Count(context.Background(), own, 0)
					if err != nil || n != sealRows209 {
						bad("count = %d, %v", n, err)
					}
				case 1:
					req := own
					req.Form, req.DisplayLimit, req.Limit = query.FormUI, 300, 100
					resp, err := exec.Run(context.Background(), req)
					if err != nil || len(resp.Events) != sealRows209 {
						bad("search = %d events, %v, unavailable %v, too large %v, stats %+v", len(resp.Events), err, resp.Unavailable, resp.TooLarge, resp.Stats)
					}
				default:
					got, err := stream(t, exec, own, query.StreamAll, nil)
					if err != nil || got["h13"] != sealRows209 || len(got) != 1 {
						bad("export = %v, %v", got, err)
					}
				}
				reads.Add(1)
			}
		}()
	}
	// Live ingest into 14:00 and late events for 13:00, through the seal.
	var late atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			evs := []ingest.Event{
				{Timestamp: time.Date(2026, 5, 12, 14, 1, 0, i*1000, time.UTC), Source: "default", Message: fmt.Sprintf("live14-%d", i), Rest: "live"},
				{Timestamp: time.Date(2026, 5, 12, 13, 30, 0, i*1000, time.UTC), Source: "default", Message: fmt.Sprintf("late13-%d", i), Rest: "late"},
			}
			if err := fx.mgr.Flush(context.Background(), evs); err != nil {
				t.Errorf("flush: %v", err)
				return
			}
			late.Add(1)
		}
	}()
	// An export prepared and read once before the seal and again after
	// it, so the run crosses the switch whatever the timing.
	anchor, err := exec.PrepareExport(context.Background(), own)
	if err != nil {
		t.Fatal(err)
	}
	defer anchor.Close()
	if got, err := streamPrepared(t, anchor, query.StreamAll, nil); err != nil || got["h13"] != sealRows209 {
		t.Fatalf("anchor export before the seal = %v, %v", got, err)
	}
	time.Sleep(60 * time.Millisecond)
	if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
		t.Errorf("seal: %v", err)
	}
	if got, err := streamPrepared(t, anchor, query.StreamAll, nil); err != nil || got["h13"] != sealRows209 {
		bad("anchor export after the seal = %v, %v", got, err)
	}
	anchor.Close()
	time.Sleep(60 * time.Millisecond)
	if _, err := fx.mgr.SealOnce(context.Background()); err != nil {
		t.Errorf("pass: %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	close(stop)
	wg.Wait()
	if reads.Load() == 0 {
		t.Fatal("no read ran")
	}
	lateReq := range209
	lateReq.Search = "late13"
	if n, _, _, _, err := exec.Count(context.Background(), lateReq, 0); err != nil || n != late.Load() {
		t.Errorf("late events found = %d, %v; want the %d written", n, err, late.Load())
	}
	return off.Load()
}

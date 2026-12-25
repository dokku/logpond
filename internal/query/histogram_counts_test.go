package query_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/segments"
)

type pathCounter struct {
	mu sync.Mutex
	n  map[string]int
}

func (p *pathCounter) ObserveHistogramSegment(path string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.n == nil {
		p.n = map[string]int{}
	}
	p.n[path]++
}

func (p *pathCounter) take() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := p.n
	p.n = nil
	return n
}

var countsLevels = []string{"info", "info", "warn", "error", "ERROR", "", "debug"}

// countsEvent is an event at ts with level i's.
func countsEvent(ts time.Time, i int) ingest.Event {
	return ingest.Event{
		Timestamp: ts.UTC(), Service: []string{"api", "web"}[i%2], Level: countsLevels[i%len(countsLevels)],
		Message: fmt.Sprintf("m%d", i), Source: "default", Attributes: map[string]any{}, Rest: fmt.Sprintf("r%d", i),
	}
}

// countsFixture seals 09:00-13:00 and leaves 14:00 open, with events on
// minute edges, at sub-millisecond times and late ones (09:xx and 10:xx
// events written while 12:00 is open). It returns the executor, the
// catalog, the manager and one event's time.
func countsFixture(t *testing.T) (*query.Executor, *catalog.Catalog, *segments.Manager, time.Time) {
	t.Helper()
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	r := rand.New(rand.NewSource(130))
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	var marked time.Time
	k := 0
	for h := 9; h <= 14; h++ {
		start := day.Add(time.Duration(h) * time.Hour)
		advance(start.Add(30 * time.Minute))
		var evs []ingest.Event
		for i := 0; i < 400; i++ {
			var ts time.Time
			switch i % 5 {
			case 0: // a minute edge
				ts = start.Add(time.Duration(r.Intn(60)) * time.Minute)
			case 1: // just before one
				ts = start.Add(time.Duration(r.Intn(60)+1)*time.Minute - time.Microsecond)
			default:
				ts = start.Add(time.Duration(r.Int63n(int64(time.Hour))))
			}
			if h == 14 && ts.After(start.Add(30*time.Minute)) {
				ts = ts.Add(-30 * time.Minute)
			}
			evs = append(evs, countsEvent(ts, k))
			k++
		}
		if h == 12 {
			for i := 0; i < 40; i++ { // late events into the 12:00 segment
				evs = append(evs, countsEvent(day.Add(9*time.Hour+time.Duration(r.Int63n(int64(2*time.Hour)))), k))
				k++
			}
		}
		if h == 11 {
			marked = evs[7].Timestamp.Truncate(time.Microsecond)
		}
		if err := mgr.Flush(ctx, evs); err != nil {
			t.Fatal(err)
		}
		if h < 14 {
			advance(start.Add(time.Hour + 5*time.Minute))
			if _, err := mgr.SealOnce(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	advance(day.Add(14*time.Hour + 30*time.Minute))
	return exec, cat, mgr, marked
}

func leafJSON(t *testing.T, s string) query.Node {
	t.Helper()
	n, err := query.UnmarshalNode(json.RawMessage(s))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func countsFilters(t *testing.T) map[string]query.Request {
	t.Helper()
	out := map[string]query.Request{"none": {}}
	for _, q := range []string{"level:error", "level:(error OR warn)", "-level:debug", "level:err*", "level:ERROR", "service:api", "level:info service:web"} {
		p, err := parser.Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		out[q] = query.Request{Filter: p.Filter}
	}
	out["search"] = query.Request{Search: "m1"}
	out["eq case_sensitive"] = query.Request{Filter: leafJSON(t, `{"field":"level","op":"eq","value":"ERROR","case_sensitive":true}`)}
	out["exists"] = query.Request{Filter: leafJSON(t, `{"field":"level","op":"exists"}`)}
	out["not exists"] = query.Request{Filter: leafJSON(t, `{"op":"and","not":true,"children":[{"field":"level","op":"exists"}]}`)}
	out["not_in"] = query.Request{Filter: leafJSON(t, `{"field":"level","op":"not_in","value":["info","warn"]}`)}
	out["numeric gt"] = query.Request{Filter: leafJSON(t, `{"field":"level","op":"gt","value":5}`)}
	out["string gte"] = query.Request{Filter: leafJSON(t, `{"field":"level","op":"gte","value":"error"}`)}
	return out
}

func histEqual(a, b query.HistogramResult) bool {
	if a.Total != b.Total || a.Interval != b.Interval || len(a.Buckets) != len(b.Buckets) {
		return false
	}
	for i := range a.Buckets {
		if a.Buckets[i] != b.Buckets[i] {
			return false
		}
	}
	return true
}

// #130: a histogram from stored counts gives the buckets the scan does,
// for every range shape, interval and level filter, with segments that
// have counts and segments that are counted on first use.
func TestHistogramCounts_MatchTheScan(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, marked := countsFixture(t)
	obs := &pathCounter{}
	exec.SetHistogramObserver(obs)
	// Two segments lose their counts, so their first histogram fills.
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id IN ('202605121000', '202605121200')`); err != nil {
		t.Fatal(err)
	}
	// One segment is rehydrated (its counts still apply) and one archived
	// with no local file (neither path reads it).
	if _, err := cat.DB().ExecContext(ctx, `UPDATE segments SET state = 'rehydrated' WHERE id = '202605121100'`); err != nil {
		t.Fatal(err)
	}
	if err := cat.ClearLocalFile(ctx, "202605120900", catalog.StateArchived); err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	at := func(h, m, s, ns int) time.Time {
		return day.Add(time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second + time.Duration(ns))
	}
	now := at(14, 30, 0, 0)
	type rng struct{ from, to time.Time }
	var ranges []rng
	froms := []time.Time{at(9, 0, 0, 0), at(9, 17, 23, 123456789), at(10, 0, 0, 0), at(8, 0, 0, 0), at(10, 59, 59, 999999500), at(11, 2, 0, 1)}
	tos := []time.Time{now, at(13, 0, 0, 0), at(12, 41, 7, 500000000), at(13, 59, 59, 999999999), marked, at(12, 42, 0, 0), at(11, 59, 59, 999999)}
	for _, f := range froms {
		for _, to := range tos {
			if to.Sub(f) > 31*time.Minute {
				ranges = append(ranges, rng{f, to})
			}
		}
	}
	for _, span := range []time.Duration{90 * time.Minute, 4 * time.Hour, 6 * time.Hour, 12 * time.Hour, 48 * time.Hour, 4 * 24 * time.Hour, 6 * 24 * time.Hour, 12 * 24 * time.Hour, 24 * 24 * time.Hour, 50 * 24 * time.Hour} {
		ranges = append(ranges, rng{now.Add(-span), now})
	}
	filters := countsFilters(t)
	cases := 0
	for _, r := range ranges {
		for name, f := range filters {
			req := f
			req.From, req.To = r.from, r.to
			restore := query.SetStoredCountsOffForTest(true)
			want, werr := exec.Histogram(ctx, req)
			restore()
			got, gerr := exec.Histogram(ctx, req)
			if (werr != nil) != (gerr != nil) {
				t.Fatalf("%s %s..%s: scan err %v, counts err %v", name, r.from.Format(time.RFC3339Nano), r.to.Format(time.RFC3339Nano), werr, gerr)
			}
			if werr == nil && !histEqual(want, got) {
				t.Fatalf("%s %s..%s (interval %s): counts differ from the scan:\nscan   %v\ncounts %v", name,
					r.from.Format(time.RFC3339Nano), r.to.Format(time.RFC3339Nano), want.Interval, want.Buckets, got.Buckets)
			}
			cases++
		}
	}
	paths := obs.take()
	if paths[query.HistogramPathCounts] == 0 || paths[query.HistogramPathFilled] == 0 || paths[query.HistogramPathEdge] == 0 {
		t.Fatalf("paths %v: want counts, filled and edge all taken", paths)
	}
	t.Logf("%d cases, paths %v", cases, paths)
}

// A level-only histogram over whole minutes reads no sealed file once
// its segments have counts, and a filtered or sub-minute one reads them
// as before.
func TestHistogramCounts_NoSealedStatement(t *testing.T) {
	ctx := context.Background()
	exec, _, _, _ := countsFixture(t)
	var mu sync.Mutex
	var forms []string
	defer query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		mu.Lock()
		forms = append(forms, r.Form)
		mu.Unlock()
		return nil
	})()
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	from, to := day.Add(9*time.Hour), day.Add(14*time.Hour) // minute-aligned
	lvl, _ := parser.Parse("level:(error OR warn)")
	svc, _ := parser.Parse("service:api")
	for _, c := range []struct {
		name string
		req  query.Request
		want bool
	}{
		{"unfiltered", query.Request{From: from, To: to.Add(-time.Microsecond)}, false},
		{"level", query.Request{From: from, To: to.Add(-time.Microsecond), Filter: lvl.Filter}, false},
		{"service", query.Request{From: from, To: to, Filter: svc.Filter}, true},
		{"sub-minute interval", query.Request{From: day.Add(12 * time.Hour), To: day.Add(12*time.Hour + 20*time.Minute)}, true},
		{"from before 1970", query.Request{From: time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), To: to.Add(-time.Microsecond)}, true},
	} {
		mu.Lock()
		forms = nil
		mu.Unlock()
		if _, err := exec.Histogram(ctx, c.req); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		got := len(forms) > 0
		mu.Unlock()
		if got != c.want {
			t.Errorf("%s: sealed statements %v, want any=%v", c.name, forms, c.want)
		}
	}
}

// A segment with no counts is counted once, by one statement however
// many histograms want it at once, and then answered from its counts.
func TestHistogramCounts_FillOnce(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts`); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	fills := map[string]int{}
	release := make(chan struct{})
	defer query.SetFillStmtHookForTest(func(id string) {
		<-release
		mu.Lock()
		fills[id]++
		mu.Unlock()
	})()
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	req := query.Request{From: day.Add(9 * time.Hour), To: day.Add(14*time.Hour - time.Microsecond)}
	var wg sync.WaitGroup
	results := make([]query.HistogramResult, 4)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := exec.Histogram(ctx, req)
			if err != nil {
				t.Error(err)
			}
			results[i] = res
		}(i)
	}
	// All four requests join the first hour's fill, which is held, before
	// it is let go: the one count serves them all.
	waitFor(t, func() bool { return exec.FillWaitersForTest() == 4 })
	close(release)
	wg.Wait()
	for id, n := range fills {
		if n != 1 {
			t.Fatalf("segment %s counted %d times", id, n)
		}
	}
	if len(fills) != 5 {
		t.Fatalf("fills %v, want the five sealed hours", fills)
	}
	for _, r := range results[1:] {
		if !histEqual(r, results[0]) {
			t.Fatal("concurrent histograms differ")
		}
	}
	stored, err := cat.SegmentCountsFor(ctx, []string{"202605120900", "202605121000", "202605121100", "202605121200", "202605121300"})
	if err != nil || len(stored) != 5 {
		t.Fatalf("stored %d %v", len(stored), err)
	}
	mu.Lock()
	fills = map[string]int{}
	mu.Unlock()
	if _, err := exec.Histogram(ctx, req); err != nil {
		t.Fatal(err)
	}
	if len(fills) != 0 {
		t.Fatalf("counted again: %v", fills)
	}
}

// A count that does not match its row is used but not stored, and the
// file is not counted again: later histograms read it as before.
func TestHistogramCounts_RefusedFill(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id = '202605121100'`); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.DB().ExecContext(ctx, `UPDATE segments SET row_count = row_count + 1 WHERE id = '202605121100'`); err != nil {
		t.Fatal(err)
	}
	var fills int
	defer query.SetFillStmtHookForTest(func(string) { fills++ })()
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	req := query.Request{From: day.Add(9 * time.Hour), To: day.Add(14*time.Hour - time.Microsecond)}
	restore := query.SetStoredCountsOffForTest(true)
	want, err := exec.Histogram(ctx, req)
	restore()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		got, err := exec.Histogram(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if !histEqual(want, got) {
			t.Fatalf("run %d differs from the scan", i)
		}
	}
	if fills != 1 {
		t.Fatalf("counted %d times, want once", fills)
	}
	if got, _ := cat.SegmentCountsFor(ctx, []string{"202605121100"}); len(got) != 0 {
		t.Fatalf("stored counts that do not match the row: %v", got)
	}
}

// A level instance that cannot open (or is closed) makes a level
// histogram read every segment, with the same result.
func TestHistogramCounts_LevelEvalFailsFallsBack(t *testing.T) {
	ctx := context.Background()
	exec, _, _, _ := countsFixture(t)
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	lvl, _ := parser.Parse("level:(error OR warn)")
	req := query.Request{From: day.Add(9 * time.Hour), To: day.Add(14 * time.Hour), Filter: lvl.Filter}
	restore := query.SetStoredCountsOffForTest(true)
	want, err := exec.Histogram(ctx, req)
	restore()
	if err != nil {
		t.Fatal(err)
	}
	exec.Close() // closes the level instance for good
	obs := &pathCounter{}
	exec.SetHistogramObserver(obs)
	got, err := exec.Histogram(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !histEqual(want, got) {
		t.Fatal("fallback differs from the scan")
	}
	if p := obs.take(); p[query.HistogramPathCounts] != 0 || p[query.HistogramPathScanned] == 0 {
		t.Fatalf("paths %v, want scans only", p)
	}
	// Unfiltered still uses counts after Close.
	if _, err := exec.Histogram(ctx, query.Request{From: req.From, To: req.To}); err != nil {
		t.Fatal(err)
	}
	if p := obs.take(); p[query.HistogramPathCounts] == 0 {
		t.Fatalf("paths %v, want counts", p)
	}
}

// Minute-to-bucket mapping for every whole-minute interval and a 30d
// multiple: a minute's bucket is the one each of its milliseconds
// falls in.
func TestHistogramCounts_MinuteBuckets(t *testing.T) {
	ivs := []time.Duration{time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute,
		time.Hour, 2 * time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour, 24 * time.Hour, 48 * time.Hour,
		7 * 24 * time.Hour, 14 * 24 * time.Hour, 30 * 24 * time.Hour, 90 * 24 * time.Hour}
	r := rand.New(rand.NewSource(1))
	for _, iv := range ivs {
		ivMs := iv.Milliseconds()
		for i := 0; i < 2000; i++ {
			m := r.Int63n(40_000_000) // minutes up to 2046
			b := m * 60_000 / ivMs
			for _, off := range []int64{0, 1, 59_999} {
				if got := (m*60_000 + off) / ivMs; got != b {
					t.Fatalf("interval %s minute %d: ms +%d in bucket %d, minute in %d", iv, m, off, got, b)
				}
			}
		}
	}
}

// waitFor waits up to 10 seconds for cond.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in 10s")
		}
		time.Sleep(time.Millisecond)
	}
}

// countsDay is the fixture's day and a request over its five sealed
// hours, on whole minutes.
func countsDay() (time.Time, query.Request) {
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	return day, query.Request{From: day.Add(9 * time.Hour), To: day.Add(14*time.Hour - time.Microsecond)}
}

func scanHistogram(t *testing.T, exec *query.Executor, req query.Request) query.HistogramResult {
	t.Helper()
	defer query.SetStoredCountsOffForTest(true)()
	want, err := exec.Histogram(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return want
}

// A fill whose store is turned away because the hour lost its file
// meanwhile (archived during the fill) is not remembered as refused:
// once the hour is rehydrated with the same file, it is counted again
// and its counts stored.
func TestHistogramCounts_FillAfterRehydrate(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	const id = "202605121100"
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id = ?`, id); err != nil {
		t.Fatal(err)
	}
	var fills atomic.Int32
	var archive atomic.Bool
	archive.Store(true)
	defer query.SetFillStmtHookForTest(func(got string) {
		fills.Add(1)
		if archive.CompareAndSwap(true, false) {
			if err := cat.ClearLocalFile(ctx, got, catalog.StateArchived); err != nil {
				t.Error(err)
			}
		}
	})()
	_, req := countsDay()
	if _, err := exec.Histogram(ctx, req); err != nil {
		t.Fatal(err)
	}
	if got, _ := cat.SegmentCountsFor(ctx, []string{id}); len(got) != 0 {
		t.Fatalf("stored counts for an hour archived during its fill: %v", got)
	}
	// Rehydrated: the same file is back.
	if _, err := cat.DB().ExecContext(ctx, `UPDATE segments SET state = 'rehydrated', local_path = ? WHERE id = ?`, seg.LocalPath.String, id); err != nil {
		t.Fatal(err)
	}
	want := scanHistogram(t, exec, req)
	got, err := exec.Histogram(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !histEqual(want, got) {
		t.Fatal("histogram after the rehydrate differs from the scan")
	}
	if n := fills.Load(); n != 2 {
		t.Fatalf("counted %d times, want twice (before the archive and after the rehydrate)", n)
	}
	stored, _ := cat.SegmentCountsFor(ctx, []string{id})
	if sc, ok := stored[id]; !ok || sc.Total() != seg.RowCount {
		t.Fatalf("counts after the rehydrate: %+v", stored)
	}
}

// A fill that finds the sealed-read pool busy answers the request busy,
// instead of a second wait to read the hour as before.
func TestHistogramCounts_FillBusyAnswersBusy(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	const id = "202605121000"
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id = ?`, id); err != nil {
		t.Fatal(err)
	}
	defer query.SetFillStartHookForTest(func(string, bool) error { return query.ErrSealedReadsBusy })()
	var mu sync.Mutex
	var reads []string
	defer query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		mu.Lock()
		reads = append(reads, r.Segment+" "+r.Form)
		mu.Unlock()
		return nil
	})()
	_, req := countsDay()
	if _, err := exec.Histogram(ctx, req); !errors.Is(err, query.ErrSealedReadsBusy) {
		t.Fatalf("histogram with a busy fill: %v, want sealed_reads_busy", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, r := range reads {
		if strings.HasPrefix(r, id) {
			t.Fatalf("read %s after its fill was busy", r)
		}
	}
}

// A fill keeps the request's busy rule: it starts as granted when its
// request has had a grant, and a request whose fill had a grant counts
// as granted after it, so its later statements are not first ones.
func TestHistogramCounts_FillKeepsGrant(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	if err := exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts`); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	started := map[string]bool{}
	defer query.SetFillStartHookForTest(func(id string, granted bool) error {
		mu.Lock()
		defer mu.Unlock()
		started[id] = granted
		if id == "202605121200" {
			return query.ErrSealedReadsBusy
		}
		return nil
	})()
	for _, c := range []struct {
		id      string
		granted bool
		after   bool
		busy    bool
	}{
		{"202605120900", false, true, false}, // the fill's grant counts for the request
		{"202605121000", true, true, false},  // starts granted
		{"202605121200", false, false, true}, // busy: the request is still ungranted
	} {
		seg, err := cat.GetSegment(ctx, c.id)
		if err != nil {
			t.Fatal(err)
		}
		after, err := exec.FillForTest(ctx, seg, c.granted)
		if c.busy != errors.Is(err, query.ErrSealedReadsBusy) || (!c.busy && err != nil) {
			t.Fatalf("%s: %v", c.id, err)
		}
		mu.Lock()
		if started[c.id] != c.granted {
			t.Errorf("%s: fill started granted=%v, want %v", c.id, started[c.id], c.granted)
		}
		mu.Unlock()
		if after != c.after {
			t.Errorf("%s: request granted after its fill = %v, want %v", c.id, after, c.after)
		}
	}
}

// A fill runs on when the request that started it goes away, and the
// requests waiting for it get its counts.
func TestHistogramCounts_FillOutlivesItsLeader(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id = '202605120900'`); err != nil {
		t.Fatal(err)
	}
	_, req := countsDay()
	want := scanHistogram(t, exec, req)
	release := make(chan struct{})
	var fills atomic.Int32
	defer query.SetFillStmtHookForTest(func(string) {
		fills.Add(1)
		<-release
	})()
	lctx, cancel := context.WithCancel(ctx)
	leader := make(chan error, 1)
	go func() {
		_, err := exec.Histogram(lctx, req)
		leader <- err
	}()
	waitFor(t, func() bool { return exec.FillWaitersForTest() == 1 })
	other := make(chan query.HistogramResult, 1)
	go func() {
		res, err := exec.Histogram(ctx, req)
		if err != nil {
			t.Error(err)
		}
		other <- res
	}()
	waitFor(t, func() bool { return exec.FillWaitersForTest() == 2 })
	cancel()
	if err := <-leader; err == nil {
		t.Fatal("the cancelled request answered")
	}
	close(release)
	if got := <-other; !histEqual(want, got) {
		t.Fatal("the waiting request's histogram differs from the scan")
	}
	if n := fills.Load(); n != 1 {
		t.Fatalf("counted %d times, want once", n)
	}
	if got, _ := cat.SegmentCountsFor(ctx, []string{"202605120900"}); len(got) != 1 {
		t.Fatal("the fill's counts were not stored")
	}
}

// Past the level-value cap a level histogram reads the segments as
// before, with the same result.
func TestHistogramCounts_LevelUnionCap(t *testing.T) {
	ctx := context.Background()
	exec, _, _, _ := countsFixture(t)
	defer query.SetMaxLevelUnionForTest(2)()
	obs := &pathCounter{}
	exec.SetHistogramObserver(obs)
	_, req := countsDay()
	p, _ := parser.Parse("level:(error OR warn)")
	req.Filter = p.Filter
	want := scanHistogram(t, exec, req)
	obs.take()
	got, err := exec.Histogram(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !histEqual(want, got) {
		t.Fatal("differs from the scan")
	}
	if paths := obs.take(); paths[query.HistogramPathCounts] != 0 || paths[query.HistogramPathScanned] == 0 {
		t.Fatalf("paths %v, want scans only", paths)
	}
}

// An hour with more than 64 levels keeps per-minute totals: an
// unfiltered histogram is answered from them and a level one reads it.
func TestHistogramCounts_TotalsOnlyHour(t *testing.T) {
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	start := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	advance(start.Add(30 * time.Minute))
	var evs []ingest.Event
	for i := 0; i < 700; i++ {
		ev := countsEvent(start.Add(time.Duration(i)*5*time.Second), i)
		ev.Level = fmt.Sprintf("l%02d", i%70)
		evs = append(evs, ev)
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	advance(start.Add(65 * time.Minute))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := cat.SegmentCountsFor(ctx, []string{"202605121000"})
	if err != nil || !stored["202605121000"].Totals {
		t.Fatalf("counts %+v %v, want totals", stored, err)
	}
	obs := &pathCounter{}
	exec.SetHistogramObserver(obs)
	req := query.Request{From: start, To: start.Add(time.Hour - time.Microsecond)}
	p, _ := parser.Parse("level:l07")
	for _, c := range []struct {
		name   string
		filter query.Node
		path   string
	}{{"unfiltered", nil, query.HistogramPathCounts}, {"level", p.Filter, query.HistogramPathScanned}} {
		r := req
		r.Filter = c.filter
		want := scanHistogram(t, exec, r)
		obs.take()
		got, err := exec.Histogram(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		if !histEqual(want, got) {
			t.Fatalf("%s: differs from the scan", c.name)
		}
		if paths := obs.take(); paths[c.path] != 1 {
			t.Fatalf("%s: paths %v, want %s", c.name, paths, c.path)
		}
	}
}

// A fill that started as granted, for a request that had a grant, but
// failed before taking a grant of its own does not mark the requests
// waiting for it granted: they keep the 30-second busy rule.
func TestHistogramCounts_FillGrantOnlyWhenTaken(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	if err := exec.SetSealedReads(query.SealedReadOptions{Limit: 256_000_000}); err != nil {
		t.Fatal(err)
	}
	const id = "202605120900"
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id = ?`, id); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer query.SetFillStartHookForTest(func(string, bool) error {
		<-release
		return errors.New("failed before its grant")
	})()
	leader := make(chan bool, 1)
	go func() {
		after, _ := exec.FillForTest(ctx, seg, true)
		leader <- after
	}()
	waitFor(t, func() bool { return exec.FillWaitersForTest() == 1 })
	waiter := make(chan bool, 1)
	go func() {
		after, err := exec.FillForTest(ctx, seg, false)
		if err == nil {
			t.Error("the fill failed but its waiter got no error")
		}
		waiter <- after
	}()
	waitFor(t, func() bool { return exec.FillWaitersForTest() == 2 })
	close(release)
	if !<-leader {
		t.Error("the leader lost its own grant")
	}
	if <-waiter {
		t.Error("a waiter was marked granted by a fill that never took a grant")
	}
}

// A panic in a fill fails that fill, not the process, and the histogram
// reads the hour as before.
func TestHistogramCounts_FillPanicRecovered(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	const id = "202605121000"
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id = ?`, id); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var panics atomic.Bool
	panics.Store(true)
	defer query.SetFillStmtHookForTest(func(string) {
		if panics.Load() {
			panic("driver blew up")
		}
	})()
	if _, err := exec.FillForTest(ctx, seg, false); err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("fill that panicked: %v", err)
	}
	_, req := countsDay()
	want := scanHistogram(t, exec, req)
	got, err := exec.Histogram(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !histEqual(want, got) {
		t.Fatal("histogram after a fill panicked differs from the scan")
	}
	if stored, _ := cat.SegmentCountsFor(ctx, []string{id}); len(stored) != 0 {
		t.Fatalf("stored counts from a fill that panicked: %v", stored)
	}
	panics.Store(false)
	if _, err := exec.FillForTest(ctx, seg, false); err != nil {
		t.Fatalf("a later fill: %v", err)
	}
}

// Close cancels a running fill and waits for it to end, and no fill
// starts after it.
func TestHistogramCounts_CloseStopsFills(t *testing.T) {
	ctx := context.Background()
	exec, cat, _, _ := countsFixture(t)
	const id = "202605121100"
	if _, err := cat.DB().ExecContext(ctx, `DELETE FROM segment_counts`); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer query.SetFillStartHookForTest(func(string, bool) error {
		<-release
		return nil
	})()
	fill := make(chan error, 1)
	go func() {
		_, err := exec.FillForTest(ctx, seg, false)
		fill <- err
	}()
	waitFor(t, func() bool { return exec.FillWaitersForTest() == 1 })
	closed := make(chan struct{})
	go func() {
		exec.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned while a fill was running")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-closed
	if err := <-fill; err == nil {
		t.Fatal("a fill cancelled by Close answered without an error")
	}
	if stored, _ := cat.SegmentCountsFor(ctx, []string{id}); len(stored) != 0 {
		t.Fatalf("a cancelled fill stored counts: %v", stored)
	}
	other, err := cat.GetSegment(ctx, "202605121200")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := exec.FillForTest(ctx, other, false); err == nil {
		t.Fatal("a fill started after Close")
	}
}

// cancelOnScan cancels a request when its first segment is scanned.
type cancelOnScan struct {
	pathCounter
	cancel context.CancelFunc
}

func (c *cancelOnScan) ObserveHistogramSegment(path string) {
	c.pathCounter.ObserveHistogramSegment(path)
	if path == query.HistogramPathScanned {
		c.cancel()
	}
}

// A filter with more than 1,000 level values is not evaluated on the
// level instance, which it could hold for minutes: the segments are
// scanned, with the same counts, and the scan stops when the request
// ends (#406).
func TestHistogramCounts_ManyLevelValues(t *testing.T) {
	exec, _, _, _ := countsFixture(t)
	_, base := countsDay()
	many := func(n int) query.Leaf {
		vals := []any{"error", "warn"}
		for i := len(vals); i < n; i++ {
			vals = append(vals, fmt.Sprintf("l%d", i))
		}
		return query.Leaf{Field: "level", Op: query.OpIn, Value: vals}
	}
	run := func(ctx context.Context, f query.Node, obs query.HistogramObserver) (query.HistogramResult, error) {
		req := base
		req.Filter = f
		exec.SetHistogramObserver(obs)
		return exec.Histogram(ctx, req)
	}
	want := base
	want.Filter = many(2)
	scan := scanHistogram(t, exec, want)
	var segs int
	for _, c := range []struct {
		name    string
		filter  query.Node
		scanned bool
	}{
		{"1000 values", many(1000), false},
		{"1001 values", many(1001), true},
		{"1001 values in two leaves", query.Group{Op: query.OpOr, Children: []query.Node{many(501), many(500)}}, true},
	} {
		obs := &pathCounter{}
		got, err := run(context.Background(), c.filter, obs)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !histEqual(got, scan) || got.Total == 0 {
			t.Errorf("%s: %d events, want %d", c.name, got.Total, scan.Total)
		}
		n := obs.take()
		if (n[query.HistogramPathScanned] > 0) != c.scanned || (n[query.HistogramPathCounts]+n[query.HistogramPathFilled] > 0) == c.scanned {
			t.Errorf("%s: paths %v, want scanned %v", c.name, n, c.scanned)
		}
		segs = max(segs, n[query.HistogramPathScanned])
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	obs := &cancelOnScan{cancel: cancel}
	if _, err := run(ctx, many(1001), obs); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled scan: %v, want context.Canceled", err)
	}
	if n := obs.take()[query.HistogramPathScanned]; n != 1 || segs < 2 {
		t.Errorf("cancelled scan read %d of %d segments, want 1", n, segs)
	}
}

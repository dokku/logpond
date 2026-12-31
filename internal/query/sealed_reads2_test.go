package query_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
)

// sizedEvent is an event of about e bytes shaped as the fetch term
// assumes: message e less its envelope, raw 1.1 × e, 1KB of attributes.
// Every row's message, raw and attributes are distinct, so no body column
// is dictionary-encoded and the footer's sizes are what reading takes
// (#173 review finding 3).
func sizedEvent(e int) func(i int) ingest.Event {
	msg := strings.Repeat("x", e-256)
	raw := strings.Repeat("r", e+e/10-256)
	attr := strings.Repeat("a", 900)
	return func(i int) ingest.Event {
		return ingest.Event{
			Service: []string{"api", "web"}[i%2], Level: "info", Source: "default",
			Message:    fmt.Sprintf("m%05d needle %s", i, msg),
			Rest:       fmt.Sprintf("r%05d %s", i, raw),
			Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%50), "pad": fmt.Sprintf("p%05d %s", i, attr)},
		}
	}
}

// Test 2: at the pool derived for 1KB events, a segment of 4KB events
// is read by every path, its fetch sized from its footer; one of 8KB
// events (the plan's case) and one of 32KB are too large to search or
// export, while their aggregations still run.
func TestSealedReads_NeedAboveThreadWithinLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("4KB and 32KB fixtures")
	}
	limit := limits.DeriveSealedReads(1024)
	e := newSealedEnv(t)
	e.hour(10, 2100, 0, sizedEvent(4096))
	e.hour(12, 2100, 0, sizedEvent(8192))
	e.hour(14, 2100, 0, sizedEvent(32<<10))
	e.pool(limit, 4)
	rec := recordStmts(t)

	from, to := hm(10, 0), hm(11, 0)
	for _, q := range []string{"", "@k:v3", "needle"} {
		resp, err := e.exec.Run(e.ctx, sealedReq(t, q, from, to))
		if err != nil || len(resp.Events) == 0 || len(resp.TooLarge) != 0 {
			t.Fatalf("4KB search %q: %d events, too large %v, %v", q, len(resp.Events), resp.TooLarge, err)
		}
	}
	req := sealedReq(t, "needle", from, to)
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "k", Field: "attributes.k", CardinalityCap: 100}}
	if resp, err := e.exec.Run(e.ctx, req); err != nil || len(resp.Facets["k"].Values) != 50 {
		t.Fatalf("4KB facets: %+v, %v", resp.Facets, err)
	}
	if h, err := e.exec.Histogram(e.ctx, req); err != nil || h.Total != 2100 {
		t.Fatalf("4KB histogram %d, %v", h.Total, err)
	}
	if n, _, _, _, err := e.exec.Count(e.ctx, req, 0); err != nil || n != 2100 {
		t.Fatalf("4KB count %d, %v", n, err)
	}
	ex := sealedReq(t, "", from, to)
	ex.Limit = 3000
	ex.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
	if got, err := e.exec.Stream(e.ctx, ex, query.StreamAll, func(query.ResultEvent) error { return nil }); err != nil || got != 2100 {
		t.Fatalf("4KB export: %d, %v", got, err)
	}
	fetches := 0
	for _, r := range rec.take() {
		// A full-row search on two threads or more takes less than its
		// need for its first thread (halfway to the scan's), since its
		// select list is decoded only for the top rows; on one thread it
		// takes its need.
		if r.Need <= 0 || r.MemoryLimit > limit || r.MemoryLimit < r.Need && (r.Form != "full_row" || r.Threads == 1) {
			t.Errorf("4KB statement %+v outside its grant or the pool", r)
		}
		// The fetch reads every body: its need is the footer's (about
		// 74-96MiB for 4KB events), not the 16MiB base.
		if r.Form == "fetch" {
			fetches++
			if r.Need < 64<<20 {
				t.Errorf("4KB fetch need %dMiB: want the footer's figure, over 64MiB", r.Need>>20)
			}
		}
	}
	if fetches == 0 {
		t.Error("no 4KB fetch recorded")
	}

	for _, c := range []struct {
		h  int
		id string
	}{{12, "202605121200"}, {14, "202605121400"}} {
		from, to = hm(c.h, 0), hm(c.h+1, 0)
		for _, q := range []string{"", "needle"} {
			resp, err := e.exec.Run(e.ctx, sealedReq(t, q, from, to))
			if err != nil || len(resp.Events) != 0 || len(resp.TooLarge) != 1 || resp.TooLarge[0].ID != c.id {
				t.Fatalf("%s search %q: %d events, too large %+v, %v", c.id, q, len(resp.Events), resp.TooLarge, err)
			}
		}
		ex := sealedReq(t, "", from, to)
		ex.Limit = 3000
		ex.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
		if x, err := e.exec.PrepareExport(e.ctx, ex); !errors.Is(err, query.ErrSegmentTooLarge) {
			if err == nil {
				x.Close()
			}
			t.Fatalf("%s export: %v, want segment_too_large", c.id, err)
		}
		if n, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", from, to), 0); err != nil || n != 2100 {
			t.Fatalf("%s count without a term: %d, %v", c.id, n, err)
		}
		if h, err := e.exec.Histogram(e.ctx, sealedReq(t, "", from, to)); err != nil || h.Total != 2100 {
			t.Fatalf("%s histogram without a term: %d, %v", c.id, h.Total, err)
		}
	}
}

// Test 3: an export whose writer blocks does not hold the pool: a search
// beside it on a one-statement pool finishes.
func TestSealedReads_ExportBlockedWriter(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(64_000_000, 1)
	from, to := hm(10, 0), hm(11, 0)

	blocked, unblock := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		req := sealedReq(t, "", from, to)
		req.Limit = 1000
		req.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
		first := true
		_, err := e.exec.Stream(e.ctx, req, query.StreamAll, func(query.ResultEvent) error {
			if first {
				first = false
				close(blocked)
				<-unblock
			}
			return nil
		})
		done <- err
	}()
	<-blocked
	ran := make(chan error, 1)
	go func() {
		_, err := e.exec.Run(e.ctx, sealedReq(t, "needle", from, to))
		ran <- err
	}()
	select {
	case err := <-ran:
		if err != nil {
			t.Errorf("search beside a blocked export: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Error("search did not finish while the export's writer was blocked")
	}
	close(unblock)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Test 10: keys-first search gives the full-row results, page by page
// through cursors, for time and non-time sorts with ties, at 1KB and 8KB.
func TestSealedSearch_KeysFirst(t *testing.T) {
	for _, size := range []int{1024, 8192} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			e := newSealedEnv(t)
			e.hour(10, 250, size, nil)
			e.hour(11, 250, size, nil)
			from, to := hm(10, 0), hm(12, 0)
			sorts := [][]query.SortKey{
				nil,
				{{Field: "timestamp", Order: "asc"}},
				{{Field: "service", Order: "asc"}},
				{{Field: "service", Order: "desc"}, {Field: "timestamp", Order: "asc"}},
			}
			pages := func(q string, sort []query.SortKey) []string {
				var out []string
				cursor := ""
				for range 50 {
					req := sealedReq(t, q, from, to)
					req.Limit = 37
					req.Sort = sort
					req.Cursor = cursor
					resp, err := e.exec.Run(e.ctx, req)
					if err != nil {
						t.Fatalf("%q %v: %v", q, sort, err)
					}
					for _, ev := range resp.Events {
						out = append(out, ev.Message.String[:6])
					}
					if resp.NextCursor == "" {
						return out
					}
					cursor = resp.NextCursor
				}
				t.Fatalf("%q %v: paging did not end", q, sort)
				return nil
			}
			want := map[string][]string{}
			for _, q := range []string{"", "@k:v3"} {
				for i, s := range sorts {
					want[fmt.Sprint(q, i)] = pages(q, s)
				}
			}
			e.pool(512_000_000, 2)
			rec := recordStmts(t)
			for _, q := range []string{"", "@k:v3"} {
				for i, s := range sorts {
					got := pages(q, s)
					if len(got) == 0 || !slices.Equal(got, want[fmt.Sprint(q, i)]) {
						t.Errorf("%q %v: keys-first pages differ from full rows (%d against %d)", q, s, len(got), len(want[fmt.Sprint(q, i)]))
					}
				}
			}
			if f := forms(rec.take()); !slices.Contains(f, "keys") || slices.Contains(f, "full_row") {
				t.Errorf("forms %v, want keys first only", f)
			}
		})
	}
}

// Test 25: a statement waiting for its grant does not hold its segment,
// so a removal can take it.
func TestSealedReads_WaitDoesNotHold(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.hour(11, 300, 1024, nil)
	e.pool(64_000_000, 1)

	entered, leave := make(chan struct{}), make(chan struct{})
	first := true
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if first && r.Segment == "202605121000" {
			first = false
			close(entered)
			<-leave
		}
		return nil
	}))
	doneA := make(chan error, 1)
	go func() {
		_, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", hm(10, 0), hm(11, 0)), 0)
		doneA <- err
	}()
	<-entered
	doneB := make(chan error, 1)
	go func() {
		_, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", hm(11, 0), hm(12, 0)), 0)
		doneB <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for e.exec.SealedPoolWaitersForTest() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the second count never waited for a grant")
		}
		time.Sleep(time.Millisecond)
	}
	hold, ok := e.exec.HoldForRemoval("202605121100")
	if !ok {
		t.Fatal("a statement waiting for its grant held its segment")
	}
	if _, ok := e.exec.HoldForRemoval("202605121000"); ok {
		t.Error("a running statement's segment was taken")
	}
	hold()
	close(leave)
	if err := <-doneA; err != nil {
		t.Fatal(err)
	}
	if err := <-doneB; err != nil {
		t.Fatal(err)
	}
}

// Test 24: a fetch whose need, read from the footer, is over half the
// pool runs on one thread at its need, though CPUs and row groups allow
// more.
func TestSealedReads_OneThreadFallback(t *testing.T) {
	if testing.Short() {
		t.Skip("32KB fixture")
	}
	// 2,600 rows: since #162 a row group of 32KB events holds 2,048 rows
	// up to one part row group (about 250 rows) more, and the fixture
	// needs two.
	e := newSealedEnv(t)
	e.hour(10, 2600, 0, sizedEvent(32<<10))
	from, to := hm(10, 0), hm(11, 0)
	e.pool(4_000_000_000, 4)
	rec := recordStmts(t)
	if _, err := e.exec.Run(e.ctx, sealedReq(t, "", from, to)); err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, r := range rec.take() {
		if r.Form == "fetch" {
			n = r.Need
			if r.Threads < 2 {
				t.Fatalf("fetch %+v on one thread with a large pool: the fixture has too few row groups", r)
			}
		}
	}
	if n == 0 {
		t.Fatal("no fetch recorded")
	}
	e.pool(n+n/2, 4)
	if resp, err := e.exec.Run(e.ctx, sealedReq(t, "", from, to)); err != nil || len(resp.Events) == 0 {
		t.Fatalf("search at 1.5 × the fetch need: %d events, %v", len(resp.Events), err)
	}
	for _, r := range rec.take() {
		if r.Form == "fetch" && (r.Threads != 1 || r.MemoryLimit != n+r.Footer || r.Need != n) {
			t.Errorf("fetch %+v, want one thread at its need %d and footer", r, n)
		}
	}
}

// Test 17: each statement may spill its grant's share of S_spill, none
// when the disk has no room, and then an out-of-memory error says so.
// Leftover spill folders are removed when the pool is set up, and
// recovery does not trip over them.
func TestSealedReads_Spill(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	tmp := filepath.Join(e.dir, "query-tmp")
	if err := os.MkdirAll(filepath.Join(tmp, "read-left"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "read-left", "spill.tmp"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Recovery walks the data directory with query-tmp in it.
	if _, err := e.mgr.Recover(e.ctx); err != nil {
		t.Fatalf("recovery with a populated query-tmp: %v", err)
	}
	segs, err := e.cat.ListSegments(e.ctx)
	if err != nil || len(segs) != 1 {
		t.Fatalf("segments after recovery: %d, %v", len(segs), err)
	}

	room := true
	const limit, spill = 256_000_000, 1 << 30
	if err := e.exec.SetSealedReads(query.SealedReadOptions{
		Limit: limit, MaxThreads: 2, Floor: 64_000_000, TempDir: tmp, SpillBytes: spill,
		SpillAllowed: func() bool { return room },
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(tmp, "read-left")); !os.IsNotExist(err) {
		t.Errorf("leftover spill folder kept: %v", err)
	}
	rec := recordStmts(t)
	from, to := hm(10, 0), hm(11, 0)
	if _, _, _, _, err := e.exec.Count(e.ctx, sealedReq(t, "", from, to), 0); err != nil {
		t.Fatal(err)
	}
	for _, r := range rec.take() {
		if want := spill * r.MemoryLimit / limit; r.Spill != want {
			t.Errorf("statement %+v: spill %d, want %d", r, r.Spill, want)
		}
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("request spill folders left after the request: %d", len(left))
	}

	room = false
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if r.Spill != 0 {
			t.Errorf("statement %+v spills with no room", r)
		}
		return query.ForcedOOM
	}))
	_, _, _, _, err = e.exec.Count(e.ctx, sealedReq(t, "", from, to), 0)
	if !errors.Is(err, query.ErrSealedReadOutOfMemory) || !strings.Contains(err.Error(), "disk is too full to spill") {
		t.Fatalf("out of memory with no room to spill: %v", err)
	}
}

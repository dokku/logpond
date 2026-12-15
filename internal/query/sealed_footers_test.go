package query_test

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// #304: a request parses each sealed file's footer once, keeps the
// parsed copy counted in the pool when it fits with nothing waiting,
// and gives it back when another statement needs the bytes.

// closes records the request readers' instance closes by reason.
type closes struct {
	mu      sync.Mutex
	reasons []string
}

func recordCloses(t *testing.T) *closes {
	c := &closes{}
	t.Cleanup(query.SetFooterCloseHookForTest(func(r string) {
		c.mu.Lock()
		c.reasons = append(c.reasons, r)
		c.mu.Unlock()
	}))
	return c
}

func (c *closes) take() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.reasons
	c.reasons = nil
	return out
}

// poolIdle fails unless the pool holds nothing but the match cache.
func poolIdle(t *testing.T, e *sealedEnv, what string) {
	t.Helper()
	inUse, reserved, held := e.exec.SealedPoolForTest()
	if reserved != 0 || inUse != held {
		t.Errorf("%s: in use %d, reserved %d, held %d; want only the match cache's", what, inUse, reserved, held)
	}
}

// A search's keys query parses the file and keeps it; the fetch on the
// same file finds it parsed. Nothing stays reserved after the request.
func TestSealedFooters_ParsedOncePerRequest(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(256_000_000, 2)
	rec := recordStmts(t)
	resp, err := e.exec.Run(e.ctx, sealedReq(t, "", hm(10, 0), hm(11, 0)))
	if err != nil || len(resp.Events) != 100 {
		t.Fatalf("search: %d events, %v", len(resp.Events), err)
	}
	var states []string
	for _, r := range rec.take() {
		if r.Footer <= 0 {
			t.Errorf("statement %+v has no footer size", r)
		}
		states = append(states, r.Form+":"+r.FooterState)
	}
	if !slices.Equal(states, []string{"keys:first", "fetch:"}) {
		t.Errorf("statements %v, want the keys query to parse the file and the fetch to find it parsed", states)
	}
	poolIdle(t, e, "after the search")
}

// An export keeps the file's parsed footer across its windows: only its
// first statement on the file parses it, the reservation is held while
// rows are handed on, and it is released at Close.
func TestSealedFooters_ExportKeepsFooter(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(256_000_000, 2)
	t.Cleanup(query.SetExportWindowForTest(1, 16<<10))
	rec := recordStmts(t)
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Limit = 1000
	x, err := e.exec.PrepareExport(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	var reservedSeen int64
	n, err := x.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error {
		_, reserved, _ := e.exec.SealedPoolForTest()
		reservedSeen = max(reservedSeen, reserved)
		return nil
	})
	if err != nil || n != 300 {
		t.Fatalf("export: %d rows, %v", n, err)
	}
	x.Close()
	first, parsed := 0, 0
	for _, r := range rec.take() {
		switch r.FooterState {
		case "first":
			first++
		case "":
			parsed++
		default:
			t.Errorf("statement %+v", r)
		}
	}
	if first != 1 || parsed < 2 {
		t.Errorf("%d statements parsed the file, %d found it parsed; want 1 and several windows", first, parsed)
	}
	if reservedSeen <= 0 {
		t.Error("nothing reserved while the export handed rows on")
	}
	poolIdle(t, e, "after Close")
}

// Past the budget, a file not yet parsed reopens the instance first;
// the results are the same.
func TestSealedFooters_BudgetRecycles(t *testing.T) {
	e := newSealedEnv(t)
	for h := 10; h < 13; h++ {
		e.hour(h, 100, 512, nil)
	}
	e.pool(256_000_000, 2)
	from, to := hm(10, 0), hm(13, 0)
	c := recordCloses(t)
	rec := recordStmts(t)
	want, err := e.exec.Histogram(e.ctx, sealedReq(t, "needle", from, to))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.take(); len(got) != 0 {
		t.Errorf("closes %v under the default budget, want none", got)
	}
	var most int64
	for _, r := range rec.take() {
		most = max(most, query.ParsedFooterBytes(r.Footer))
	}
	// Room for one file's parsed footer, not two.
	t.Cleanup(query.SetFooterBudgetForTest(most + 1))
	got, err := e.exec.Histogram(e.ctx, sealedReq(t, "needle", from, to))
	if err != nil || got.Total != want.Total {
		t.Fatalf("histogram over the budget: total %d, %v; want %d", got.Total, err, want.Total)
	}
	if r := c.take(); len(r) != 2 || r[0] != "recycle" || r[1] != "recycle" {
		t.Errorf("closes %v, want a recycle before each of the two later files", r)
	}
	poolIdle(t, e, "after the histograms")
}

// fetchNeed is the largest fetch or export statement's need and its
// footer in recs.
func fetchNeed(t *testing.T, recs []query.StmtRecord) (n, r int64) {
	t.Helper()
	for _, x := range recs {
		if (x.Form == "fetch" || x.Form == "export") && x.Need > n {
			n, r = x.Need, x.Footer
		}
	}
	if n == 0 {
		t.Fatal("no fetch statement")
	}
	return n, r
}

// A first parse is granted its need and footer only; a file whose
// parsed copy does not fit in the free bytes beside the statement is
// not kept, and the instance is closed after the statement. A file
// whose need and footer are over the pool is too large (the user's
// decision: the parsed copy is not in the too-large check).
func TestSealedFooters_NotKept(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(256_000_000, 1)
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Limit = 1000
	rec := recordStmts(t)
	x, err := e.exec.PrepareExport(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error { return nil }); err != nil {
		t.Fatal(err)
	}
	x.Close()
	n, r := fetchNeed(t, rec.take())
	p := query.ParsedFooterBytes(r)

	// The fetches fit with the footer, the parsed copy not beside them.
	e.pool(n+r+p/2, 1)
	c := recordCloses(t)
	x, err = e.exec.PrepareExport(e.ctx, req)
	if err != nil {
		t.Fatalf("export at need + footer + half the parsed copy: %v", err)
	}
	rows, err := x.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error { return nil })
	x.Close()
	if err != nil || rows != 300 {
		t.Fatalf("export: %d rows, %v", rows, err)
	}
	first := 0
	for _, s := range rec.take() {
		if (s.Form == "fetch" || s.Form == "export") && s.Need == n {
			if s.FooterState != "first" || s.MemoryLimit != n+r || s.Limit != n+r {
				t.Errorf("fetch %+v: want each to parse the file, granted need and footer", s)
			}
			first++
		}
	}
	if first < 2 {
		t.Errorf("%d fetches parsed the file; want every window to", first)
	}
	if got := c.take(); !slices.Contains(got, "not_kept") {
		t.Errorf("closes %v, want the instance closed after a footer it could not keep", got)
	}
	poolIdle(t, e, "after the export")

	// One byte less than need and footer: too large.
	e.pool(n+r-1, 1)
	if x, err := e.exec.PrepareExport(e.ctx, req); !errors.Is(err, query.ErrSegmentTooLarge) {
		if err == nil {
			x.Close()
		}
		t.Fatalf("export below need + footer: %v, want segment_too_large", err)
	}
}

// A request holding a reservation and doing nothing in the pool (an
// export whose writer is stalled) gives it back to another request's
// statement that needs it; the other request is not held up by the
// slow client, and the stalled export finishes once its writer moves.
func TestSealedFooters_IdleExportGivesBack(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	e.pool(256_000_000, 1)
	t.Cleanup(query.SetExportWindowForTest(1, 16<<10))
	req := sealedReq(t, "", hm(10, 0), hm(11, 0))
	req.Limit = 1000
	rec := recordStmts(t)
	x, err := e.exec.PrepareExport(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error { return nil }); err != nil {
		t.Fatal(err)
	}
	x.Close()
	n, r := fetchNeed(t, rec.take())
	// The fetch keeps its parsed copy beside its grant; the other
	// request's first fetch runs out of memory (forced), and its retry
	// needs the whole pool.
	limit := n + r + query.ParsedFooterBytes(r)
	e.pool(limit, 1)
	c := recordCloses(t)
	var forceMu sync.Mutex
	forceB, forced := false, false
	t.Cleanup(query.SetSealedStmtHookForTest(func(s query.StmtRecord) error {
		forceMu.Lock()
		defer forceMu.Unlock()
		if forceB && !forced && s.Form == "export" {
			forced = true
			return query.ForcedOOM
		}
		return nil
	}))

	a, err := e.exec.PrepareExport(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	stalled := make(chan struct{})
	moveOn := make(chan struct{})
	var once sync.Once
	aDone := make(chan error, 1)
	go func() {
		rows, err := a.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error {
			once.Do(func() {
				close(stalled)
				<-moveOn
			})
			return nil
		})
		if err == nil && rows != 300 {
			err = errors.New("short export")
		}
		aDone <- err
	}()
	<-stalled
	if _, reserved, _ := e.exec.SealedPoolForTest(); reserved == 0 {
		t.Fatal("the stalled export holds no reservation")
	}
	forceMu.Lock()
	forceB = true
	forceMu.Unlock()
	bDone := make(chan error, 1)
	go func() {
		b, err := e.exec.PrepareExport(e.ctx, req)
		if err == nil {
			_, err = b.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error { return nil })
			b.Close()
		}
		bDone <- err
	}()
	select {
	case err := <-bDone:
		if err != nil {
			t.Fatalf("the other export: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(moveOn)
		t.Fatal("the other export waited on the stalled one's reservation")
	}
	close(moveOn)
	if err := <-aDone; err != nil {
		t.Fatalf("the stalled export: %v", err)
	}
	a.Close()
	if got := c.take(); !slices.Contains(got, "reclaimed") || !forced {
		t.Errorf("closes %v (forced %v), want the stalled export's reservation reclaimed for the retry", got, forced)
	}
	poolIdle(t, e, "after both exports")
}

// A statement that runs out of memory while its request keeps a parsed
// footer is retried with the whole pool: the request drops its
// reservation to wait for it, and the retry parses the file again.
func TestSealedFooters_WholePoolRetryDrops(t *testing.T) {
	e := newSealedEnv(t)
	e.hour(10, 300, 1024, nil)
	const limit = 256_000_000
	e.pool(limit, 2)
	c := recordCloses(t)
	var mu sync.Mutex
	var recs []query.StmtRecord
	forced := false
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		mu.Lock()
		defer mu.Unlock()
		recs = append(recs, r)
		if r.Form == "fetch" && !forced {
			forced = true
			return query.ForcedOOM
		}
		return nil
	}))
	resp, err := e.exec.Run(e.ctx, sealedReq(t, "", hm(10, 0), hm(11, 0)))
	if err != nil || len(resp.Events) != 100 {
		t.Fatalf("search: %d events, %v", len(resp.Events), err)
	}
	mu.Lock()
	defer mu.Unlock()
	var retry *query.StmtRecord
	for i := range recs {
		if recs[i].Form == "fetch" && recs[i].Attempt == 1 {
			retry = &recs[i]
		}
	}
	if retry == nil {
		t.Fatalf("no retry in %+v", recs)
	}
	if retry.MemoryLimit != limit || retry.Threads != 1 || retry.FooterState != "first" {
		t.Errorf("retry %+v: want the whole pool on one thread, parsing the file again", *retry)
	}
	if got := c.take(); !slices.Contains(got, "drop") {
		t.Errorf("closes %v, want the reservation dropped before the retry waited", got)
	}
	poolIdle(t, e, "after the retry")
}

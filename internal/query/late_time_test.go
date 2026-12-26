package query_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// #210: late events are found by their own time while the segment they
// were stored in is open and after it seals, by every reader, and pages
// stay right when segments overlap in time.

type lateEnv struct {
	t     *testing.T
	ctx   context.Context
	clock time.Time
	cat   *catalog.Catalog
	mgr   *segments.Manager
	exec  *query.Executor
}

func newLateEnv(t *testing.T, clock time.Time) *lateEnv {
	t.Helper()
	e := &lateEnv{t: t, ctx: context.Background(), clock: clock}
	dir := t.TempDir()
	var err error
	e.cat, err = catalog.Open(e.ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.cat.Close() })
	e.mgr, err = segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, Catalog: e.cat,
		Now: func() time.Time { return e.clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.mgr.Close() })
	e.exec = query.NewExecutor(e.cat, e.mgr, nil)
	return e
}

func (e *lateEnv) flush(evs ...ingest.Event) {
	e.t.Helper()
	if err := e.mgr.Flush(e.ctx, evs); err != nil {
		e.t.Fatal(err)
	}
}

func (e *lateEnv) seal(at time.Time, want string) {
	e.t.Helper()
	e.clock = at
	if ids, err := e.mgr.SealOnce(e.ctx); err != nil || fmt.Sprint(ids) != "["+want+"]" {
		e.t.Fatalf("seal at %v: %v, %v", at, ids, err)
	}
}

func (e *lateEnv) timeStart(id string) time.Time {
	e.t.Helper()
	row, err := e.cat.GetSegment(e.ctx, id)
	if err != nil {
		e.t.Fatal(err)
	}
	return row.TimeStart
}

func hm(h, m int) time.Time { return time.Date(2026, 5, 12, h, m, 0, 0, time.UTC) }

func rawEvent(ts time.Time, raw, service string) ingest.Event {
	return ingest.Event{Timestamp: ts, Service: service, Source: "default", Level: "info", Attributes: map[string]any{}, Rest: raw}
}

// pages runs the search one event a page, following the cursor, and
// returns every event's raw line in order.
func (e *lateEnv) pages(from, to time.Time, order string) []string {
	e.t.Helper()
	out := []string{}
	cursor := ""
	for i := 0; i < 10; i++ {
		resp, err := e.exec.Run(e.ctx, query.Request{
			From: from, To: to, Limit: 1, Cursor: cursor, MaxTimeRange: 24 * time.Hour,
			Sort: []query.SortKey{{Field: "timestamp", Order: order}},
		})
		if err != nil {
			e.t.Fatalf("page %d: %v", i, err)
		}
		for _, ev := range resp.Events {
			out = append(out, ev.Raw)
		}
		if resp.NextCursor == "" {
			return out
		}
		cursor = resp.NextCursor
	}
	e.t.Fatal("too many pages")
	return nil
}

// Every reader finds a late event by its own time, while its segment is
// open and after it seals.
func TestLateEvents_OwnRangeAllReaders(t *testing.T) {
	e := newLateEnv(t, hm(15, 10))
	e.flush(
		rawEvent(hm(15, 5), "on-time", "svc-now"),
		// 14:00 was never opened: late.
		rawEvent(hm(14, 45), "past", "svc-past"),
	)
	from, to := hm(14, 40), hm(14, 50)
	req := query.Request{From: from, To: to, Limit: 10, MaxTimeRange: 24 * time.Hour,
		Facets: []query.FacetSpec{{Name: "service", Field: "service"}}}

	checkAll := func(state string) {
		t.Helper()
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil || len(resp.Events) != 1 || resp.Events[0].Raw != "past" {
			t.Fatalf("%s: search %+v, %v", state, resp.Events, err)
		}
		vals := resp.Facets["service"].Values
		if len(vals) != 1 || vals[0].Value != "svc-past" || vals[0].Count != 1 {
			t.Fatalf("%s: facet %+v", state, vals)
		}
		if n, exact, _, _, err := e.exec.Count(e.ctx, req, 0); err != nil || n != 1 || !exact {
			t.Fatalf("%s: count %d exact=%v, %v", state, n, exact, err)
		}
		h, err := e.exec.Histogram(e.ctx, req)
		if err != nil || h.Total != 1 {
			t.Fatalf("%s: histogram total %d, %v", state, h.Total, err)
		}
		for _, b := range h.Buckets {
			in := !hm(14, 45).Before(b.Start) && hm(14, 45).Before(b.End)
			if (b.Count == 1) != in {
				t.Fatalf("%s: histogram bucket %v-%v has %d", state, b.Start, b.End, b.Count)
			}
		}
		var streamed []string
		if _, err := e.exec.Stream(e.ctx, req, query.StreamAll, func(ev query.ResultEvent) error {
			streamed = append(streamed, ev.Raw)
			return nil
		}); err != nil || fmt.Sprint(streamed) != "[past]" {
			t.Fatalf("%s: export %v, %v", state, streamed, err)
		}
	}
	checkAll("open")
	e.seal(hm(16, 2), "202605121500")
	checkAll("sealed")
}

// Two segments whose time ranges overlap because one holds late events
// for the other's window: a page sorted by timestamp is the true top of
// both, and paging returns every event once, in order.
func TestRun_TopKAcrossOverlappingSegments(t *testing.T) {
	type scenario struct {
		name  string
		first []ingest.Event // the 14:00 window, sealed before the rest arrive
		late  []ingest.Event // written at 15:12 to the 15:00 segment
		order string
		// starts are the catalog time_start of 14:00 and, once sealed,
		// 15:00, which decide main's order before #210.
		starts [2]time.Time
		want   []string
	}
	scenarios := []scenario{{
		name:   "desc",
		first:  []ingest.Event{rawEvent(hm(14, 5), "a05", ""), rawEvent(hm(14, 48), "a48", "")},
		late:   []ingest.Event{rawEvent(hm(14, 41), "b41", ""), rawEvent(hm(14, 42), "b42", ""), rawEvent(hm(15, 10), "b10", "")},
		order:  "desc",
		starts: [2]time.Time{hm(14, 5), hm(14, 41)},
		want:   []string{"a48", "b42", "b41"},
	}, {
		name:   "asc",
		first:  []ingest.Event{rawEvent(hm(14, 5), "a05", ""), rawEvent(hm(14, 45), "a45", ""), rawEvent(hm(14, 46), "a46", "")},
		late:   []ingest.Event{rawEvent(hm(14, 30), "b30", ""), rawEvent(hm(14, 41), "b41", ""), rawEvent(hm(15, 10), "b10", "")},
		order:  "asc",
		starts: [2]time.Time{hm(14, 5), hm(14, 30)},
		want:   []string{"b41", "a45", "a46"},
	}}
	for _, sc := range scenarios {
		// "sealed" fails before #210 because of the page loop; "open"
		// because the open segment was selected by its window.
		for _, sealSecond := range []bool{true, false} {
			name := sc.name + "/open"
			if sealSecond {
				name = sc.name + "/sealed"
			}
			t.Run(name, func(t *testing.T) {
				e := newLateEnv(t, hm(14, 50))
				e.flush(sc.first...)
				e.seal(hm(15, 2), "202605121400")
				e.clock = hm(15, 12)
				e.flush(sc.late...)
				if sealSecond {
					e.seal(hm(16, 2), "202605121500")
					if got := e.timeStart("202605121500"); !got.Equal(sc.starts[1]) {
						t.Fatalf("15:00 time_start %v, want %v", got, sc.starts[1])
					}
				}
				if got := e.timeStart("202605121400"); !got.Equal(sc.starts[0]) {
					t.Fatalf("14:00 time_start %v, want %v", got, sc.starts[0])
				}
				if got := e.pages(hm(14, 40), hm(14, 50), sc.order); fmt.Sprint(got) != fmt.Sprint(sc.want) {
					t.Fatalf("pages %v, want %v", got, sc.want)
				}
			})
		}
	}
}

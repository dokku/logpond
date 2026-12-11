package query_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #230: the export merges segments by the order search pages give,
// whatever order it walks them in, prunes only segments that cannot
// hold a winning row, and holds the segments it reads until it closes.

// keysQueries counts the keys queries an export runs, by segment.
func keysQueries(t *testing.T) map[string]int {
	t.Helper()
	var mu sync.Mutex
	got := map[string]int{}
	t.Cleanup(query.SetExportQueriesForTest(func(kind, id string) {
		if kind == "keys" {
			mu.Lock()
			got[id]++
			mu.Unlock()
		}
	}))
	return got
}

// Ties go by segment id, not by the order segments are walked in. Desc
// walks by newest event: the 14:00 segment (14:48) before the 15:00 one
// (all late, newest 14:46), while a tie at 14:45 must put the 15:00
// segment's row first. Asc walks by oldest event: the 15:00 segment
// (late 14:03) before the 14:00 one (14:05), while a tie at 14:45 must
// put the 14:00 segment's row first.
func TestExport_TiesFollowSegmentIDNotWalkOrder(t *testing.T) {
	for _, order := range []string{"desc", "asc"} {
		for _, state := range []string{"open", "sealed"} {
			t.Run(order+"/"+state, func(t *testing.T) {
				e := newLateEnv(t, hm(14, 50))
				var first, late []ingest.Event
				var want []string
				if order == "desc" {
					first = []ingest.Event{rawEvent(hm(14, 5), "a05", ""), rawEvent(hm(14, 45), "a45", ""), rawEvent(hm(14, 48), "a48", "")}
					late = []ingest.Event{rawEvent(hm(14, 45), "b45", ""), rawEvent(hm(14, 46), "b46", "")}
					want = []string{"a48", "b46", "b45", "a45", "a05"}
				} else {
					first = []ingest.Event{rawEvent(hm(14, 5), "a05", ""), rawEvent(hm(14, 45), "a45", "")}
					late = []ingest.Event{rawEvent(hm(14, 3), "b03", ""), rawEvent(hm(14, 45), "b45", ""), rawEvent(hm(15, 10), "b10", "")}
					want = []string{"b03", "a05", "a45", "b45", "b10"}
				}
				e.flush(first...)
				e.seal(hm(15, 2), "202605121400")
				e.clock = hm(15, 12)
				e.flush(late...)
				if state == "sealed" {
					e.seal(hm(16, 2), "202605121500")
				}
				from, to := hm(14, 0), hm(15, 30)
				if got := e.pagesOf(from, to, order, 2); fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("pages %v, want %v", got, want)
				}
				for limit := 1; limit <= len(want); limit++ {
					if got := e.export(from, to, order, limit, query.StreamAll); fmt.Sprint(got) != fmt.Sprint(want[:limit]) {
						t.Errorf("export capped at %d: %v, want %v", limit, got, want[:limit])
					}
				}
			})
		}
	}
}

// The walk stops only at a segment whose newest event is strictly
// before the kth key (desc), or oldest strictly after it (asc): one that
// reaches the kth key's time exactly can still beat it on the tie.
func TestExport_PruneKeepsASegmentAtTheKthTime(t *testing.T) {
	t.Run("desc", func(t *testing.T) {
		e := newLateEnv(t, hm(14, 50))
		e.flush(rawEvent(hm(14, 45), "a45", ""), rawEvent(hm(14, 48), "a48", ""))
		e.seal(hm(15, 2), "202605121400")
		e.clock = hm(15, 12)
		e.flush(rawEvent(hm(14, 45), "b45", ""))
		e.seal(hm(16, 2), "202605121500")
		// The 15:00 segment's newest event is 14:45, the kth key's time.
		got := keysQueries(t)
		if out := e.export(hm(14, 0), hm(15, 30), "desc", 1, query.StreamAll); fmt.Sprint(out) != "[a48]" {
			t.Errorf("limit 1: %v", out)
		}
		if got["202605121500"] != 1 {
			t.Errorf("keys queries %v: the 15:00 segment was pruned at the kth time", got)
		}
		if out := e.export(hm(14, 0), hm(15, 30), "desc", 2, query.StreamAll); fmt.Sprint(out) != "[a48 b45]" {
			t.Errorf("limit 2: %v, want [a48 b45]", out)
		}
	})
	t.Run("asc", func(t *testing.T) {
		e := newLateEnv(t, hm(14, 50))
		e.flush(rawEvent(hm(14, 5), "a05", ""), rawEvent(hm(14, 10), "a10", ""))
		e.seal(hm(15, 2), "202605121400")
		e.clock = hm(15, 12)
		e.flush(rawEvent(hm(14, 10), "b10", ""), rawEvent(hm(15, 10), "c10", ""))
		e.seal(hm(16, 2), "202605121500")
		// The 15:00 segment's oldest event is 14:10, the kth key's time.
		got := keysQueries(t)
		if out := e.export(hm(14, 0), hm(15, 30), "asc", 1, query.StreamAll); fmt.Sprint(out) != "[a05]" {
			t.Errorf("limit 1: %v", out)
		}
		if got["202605121500"] != 1 {
			t.Errorf("keys queries %v: the 15:00 segment was pruned at the kth time", got)
		}
		if out := e.export(hm(14, 0), hm(15, 30), "asc", 3, query.StreamAll); fmt.Sprint(out) != "[a05 a10 b10]" {
			t.Errorf("limit 3: %v, want [a05 a10 b10]", out)
		}
	})
	t.Run("disjoint segments are pruned", func(t *testing.T) {
		e := newLateEnv(t, hm(13, 50))
		e.flush(rawEvent(hm(13, 5), "z05", ""))
		e.seal(hm(14, 2), "202605121300")
		e.clock = hm(14, 50)
		e.flush(rawEvent(hm(14, 5), "a05", ""), rawEvent(hm(14, 45), "a45", ""))
		e.seal(hm(15, 2), "202605121400")
		got := keysQueries(t)
		if out := e.export(hm(13, 0), hm(15, 0), "desc", 1, query.StreamAll); fmt.Sprint(out) != "[a45]" {
			t.Errorf("export: %v", out)
		}
		if got["202605121300"] != 0 || got["202605121400"] != 1 {
			t.Errorf("keys queries %v, want the 14:00 segment only", got)
		}
	})
}

// The export holds every segment with rows in it from PrepareExport to
// Close, and none after, however it ends; a segment whose rows the cap
// leaves out is let go at once.
func TestExport_HoldsItsSegmentsUntilClose(t *testing.T) {
	e := newLateEnv(t, hm(14, 50))
	e.flush(rawEvent(hm(14, 5), "a05", ""), rawEvent(hm(14, 45), "a45", ""))
	e.seal(hm(15, 2), "202605121400")
	e.clock = hm(15, 12)
	e.flush(rawEvent(hm(15, 10), "b10", ""), rawEvent(hm(15, 11), "b11", ""))
	e.seal(hm(16, 2), "202605121500")
	const a, b = "202605121400", "202605121500"
	req := func(limit int) query.Request {
		return query.Request{From: hm(14, 0), To: hm(15, 30), Limit: limit, MaxTimeRange: 24 * time.Hour}
	}
	busy := func() string { return fmt.Sprint(e.exec.IsSegmentBusy(a), e.exec.IsSegmentBusy(b)) }

	x, err := e.exec.PrepareExport(e.ctx, req(3))
	if err != nil {
		t.Fatal(err)
	}
	if busy() != "true true" || !x.Truncated() {
		t.Fatalf("prepared: busy %s, truncated %v", busy(), x.Truncated())
	}
	if _, err := x.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if busy() != "true true" {
		t.Errorf("after a pass: busy %s, want both held until Close", busy())
	}
	x.Close()
	x.Close()
	if busy() != "false false" {
		t.Errorf("closed: busy %s", busy())
	}

	// Newest first, limit 2: the 14:00 segment's keys are read (the cap
	// is not yet full of keys) but none is kept.
	x, err = e.exec.PrepareExport(e.ctx, req(2))
	if err != nil {
		t.Fatal(err)
	}
	if busy() != "false true" {
		t.Errorf("limit 2: busy %s, want only the 15:00 segment held", busy())
	}
	stop := errors.New("client went away")
	if _, err := x.Stream(e.ctx, query.StreamAll, func(query.ResultEvent) error { return stop }); !errors.Is(err, stop) {
		t.Errorf("stream = %v", err)
	}
	x.Close()
	if busy() != "false false" {
		t.Errorf("after an aborted stream: busy %s", busy())
	}

	// A prepare that fails holds nothing.
	ctx, cancel := context.WithCancel(e.ctx)
	cancel()
	if _, err := e.exec.PrepareExport(ctx, req(3)); err == nil {
		t.Error("PrepareExport with a cancelled context succeeded")
	}
	if busy() != "false false" {
		t.Errorf("after a failed prepare: busy %s", busy())
	}
}

// The CSV export's first pass reads the attributes of exactly the rows
// the export holds, in any order.
func TestExport_EachAttributesReadsTheExportedRows(t *testing.T) {
	for _, state := range []string{"open", "sealed"} {
		t.Run(state, func(t *testing.T) {
			e := newLateEnv(t, hm(14, 50))
			ev := func(ts time.Time, raw string) ingest.Event {
				x := rawEvent(ts, raw, "")
				x.Attributes = map[string]any{"k": raw}
				return x
			}
			e.flush(ev(hm(14, 5), "a05"), ev(hm(14, 45), "a45"), ev(hm(14, 48), "a48"))
			e.seal(hm(15, 2), "202605121400")
			e.clock = hm(15, 12)
			e.flush(ev(hm(14, 41), "b41"), ev(hm(14, 45), "b45"), ev(hm(15, 10), "b10"))
			if state == "sealed" {
				e.seal(hm(16, 2), "202605121500")
			}
			for _, limit := range []int{1, 3, 4, 6} {
				x, err := e.exec.PrepareExport(e.ctx, query.Request{From: hm(14, 0), To: hm(15, 30), Limit: limit, MaxTimeRange: 24 * time.Hour})
				if err != nil {
					t.Fatal(err)
				}
				var rows, attrs []string
				if _, err := x.Stream(e.ctx, query.StreamAll, func(ev query.ResultEvent) error {
					rows = append(rows, ev.Attributes)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := x.EachAttributes(e.ctx, func(ev query.ResultEvent) error {
					attrs = append(attrs, ev.Attributes)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				x.Close()
				sort.Strings(rows)
				sort.Strings(attrs)
				if fmt.Sprint(rows) != fmt.Sprint(attrs) {
					t.Errorf("limit %d: attributes %v, want those of %v", limit, attrs, rows)
				}
			}
		})
	}
}

// HoldForRemoval refuses while a query holds the segment, or another
// remover does; while it is held, a new read waits for the release.
func TestExecutor_HoldForRemoval(t *testing.T) {
	e := newLateEnv(t, hm(14, 50))
	const id = "202605121400"
	release := e.exec.AcquireForTest(id)
	if _, ok := e.exec.HoldForRemoval(id); ok {
		t.Fatal("hold granted while a query reads the segment")
	}
	release()
	hold, ok := e.exec.HoldForRemoval(id)
	if !ok {
		t.Fatal("hold refused with no reader")
	}
	if _, ok := e.exec.HoldForRemoval(id); ok {
		t.Fatal("second hold granted")
	}
	acquired := make(chan func())
	go func() { acquired <- e.exec.AcquireForTest(id) }()
	select {
	case <-acquired:
		t.Fatal("a read started during a hold")
	case <-time.After(50 * time.Millisecond):
	}
	hold()
	hold()
	select {
	case r := <-acquired:
		if !e.exec.IsSegmentBusy(id) {
			t.Error("the waiting read did not take the segment")
		}
		r()
	case <-time.After(5 * time.Second):
		t.Fatal("the waiting read did not start after the release")
	}
}

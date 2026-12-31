package query_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #245: sorts on fields other than timestamp, across a sealed segment and
// an open one.

// hostEvent is an event at ts with the given host ("" stores NULL).
func hostEvent(ts time.Time, raw, host string) ingest.Event {
	ev := rawEvent(ts, raw, "svc")
	ev.Host = host
	return ev
}

// twoSegments writes sealed to the 14:00 segment and seals it, then open
// to the open 15:00 segment.
func twoSegments(t *testing.T, sealed, open []ingest.Event) *lateEnv {
	t.Helper()
	e := newLateEnv(t, hm(14, 50))
	e.flush(sealed...)
	e.seal(hm(15, 2), "202605121400")
	e.clock = hm(15, 30)
	e.flush(open...)
	return e
}

func hosts(prefix string, hour int, host string, n int) []ingest.Event {
	out := make([]ingest.Event, n)
	for i := range out {
		out[i] = hostEvent(hm(hour, 21+i), fmt.Sprintf("%s%d", prefix, i), host)
	}
	return out
}

func (e *lateEnv) sorted(keys []query.SortKey, limit int, cursor string) (query.Response, error) {
	return e.exec.Run(e.ctx, query.Request{From: hm(14, 0), To: hm(16, 0), Limit: limit, Cursor: cursor, MaxTimeRange: 24 * time.Hour, Sort: keys})
}

// A page whose last event so far has a NULL key still takes a later
// segment's rows with a value, which come before it in both directions;
// a page whose last event has a value takes none of a later segment's
// NULL rows, which come after it (review B1).
func TestRun_OtherSortBoundKeepsNullsLast(t *testing.T) {
	layouts := map[string][2][]ingest.Event{
		"NULLs sealed": {hosts("n", 14, "", 3), hosts("v", 15, "h1", 3)},
		"NULLs open":   {hosts("v", 14, "h1", 3), hosts("n", 15, "", 3)},
	}
	var scanned int64
	for name, l := range layouts {
		for _, order := range []string{"asc", "desc"} {
			e := twoSegments(t, l[0], l[1])
			keys := []query.SortKey{{Field: "host", Order: order}}
			resp, err := e.sorted(keys, 1, "")
			if err != nil || len(resp.Events) != 1 || resp.Events[0].Host.String != "h1" {
				t.Fatalf("%s, %s: page 1 %+v, %v", name, order, resp.Events, err)
			}
			scanned += resp.Stats.RowsScanned
			var got []string
			for cursor := "x"; cursor != ""; {
				if cursor == "x" {
					cursor = ""
				}
				resp, err := e.sorted(keys, 2, cursor)
				if err != nil {
					t.Fatal(err)
				}
				for _, ev := range resp.Events {
					got = append(got, ev.Raw)
				}
				cursor = resp.NextCursor
			}
			if len(got) != 6 || !strings.HasPrefix(strings.Join(got[:3], ""), "v") || strings.Count(strings.Join(got[:3], ""), "v") != 3 {
				t.Errorf("%s, %s: pages %v, want the three hosts first", name, order, got)
			}
		}
	}
	// Each page 1 reads 2 rows of the first segment it walks. When that
	// segment holds the values, the NULL segment returns none; when it
	// holds the NULLs, the value segment returns 2. Two layouts and two
	// orders: 4 × 2 + 2 × 2.
	if scanned != 12 {
		t.Fatalf("rows scanned %d, want 12", scanned)
	}
}

// Go's merge and DuckDB's ORDER BY agree on string order: bytewise, so
// upper case before lower, a prefix first, and non-ASCII after ASCII,
// with NULL last in both directions (review S6).
func TestRun_OtherSortStringOrder(t *testing.T) {
	values := []string{"é", "abc", "z", "B", "", "ab", "a"}
	mk := func(hour int, prefix string) []ingest.Event {
		var out []ingest.Event
		for i, v := range values {
			ev := rawEvent(hm(hour, 21+i), prefix+v, v)
			out = append(out, ev)
		}
		return out
	}
	e := twoSegments(t, mk(14, "s:"), mk(15, "o:"))
	want := map[string][]string{
		"asc":  {"B", "a", "ab", "abc", "z", "é", ""},
		"desc": {"é", "z", "abc", "ab", "a", "B", ""},
	}
	for order, vals := range want {
		keys := []query.SortKey{{Field: "service", Order: order}}
		for _, size := range []int{1, 3, 100} {
			var got []string
			cursor := ""
			for i := 0; ; i++ {
				if i > 20 {
					t.Fatal("too many pages")
				}
				resp, err := e.sorted(keys, size, cursor)
				if err != nil {
					t.Fatal(err)
				}
				for _, ev := range resp.Events {
					got = append(got, ev.Service.String)
				}
				if cursor = resp.NextCursor; cursor == "" {
					break
				}
			}
			var expect []string
			for _, v := range vals {
				expect = append(expect, v, v)
			}
			if fmt.Sprint(got) != fmt.Sprint(expect) {
				t.Errorf("%s, %d a page: %q, want %q", order, size, got, expect)
			}
		}
	}
}

// Rows written to the open segment between pages of a service sort do
// not make an earlier row skip or repeat; new rows that sort before the
// cursor are not shown, and those after it are (review S6).
func TestRun_OtherSortRowsWrittenBetweenPages(t *testing.T) {
	e := newLateEnv(t, hm(14, 50))
	for i := 0; i < 8; i++ {
		e.flush(rawEvent(hm(14, 20+i), fmt.Sprintf("m%d", i), fmt.Sprintf("m%d", i%3)))
	}
	keys := []query.SortKey{{Field: "service", Order: "asc"}}
	seen := map[string]int{}
	cursor := ""
	for i := 0; ; i++ {
		if i > 20 {
			t.Fatal("too many pages")
		}
		if i == 2 {
			e.flush(rawEvent(hm(14, 40), "before", "a"), rawEvent(hm(14, 41), "after", "z"),
				rawEvent(hm(14, 42), "tied-new", "m1"))
		}
		resp, err := e.exec.Run(e.ctx, query.Request{From: hm(14, 0), To: hm(15, 0), Limit: 2, Cursor: cursor, MaxTimeRange: 24 * time.Hour, Sort: keys})
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range resp.Events {
			seen[ev.Raw]++
		}
		if cursor = resp.NextCursor; cursor == "" {
			break
		}
	}
	for i := 0; i < 8; i++ {
		if r := fmt.Sprintf("m%d", i); seen[r] != 1 {
			t.Errorf("%s returned %d times", r, seen[r])
		}
	}
	if seen["before"] != 0 || seen["after"] != 1 || seen["tied-new"] > 1 {
		t.Errorf("new rows: %v", seen)
	}
}

// A cursor of a level sort held across its segment's seal can repeat
// the rows of its tie group an earlier page showed, once; nothing is
// skipped (the user's decision on #245).
func TestRun_OtherSortCursorAcrossASeal(t *testing.T) {
	e := newLateEnv(t, hm(14, 50))
	levels := []string{"info", "warn", "info", "error", "info", "warn", "info", "info"}
	var all []string
	for i, l := range levels {
		ev := rawEvent(hm(14, 20+i), fmt.Sprintf("r%d", i), "svc")
		ev.Level = l
		e.flush(ev)
		all = append(all, ev.RawLine())
	}
	keys := []query.SortKey{{Field: "level", Order: "asc"}}
	page := func(cursor string) query.Response {
		resp, err := e.exec.Run(e.ctx, query.Request{From: hm(14, 0), To: hm(15, 0), Limit: 2, Cursor: cursor, MaxTimeRange: 24 * time.Hour, Sort: keys})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	seen := map[string]int{}
	cursor := ""
	// error, then into the info tie group.
	for i := 0; i < 2; i++ {
		resp := page(cursor)
		for _, ev := range resp.Events {
			seen[ev.Raw]++
		}
		cursor = resp.NextCursor
	}
	e.seal(hm(15, 2), "202605121400")
	for i := 0; cursor != ""; i++ {
		if i > 20 {
			t.Fatal("too many pages")
		}
		resp := page(cursor)
		for _, ev := range resp.Events {
			seen[ev.Raw]++
		}
		cursor = resp.NextCursor
	}
	repeats := 0
	for _, r := range all {
		switch n := seen[r]; {
		case n == 0 || n > 2:
			t.Errorf("%s returned %d times", r, n)
		case n == 2:
			repeats++
		}
	}
	if repeats == 0 {
		t.Errorf("no repeats after the seal (%v); the test no longer covers them", seen)
	}
}

// query.max_term_sort_range caps a search with a word term whose first
// sort key is not timestamp; timestamp sorts and searches without a word
// term, attribute filters included, are not capped (the user's
// decisions on #245).
func TestRun_TermSortRangeCap(t *testing.T) {
	e := newLateEnv(t, hm(14, 50))
	e.flush(rawEvent(hm(14, 20), "boom", "svc"))
	svc := []query.SortKey{{Field: "service", Order: "asc"}}
	ts := []query.SortKey{{Field: "timestamp", Order: "desc"}}
	for _, tc := range []struct {
		name   string
		search string
		keys   []query.SortKey
		span   time.Duration
		capped bool
	}{
		{"term, service, over", "boom", svc, 25 * time.Hour, true},
		{"term, service, at the cap", "boom", svc, 24 * time.Hour, false},
		{"term, timestamp, over", "boom", ts, 25 * time.Hour, false},
		{"no term, service, over", "", svc, 25 * time.Hour, false},
		{"term, timestamp then service, over", "boom", append(append([]query.SortKey{}, ts...), svc...), 25 * time.Hour, false},
	} {
		to := hm(15, 0)
		_, err := e.exec.Run(e.ctx, query.Request{
			From: to.Add(-tc.span), To: to, Search: tc.search, Sort: tc.keys, Limit: 10,
			MaxTimeRange: 7 * 24 * time.Hour, MaxTermSortRange: 24 * time.Hour,
		})
		if tc.capped != errors.Is(err, query.ErrTimeRangeTooLarge) || (!tc.capped && err != nil) {
			t.Errorf("%s: %v", tc.name, err)
		}
		if tc.capped && (err == nil || !strings.Contains(err.Error(), "sorted on service may span at most 24h")) {
			t.Errorf("%s: message %v", tc.name, err)
		}
	}
	// A message filter is a word term too.
	_, err := e.exec.Run(e.ctx, query.Request{
		From: hm(14, 0).Add(-25 * time.Hour), To: hm(15, 0), Sort: svc, Limit: 10, MaxTermSortRange: 24 * time.Hour,
		Filter: query.Leaf{Field: "message", Op: query.OpContains, Value: "boom"},
	})
	if !errors.Is(err, query.ErrTimeRangeTooLarge) {
		t.Errorf("message filter: %v", err)
	}
	// An unpromoted attribute filter is not.
	if _, err := e.exec.Run(e.ctx, query.Request{
		From: hm(14, 0).Add(-25 * time.Hour), To: hm(15, 0), Sort: svc, Limit: 10, MaxTermSortRange: 24 * time.Hour,
		Filter: query.Leaf{Field: "attributes.user", Op: query.OpEq, Value: "u1"},
	}); err != nil {
		t.Errorf("attribute filter: %v", err)
	}
}

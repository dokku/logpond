package query_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #232: the cursor across a seal, from before positions, with more than
// one sort key, with rows written between pages, and export's order.

// page runs one page of the search over 14:40-14:50.
func (e *lateEnv) page(order string, limit int, cursor string, keys ...query.SortKey) (query.Response, error) {
	if len(keys) == 0 {
		keys = []query.SortKey{{Field: "timestamp", Order: order}}
	}
	return e.exec.Run(e.ctx, query.Request{
		From: hm(14, 40), To: hm(14, 50), Limit: limit, Cursor: cursor, MaxTimeRange: 24 * time.Hour,
		Sort: keys,
	})
}

// tiedLayout writes x44, a0-a2 at 14:45 and y46 to the 14:00 window and
// seals it, then b0-b2 at 14:45 to the open 15:00 segment.
func tiedLayout(t *testing.T) *lateEnv {
	t.Helper()
	e := newLateEnv(t, hm(14, 50))
	e.flush(rawEvent(hm(14, 44), "x44", ""), rawEvent(hm(14, 45), "a0", ""), rawEvent(hm(14, 45), "a1", ""),
		rawEvent(hm(14, 45), "a2", ""), rawEvent(hm(14, 46), "y46", ""))
	e.seal(hm(15, 2), "202605121400")
	e.clock = hm(15, 12)
	e.flush(rawEvent(hm(14, 45), "b0", ""), rawEvent(hm(14, 45), "b1", ""), rawEvent(hm(14, 45), "b2", ""))
	return e
}

var tiedAll = []string{"a0", "a1", "a2", "b0", "b1", "b2", "x44", "y46"}

// A cursor held across its segment's seal no longer fits the segment's
// rows: the tied rows of that segment already shown may come back once,
// and nothing is skipped.
func TestRun_CursorAcrossASeal(t *testing.T) {
	for _, order := range []string{"desc", "asc"} {
		t.Run(order, func(t *testing.T) {
			e := tiedLayout(t)
			var before []string
			cursor := ""
			shownB := map[string]bool{}
			for len(shownB) < 2 {
				resp, err := e.page(order, 1, cursor)
				if err != nil || resp.NextCursor == "" {
					t.Fatalf("page before the seal: %+v, %v", resp, err)
				}
				for _, ev := range resp.Events {
					before = append(before, ev.Raw)
					if strings.HasPrefix(ev.Raw, "b") {
						shownB[ev.Raw] = true
					}
				}
				cursor = resp.NextCursor
			}
			e.seal(hm(16, 2), "202605121500")
			var after []string
			for i := 0; ; i++ {
				if i > 20 {
					t.Fatal("too many pages")
				}
				resp, err := e.page(order, 1, cursor)
				if err != nil {
					t.Fatal(err)
				}
				for _, ev := range resp.Events {
					after = append(after, ev.Raw)
				}
				if resp.NextCursor == "" {
					break
				}
				cursor = resp.NextCursor
			}
			seen := map[string]int{}
			for _, r := range append(append([]string{}, before...), after...) {
				seen[r]++
			}
			for _, r := range tiedAll {
				switch {
				case seen[r] == 0:
					t.Errorf("%s skipped", r)
				case seen[r] == 2 && shownB[r]:
					// A tied row of the sealed segment shown before the
					// seal, repeated once.
				case seen[r] != 1:
					t.Errorf("%s returned %d times", r, seen[r])
				}
			}
			if t.Failed() {
				t.Logf("before the seal %v, after %v", before, after)
			}
		})
	}
}

// A cursor from before #232 holds no position: the resume keeps every
// row at its timestamp, so tied rows may repeat once and none is
// skipped.
func TestRun_CursorFromBeforePositions(t *testing.T) {
	for _, order := range []string{"desc", "asc"} {
		t.Run(order, func(t *testing.T) {
			e := tiedLayout(t)
			resp, err := e.page(order, 3, "")
			if err != nil {
				t.Fatal(err)
			}
			got := []string{}
			for _, ev := range resp.Events {
				got = append(got, ev.Raw)
			}
			last := resp.Events[len(resp.Events)-1]
			b, _ := json.Marshal(map[string]any{"ts": last.Timestamp, "seg": last.SegmentID})
			cursor := base64.RawURLEncoding.EncodeToString(b)
			for i := 0; cursor != ""; i++ {
				if i > 20 {
					t.Fatal("too many pages")
				}
				resp, err := e.page(order, 3, cursor)
				if err != nil {
					t.Fatal(err)
				}
				for _, ev := range resp.Events {
					got = append(got, ev.Raw)
				}
				cursor = resp.NextCursor
			}
			seen := map[string]int{}
			for _, r := range got {
				seen[r]++
			}
			for _, r := range tiedAll {
				if seen[r] == 0 || seen[r] > 2 {
					t.Errorf("%s returned %d times (%v)", r, seen[r], got)
				}
			}
		})
	}
}

// A cursor fits only the sort it was handed out for (#245): one sent
// with another sort, a key or a direction that differs, is invalidated.
func TestRun_CursorFitsItsSort(t *testing.T) {
	e := tiedLayout(t)
	two := []query.SortKey{{Field: "timestamp", Order: "desc"}, {Field: "level", Order: "asc"}}
	multi, err := e.page("", 2, "", two...)
	if err != nil || len(multi.Events) != 2 || multi.NextCursor == "" {
		t.Fatalf("two keys: %d events, cursor %q, %v", len(multi.Events), multi.NextCursor, err)
	}
	if _, err := e.page("", 2, multi.NextCursor, two...); err != nil {
		t.Fatalf("cursor with its two keys: %v", err)
	}
	first, err := e.page("desc", 2, "")
	if err != nil || first.NextCursor == "" {
		t.Fatalf("first page: %v", err)
	}
	for name, tc := range map[string]struct {
		cursor string
		keys   []query.SortKey
	}{
		"one key's cursor with two keys": {first.NextCursor, two},
		"two keys' cursor with one key":  {multi.NextCursor, two[:1]},
		"desc cursor on an asc sort":     {first.NextCursor, []query.SortKey{{Field: "timestamp", Order: "asc"}}},
		"timestamp cursor on service":    {first.NextCursor, []query.SortKey{{Field: "service", Order: "desc"}}},
	} {
		if _, err := e.page("", 2, tc.cursor, tc.keys...); !errors.Is(err, query.ErrCursorInvalidated) {
			t.Errorf("%s: %v, want cursor_invalidated", name, err)
		}
	}
}

// otherSortsLayout writes events with tied, distinct and missing
// service and host values to a sealed segment (14:00) and an open one
// (15:00), in an order that differs from every sort tested.
func otherSortsLayout(t *testing.T) *lateEnv {
	t.Helper()
	e := newLateEnv(t, hm(14, 50))
	ev := func(ts time.Time, raw, service, host, level string) ingest.Event {
		x := rawEvent(ts, raw, service)
		x.Host, x.Level = host, level
		return x
	}
	e.flush(
		ev(hm(14, 41), "s0", "web", "h2", "info"), ev(hm(14, 42), "s1", "", "h1", "warn"),
		ev(hm(14, 42), "s2", "api", "", "info"), ev(hm(14, 43), "s3", "web", "h1", "error"),
		ev(hm(14, 44), "s4", "api", "h2", "info"), ev(hm(14, 44), "s5", "", "", "warn"),
		ev(hm(14, 45), "s6", "worker", "h3", "info"),
	)
	e.seal(hm(15, 2), "202605121400")
	e.clock = hm(15, 30)
	e.flush(
		ev(hm(15, 21), "o0", "api", "h1", "error"), ev(hm(15, 22), "o1", "web", "", "info"),
		ev(hm(15, 22), "o2", "", "h2", "info"), ev(hm(15, 23), "o3", "api", "h3", "warn"),
		ev(hm(15, 24), "o4", "zeta", "h1", "info"),
	)
	return e
}

// orderedBy fails unless evs are in the order keys give, NULL after
// every value in both directions.
func orderedBy(t *testing.T, evs []query.ResultEvent, keys []query.SortKey) {
	t.Helper()
	val := func(ev query.ResultEvent, field string) (string, bool) {
		switch field {
		case "timestamp":
			return ev.Timestamp.Format(time.RFC3339Nano), true
		case "service":
			return ev.Service.String, ev.Service.Valid
		case "host":
			return ev.Host.String, ev.Host.Valid
		case "level":
			return ev.Level.String, ev.Level.Valid
		}
		return ev.Source, true
	}
	for i := 1; i < len(evs); i++ {
		for _, k := range keys {
			a, aok := val(evs[i-1], k.Field)
			b, bok := val(evs[i], k.Field)
			if a == b && aok == bok {
				continue
			}
			ok := aok && (!bok || (k.Order == "asc" && a < b) || (k.Order == "desc" && a > b))
			if !ok {
				t.Errorf("%s before %s on %v", evs[i-1].Raw, evs[i].Raw, keys)
			}
			break
		}
	}
}

// A search sorted on any keys pages through every event once, in the
// order of one page holding them all, which is the sort's order across
// segments (#245).
func TestRun_PagesThroughOtherSorts(t *testing.T) {
	e := otherSortsLayout(t)
	k := func(f, o string) query.SortKey { return query.SortKey{Field: f, Order: o} }
	for _, keys := range [][]query.SortKey{
		{k("service", "asc")},
		{k("service", "desc")},
		{k("host", "desc"), k("timestamp", "asc")},
		{k("level", "asc"), k("service", "desc")},
		{k("timestamp", "desc"), k("level", "asc")},
		{k("timestamp", "asc"), k("host", "desc")},
	} {
		all, err := e.exec.Run(e.ctx, query.Request{From: hm(14, 0), To: hm(16, 0), Limit: 100, MaxTimeRange: 24 * time.Hour, Sort: keys})
		if err != nil || len(all.Events) != 12 || all.NextCursor != "" {
			t.Fatalf("%v: one page: %d events, %v", keys, len(all.Events), err)
		}
		orderedBy(t, all.Events, keys)
		var want []string
		for _, ev := range all.Events {
			want = append(want, ev.Raw)
		}
		for _, size := range []int{1, 2, 3, 5} {
			var got []string
			cursor := ""
			for i := 0; ; i++ {
				if i > 20 {
					t.Fatal("too many pages")
				}
				resp, err := e.exec.Run(e.ctx, query.Request{
					From: hm(14, 0), To: hm(16, 0), Limit: size, Cursor: cursor, MaxTimeRange: 24 * time.Hour, Sort: keys,
				})
				if err != nil {
					t.Fatalf("%v, %d a page: %v", keys, size, err)
				}
				for _, ev := range resp.Events {
					got = append(got, ev.Raw)
				}
				if cursor = resp.NextCursor; cursor == "" {
					break
				}
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("%v, %d a page: %v, want %v", keys, size, got, want)
			}
		}
	}
}

// Page 1 of a sort on another field holds the best events of every
// segment, whichever segment is read first, and a segment read once the
// page is full returns only the rows that beat its last (#245).
func TestRun_OtherSortReadsEverySegment(t *testing.T) {
	e := newLateEnv(t, hm(14, 50))
	for i := 0; i < 5; i++ {
		e.flush(rawEvent(hm(14, 41+i), fmt.Sprintf("a%d", i), "alpha"))
	}
	e.seal(hm(15, 2), "202605121400")
	e.clock = hm(15, 30)
	for i := 0; i < 5; i++ {
		e.flush(rawEvent(hm(15, 21+i), fmt.Sprintf("z%d", i), "zeta"))
	}
	var scanned int64
	for order, want := range map[string]string{"asc": "alpha", "desc": "zeta"} {
		resp, err := e.exec.Run(e.ctx, query.Request{
			From: hm(14, 0), To: hm(16, 0), Limit: 1, MaxTimeRange: 24 * time.Hour,
			Sort: []query.SortKey{{Field: "service", Order: order}},
		})
		if err != nil || len(resp.Events) != 1 || resp.Events[0].Service.String != want {
			t.Fatalf("%s: %+v, %v", order, resp.Events, err)
		}
		scanned += resp.Stats.RowsScanned
	}
	// Each order reads 2 rows of the first segment it walks; the second
	// returns 2 more in the order whose best rows are there, and none in
	// the other.
	if scanned != 6 {
		t.Fatalf("rows scanned %d over both orders, want 6", scanned)
	}
}

// Rows written to an open segment between pages, at the cursor's
// timestamp and into the other file, do not make the search skip or
// repeat a row that was there before, in either order.
func TestRun_TiedRowsWrittenBetweenPages(t *testing.T) {
	tied := func(prefix string, n int) []ingest.Event {
		pad := strings.Repeat("x", 2000)
		out := make([]ingest.Event, n)
		for i := range out {
			m := fmt.Sprintf("%s%04d", prefix, i)
			out[i] = ingest.Event{Timestamp: pagingBase, Source: "default", Message: m, Rest: m, Attributes: map[string]any{"pad": pad}}
		}
		return out
	}
	for _, order := range []string{"desc", "asc"} {
		t.Run(order, func(t *testing.T) {
			ctx := context.Background()
			cat, mgr := newPagingManager(t, 1<<20)
			// The first batch passes the 1MB threshold, so later writes
			// go to the other file.
			if err := mgr.Flush(ctx, tied("old", 600)); err != nil {
				t.Fatal(err)
			}
			exec := query.NewExecutor(cat, mgr, nil)
			req := query.Request{
				From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
				MaxTimeRange: 24 * time.Hour, Limit: 100, Sort: []query.SortKey{{Field: "timestamp", Order: order}},
			}
			seen := map[string]int{}
			for i := 0; ; i++ {
				if i > 20 {
					t.Fatal("too many pages")
				}
				if i == 2 {
					if err := mgr.Flush(ctx, tied("new", 100)); err != nil {
						t.Fatal(err)
					}
					checkFiles(t, mgr)
				}
				resp, err := exec.Run(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				for _, ev := range resp.Events {
					seen[ev.Message.String]++
				}
				if resp.NextCursor == "" {
					break
				}
				req.Cursor = resp.NextCursor
			}
			for i := 0; i < 600; i++ {
				if m := fmt.Sprintf("old%04d", i); seen[m] != 1 {
					t.Errorf("%s returned %d times", m, seen[m])
				}
			}
			for m, n := range seen {
				if n != 1 {
					t.Errorf("%s returned %d times", m, n)
				}
			}
		})
	}
}

// checkFiles fails unless the old rows are in one file and the new rows
// in the other.
func checkFiles(t *testing.T, mgr *segments.Manager) {
	t.Helper()
	rows, ok, err := mgr.QueryActive(context.Background(), mgr.CurrentSegmentID(), fmt.Sprintf(
		"SELECT DISTINCT substr(message, 1, 3), %s FROM %s", duckdb.KeyFileColumn, duckdb.KeyedEventsView))
	if err != nil || !ok {
		t.Fatalf("files: %v %v", ok, err)
	}
	defer rows.Close()
	files := map[string]int64{}
	n := 0
	for rows.Next() {
		var p string
		var f int64
		if err := rows.Scan(&p, &f); err != nil {
			t.Fatal(err)
		}
		files[p] = f
		n++
	}
	if n != 2 || files["old"] == files["new"] {
		t.Fatalf("files: %v, want the new rows in the other file", files)
	}
}

// An export lists tied rows of a segment in the order paging shows
// them, open and sealed.
func TestStream_TiesInPagingOrder(t *testing.T) {
	for _, order := range []string{"desc", "asc"} {
		t.Run(order, func(t *testing.T) {
			e := newLateEnv(t, hm(14, 50))
			var evs []ingest.Event
			for i := 0; i < 6; i++ {
				evs = append(evs, rawEvent(hm(14, 45), fmt.Sprintf("t%d", i), ""))
			}
			e.flush(evs...)
			check := func(state string) {
				t.Helper()
				paged := e.pagesOf(hm(14, 40), hm(14, 50), order, 2)
				var streamed []string
				if _, err := e.exec.Stream(e.ctx, query.Request{
					From: hm(14, 40), To: hm(14, 50), Limit: 100, MaxTimeRange: 24 * time.Hour,
					Sort: []query.SortKey{{Field: "timestamp", Order: order}},
				}, query.StreamAll, func(ev query.ResultEvent) error {
					streamed = append(streamed, ev.Raw)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if fmt.Sprint(paged) != fmt.Sprint(streamed) || len(paged) != 6 {
					t.Errorf("%s: pages %v, export %v", state, paged, streamed)
				}
			}
			check("open")
			e.seal(hm(15, 2), "202605121400")
			check("sealed")
		})
	}
}

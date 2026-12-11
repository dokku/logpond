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

// A cursor is refused with more than one sort key, and none is handed
// out; one handed out for the other direction is invalidated.
func TestRun_CursorNeedsOneSortKey(t *testing.T) {
	e := tiedLayout(t)
	two := []query.SortKey{{Field: "timestamp", Order: "desc"}, {Field: "level", Order: "asc"}}
	resp, err := e.page("", 2, "", two...)
	if err != nil || len(resp.Events) != 2 || resp.NextCursor != "" {
		t.Fatalf("two keys: %d events, cursor %q, %v", len(resp.Events), resp.NextCursor, err)
	}
	first, err := e.page("desc", 2, "")
	if err != nil || first.NextCursor == "" {
		t.Fatalf("first page: %v", err)
	}
	if _, err := e.page("", 2, first.NextCursor, two...); !errors.Is(err, query.ErrInvalidSort) {
		t.Fatalf("cursor with two keys: %v, want invalid_sort", err)
	}
	if _, err := e.page("asc", 2, first.NextCursor); !errors.Is(err, query.ErrCursorInvalidated) {
		t.Fatalf("desc cursor on an asc sort: %v, want cursor_invalidated", err)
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
			out[i] = ingest.Event{Timestamp: pagingBase, Source: "default", Message: m, Raw: m, Attributes: map[string]any{"pad": pad}}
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

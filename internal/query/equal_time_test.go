package query_test

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #232: paging returns every event once when events share a timestamp,
// in one segment and across two, open and sealed, in both orders.

// pagesOf runs the search limit events a page, following the cursor, and
// returns every event's raw line in the order the pages gave them.
func (e *lateEnv) pagesOf(from, to time.Time, order string, limit int) []string {
	e.t.Helper()
	out := []string{}
	cursor := ""
	for i := 0; i < 50; i++ {
		resp, err := e.exec.Run(e.ctx, query.Request{
			From: from, To: to, Limit: limit, Cursor: cursor, MaxTimeRange: 24 * time.Hour,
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

func TestRun_PagesThroughEqualTimestamps(t *testing.T) {
	tie := hm(14, 45)
	before := []ingest.Event{rawEvent(hm(14, 44), "x44", "")}
	after := []ingest.Event{rawEvent(hm(14, 46), "y46", "")}
	ties := func(prefix string, n int) []ingest.Event {
		var evs []ingest.Event
		for i := 0; i < n; i++ {
			evs = append(evs, rawEvent(tie, fmt.Sprintf("%s%d", prefix, i), ""))
		}
		return evs
	}
	type layout struct {
		name string
		// first is written to the 14:00 window, which is sealed before
		// late is written at 15:12 to the 15:00 segment.
		first, late []ingest.Event
		sealLate    bool
	}
	layouts := []layout{
		{name: "one-sealed-segment", first: append(append(append([]ingest.Event{}, before...), ties("a", 4)...), after...)},
		{name: "sealed-and-open", first: append(append(append([]ingest.Event{}, before...), ties("a", 3)...), after...), late: ties("b", 3)},
		{name: "two-sealed", first: append(append(append([]ingest.Event{}, before...), ties("a", 3)...), after...), late: ties("b", 3), sealLate: true},
	}
	for _, l := range layouts {
		for _, order := range []string{"desc", "asc"} {
			for _, limit := range []int{1, 2} {
				t.Run(fmt.Sprintf("%s/%s/limit%d", l.name, order, limit), func(t *testing.T) {
					e := newLateEnv(t, hm(14, 50))
					e.flush(l.first...)
					e.seal(hm(15, 2), "202605121400")
					if len(l.late) > 0 {
						e.clock = hm(15, 12)
						e.flush(l.late...)
						if l.sealLate {
							e.seal(hm(16, 2), "202605121500")
						}
					}
					want := []string{}
					for _, ev := range append(append([]ingest.Event{}, l.first...), l.late...) {
						want = append(want, ev.RawLine())
					}
					got := e.pagesOf(hm(14, 40), hm(14, 50), order, limit)

					seen := map[string]int{}
					for _, r := range got {
						seen[r]++
					}
					for _, r := range want {
						if seen[r] != 1 {
							t.Errorf("%s returned %d times", r, seen[r])
						}
					}
					if len(got) != len(want) {
						t.Errorf("got %d events, want %d", len(got), len(want))
					}
					// The first and last events bound the tie group.
					first, last := "x44", "y46"
					if order == "desc" {
						first, last = last, first
					}
					if len(got) > 0 && (got[0] != first || got[len(got)-1] != last) {
						t.Errorf("order: %v", got)
					}
					if t.Failed() {
						sort.Strings(want)
						t.Logf("pages %v, want each of %v once", got, want)
					}
				})
			}
		}
	}
}

package query_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #230: an export over segments whose time ranges overlap, because one
// holds late events for the other's window, comes out in the requested
// order, ties in the order paging gives them (#232), and a capped export
// holds the first rows in that order.

// export streams the range in order with limit rows at most and returns
// every row's raw line.
func (e *lateEnv) export(from, to time.Time, order string, limit int, cols query.StreamColumns) []string {
	e.t.Helper()
	out := []string{}
	n, err := e.exec.Stream(e.ctx, query.Request{
		From: from, To: to, Limit: limit, MaxTimeRange: 24 * time.Hour,
		Sort: []query.SortKey{{Field: "timestamp", Order: order}},
	}, cols, func(ev query.ResultEvent) error {
		out = append(out, ev.Raw)
		return nil
	})
	if err != nil {
		e.t.Fatalf("export: %v", err)
	}
	if n != len(out) {
		e.t.Fatalf("export: n = %d, rows = %d", n, len(out))
	}
	return out
}

func TestStream_OrderAcrossOverlappingSegments(t *testing.T) {
	// Written to the 14:00 window, which seals before the rest arrive.
	first := []ingest.Event{
		rawEvent(hm(14, 5), "a05", ""),
		rawEvent(hm(14, 45), "a45", ""),
		rawEvent(hm(14, 48), "a48", ""),
	}
	// Written at 15:12 to the 15:00 segment: all but b10 are late, and
	// b45 ties a45.
	late := []ingest.Event{
		rawEvent(hm(14, 41), "b41", ""),
		rawEvent(hm(14, 45), "b45", ""),
		rawEvent(hm(14, 47), "b47", ""),
		rawEvent(hm(15, 10), "b10", ""),
	}
	// Ties go by segment id in the direction of the sort (#232): the
	// 15:00 segment's b45 first newest first, the 14:00 one's a45 first
	// oldest first.
	want := map[string][]string{
		"desc": {"b10", "a48", "b47", "b45", "a45", "b41", "a05"},
		"asc":  {"a05", "b41", "a45", "b45", "b47", "a48", "b10"},
	}
	from, to := hm(14, 0), hm(15, 30)
	for _, state := range []string{"open", "sealed"} {
		for _, order := range []string{"desc", "asc"} {
			t.Run(state+"/"+order, func(t *testing.T) {
				e := newLateEnv(t, hm(14, 50))
				e.flush(first...)
				e.seal(hm(15, 2), "202605121400")
				e.clock = hm(15, 12)
				e.flush(late...)
				if state == "sealed" {
					e.seal(hm(16, 2), "202605121500")
				}
				// Paging already gives the true order (#210, #232); the
				// export must agree with it.
				if got := e.pagesOf(from, to, order, 2); fmt.Sprint(got) != fmt.Sprint(want[order]) {
					t.Fatalf("pages %v, want %v", got, want[order])
				}
				// Rows are read in buffered windows (the default here:
				// every run is short), streamed run by run, and in
				// windows of one row.
				for _, mode := range []struct {
					name  string
					run   int
					bytes int64
				}{{"windows", 256, 16 << 20}, {"streamed", 1, 16 << 20}, {"one-row windows", 1 << 20, 1}} {
					restore := query.SetExportWindowForTest(mode.run, mode.bytes)
					if got := e.export(from, to, order, 100, query.StreamAll); fmt.Sprint(got) != fmt.Sprint(want[order]) {
						t.Errorf("%s: export %v, want %v", mode.name, got, want[order])
					}
					for _, limit := range []int{1, 3, 4} {
						if got := e.export(from, to, order, limit, query.StreamAll); fmt.Sprint(got) != fmt.Sprint(want[order][:limit]) {
							t.Errorf("%s: export capped at %d: %v, want %v", mode.name, limit, got, want[order][:limit])
						}
					}
					restore()
				}
				// The CSV export's first pass reads timestamps and
				// attributes only; it must pick the same rows, ties
				// included (the first 5 and 7 hold the a45/b45 tie).
				for _, limit := range []int{5, 7} {
					var all, attrs []string
					for _, c := range []struct {
						cols query.StreamColumns
						out  *[]string
					}{{query.StreamAll, &all}, {query.StreamAttributes, &attrs}} {
						if _, err := e.exec.Stream(e.ctx, query.Request{
							From: from, To: to, Limit: limit, MaxTimeRange: 24 * time.Hour,
							Sort: []query.SortKey{{Field: "timestamp", Order: order}},
						}, c.cols, func(ev query.ResultEvent) error {
							*c.out = append(*c.out, ev.SegmentID+"@"+ev.Timestamp.Format("15:04"))
							return nil
						}); err != nil {
							t.Fatalf("export: %v", err)
						}
					}
					if fmt.Sprint(all) != fmt.Sprint(attrs) {
						t.Errorf("limit %d: passes disagree: all %v, attributes %v", limit, all, attrs)
					}
				}
			})
		}
	}
}

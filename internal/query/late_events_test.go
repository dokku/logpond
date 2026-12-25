package query_test

import (
	"context"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/segments"
)

// The queries docs/search-syntax.md gives for late events (#208): an
// event outside the windows Logpond has open is stored in the current
// segment, marked late, and is found by its own time range whether that
// segment is open or sealed (#210).
func TestLateEvents_SearchSyntaxExamples(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 15, 10, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir:   dir,
		Window:    time.Hour,
		SealGrace: time.Second,
		Catalog:   cat,
		Now:       func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	ev := func(ts time.Time, raw string) ingest.Event {
		return ingest.Event{Timestamp: ts, Source: "default", Level: "info", Attributes: map[string]any{}, Rest: raw}
	}
	if err := mgr.Flush(ctx, []ingest.Event{
		ev(time.Date(2026, 5, 12, 15, 5, 0, 0, time.UTC), "on-time"),
		// 14:00 was never opened: late.
		ev(time.Date(2026, 5, 12, 14, 45, 0, 0, time.UTC), "past"),
		// Ahead of the server's clock: late too.
		ev(time.Date(2026, 5, 12, 17, 10, 0, 0, time.UTC), "future"),
	}); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, mgr, nil)

	search := func(q string, from, to time.Time) []string {
		t.Helper()
		res, err := parser.Parse(q)
		if err != nil {
			t.Fatalf("parse %q: %v", q, err)
		}
		resp, err := exec.Run(ctx, query.Request{
			From: from, To: to, Filter: res.Filter, Search: res.Search,
			Limit: 100, MaxTimeRange: 24 * time.Hour,
		})
		if err != nil {
			t.Fatalf("run %q: %v", q, err)
		}
		out := []string{}
		for _, e := range resp.Events {
			out = append(out, e.Raw)
		}
		sort.Strings(out)
		return out
	}
	at := func(h, m int) time.Time { return time.Date(2026, 5, 12, h, m, 0, 0, time.UTC) }
	check := func(name string, got []string, want ...string) {
		t.Helper()
		if want == nil {
			want = []string{}
		}
		sort.Strings(want)
		if len(got) != len(want) {
			t.Errorf("%s: got %v, want %v", name, got, want)
			return
		}
		for i := range got {
			if got[i] != want[i] {
				t.Errorf("%s: got %v, want %v", name, got, want)
				return
			}
		}
	}

	check("late over both windows", search("@logpond_late:true", at(14, 0), at(18, 0)), "past", "future")
	check("one window's late events", search(`@logpond_intended_segment:"202605121400"`, at(14, 0), at(16, 0)), "past")
	check("a future window's", search(`@logpond_intended_segment:"202605121700"`, at(15, 0), at(18, 0)), "future")
	check("own range while the segment is open", search("@logpond_late:true", at(14, 40), at(14, 50)), "past")
	check("a future event's own range while open", search("@logpond_late:true", at(17, 5), at(17, 15)), "future")

	clock = at(16, 2)
	if ids, err := mgr.SealOnce(ctx); err != nil || len(ids) != 1 || ids[0] != "202605121500" {
		t.Fatalf("seal: %v, %v", ids, err)
	}
	check("own range once the segment sealed", search("@logpond_late:true", at(14, 40), at(14, 50)), "past")
	check("a future event's own range once sealed", search("@logpond_late:true", at(17, 5), at(17, 15)), "future")
}

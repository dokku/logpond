package query_test

import (
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// #394: a statement on the open segment that runs out of memory ends
// its request with the error a sealed one's has, which names the
// setting to raise, in place of a failure only the log explains.
func TestOpenOutOfMemory394_NamesTheSetting(t *testing.T) {
	e := maskEnv394(t)
	const open = "202605121200"
	req := query.Request{From: hm(10, 0), To: hm(13, 0), Limit: 20, MaxTimeRange: 48 * time.Hour,
		Filter: query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"}}
	forms := map[string]func() error{
		"search":    func() error { _, err := e.exec.Run(e.ctx, req); return err },
		"count":     func() error { _, _, _, _, err := e.exec.Count(e.ctx, req, 1_000_000); return err },
		"histogram": func() error { _, err := e.exec.Histogram(e.ctx, req); return err },
		"export": func() error {
			_, err := e.exec.Stream(e.ctx, req, query.StreamAll, func(query.ResultEvent) error { return nil })
			return err
		},
	}
	for name, run := range forms {
		if err := run(); err != nil {
			t.Fatalf("%s before: %v", name, err)
		}
	}
	// DuckDB's own error holds the statement.
	failure := fmt.Errorf("querying active segment: %w: SELECT secret FROM events", query.ForcedOOM)
	for name, run := range forms {
		t.Run(name, func(t *testing.T) {
			var ran []string
			defer query.SetOpenStmtHookForTest(func(id string) error {
				ran = append(ran, id)
				return failure
			})()
			err := run()
			var oom *query.OutOfMemoryError
			if !errors.As(err, &oom) || !errors.Is(err, query.ErrSealedReadOutOfMemory) || !oom.Open || oom.Segment != open {
				t.Fatalf("error %v (%T), statements on %v", err, err, ran)
			}
			// The limit is the one the segment's database runs under.
			want := regexp.MustCompile(`^the query needs more memory than memory_limits\.duckdb \(\d+(\.\d)?(MB|GB)\) allows on the open segment ` + open + `; raise memory_limits\.duckdb or narrow the search$`)
			if got := query.PublicMessage(err); oom.Limit <= 0 || !want.MatchString(got) || !query.Expected(err) {
				t.Errorf("limit %d, message %q", oom.Limit, got)
			}
		})
	}
	// Any other failure there stays what it was.
	t.Run("another error", func(t *testing.T) {
		other := errors.New("Binder Error: no such column")
		defer query.SetOpenStmtHookForTest(func(string) error { return other })()
		err := forms["search"]()
		if !errors.Is(err, other) || errors.Is(err, query.ErrSealedReadOutOfMemory) || query.Expected(err) {
			t.Errorf("error %v", err)
		}
	})
	// A facet's statement that runs out of memory costs the facet's
	// values alone.
	t.Run("a facet", func(t *testing.T) {
		defer query.SetFacetStmtHookForTest(func(segment, form string) error {
			if segment == open {
				return query.ForcedOOM
			}
			return nil
		})()
		r := req
		r.Facets = foldFacets
		r.FacetSampleSize = 48
		resp, err := e.exec.Run(e.ctx, r)
		if err != nil || len(resp.Events) != 20 {
			t.Fatalf("%d events: %v", len(resp.Events), err)
		}
	})
}

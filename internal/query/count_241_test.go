package query_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// queryOnly hides the manager's CountActive, so Count takes the path
// it took before #241: the limited rows read through QueryActive and
// counted in Go.
type queryOnly struct{ next *segments.Manager }

func (q queryOnly) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	return q.next.QueryActive(ctx, id, sqlText, args...)
}

// countFault answers CountActive for every segment with err, or as not
// open when err is nil.
type countFault struct {
	next *segments.Manager
	err  error
}

func (c countFault) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	return c.next.QueryActive(ctx, id, sqlText, args...)
}

func (c countFault) CountActive(context.Context, string, string, ...any) (int64, bool, error) {
	if c.err == nil {
		return 0, false, nil
	}
	return 0, true, c.err
}

// countFixture is an open segment with rows in both of its files,
// expected at 2KB, on a manager that runs maxThreads reader threads.
func countFixture(t *testing.T, maxThreads int) (*catalog.Catalog, *segments.Manager) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "256MB",
		Catalog: cat, Now: func() time.Time { return now }, CheckpointBytes: 1 << 20,
		EventSize: 2048, MaxThreads: maxThreads, RowGroupSize: 2048,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	filler := strings.Repeat("x", 2000)
	batch := func(tag string, n int, base time.Time) []ingest.Event {
		out := make([]ingest.Event, n)
		for i := range out {
			out[i] = ingest.Event{
				Timestamp: base.Add(time.Duration(i) * time.Millisecond), Source: "default",
				Level: []string{"info", "warn", "error"}[i%3], Service: "api", Message: fmt.Sprintf("%s %d", tag, i),
				Attributes: map[string]any{"tag": tag, "odd": i%2 == 1, "pad": filler}, Rest: tag,
			}
		}
		return out
	}
	// Batches under a row group go through the WAL, so writes switch
	// files at the 1MB threshold and both files get rows.
	for _, part := range []struct {
		tag  string
		n    int
		base time.Time
	}{
		{"first", 6000, time.Date(2026, 5, 12, 14, 10, 0, 0, time.UTC)},
		{"second", 4000, time.Date(2026, 5, 12, 14, 20, 0, 0, time.UTC)},
	} {
		evs := batch(part.tag, part.n, part.base)
		for i := 0; i < len(evs); i += 500 {
			if err := mgr.Flush(ctx, evs[i:i+500]); err != nil {
				t.Fatal(err)
			}
		}
	}
	id := mgr.CurrentSegmentID()
	var a, b, threads int64
	// A background checkpoint holds the segment at one thread (#449).
	for end := time.Now().Add(30 * time.Second); threads != int64(maxThreads) && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		rows, ok, err := mgr.QueryActive(ctx, id, "SELECT (SELECT count(*) FROM a.events), (SELECT count(*) FROM b.events), current_setting('threads')")
		if err != nil || !ok {
			t.Fatalf("file counts: %v %v", ok, err)
		}
		if rows.Next() {
			_ = rows.Scan(&a, &b, &threads)
		}
		_ = rows.Close()
	}
	if a == 0 || b == 0 {
		t.Fatalf("files hold %d and %d rows, want rows in both", a, b)
	}
	if threads != int64(maxThreads) {
		t.Fatalf("segment runs %d threads, want %d", threads, maxThreads)
	}
	return cat, mgr
}

// Count of an open segment gives the same answer through CountActive
// (#241) as through the limited rows it read before, and that answer is
// min(matches, guard) with exact set only below the guard, on one
// reader thread and on four.
func TestCount_OpenSegmentMatchesThePreviousCount(t *testing.T) {
	ctx := context.Background()
	for _, threads := range []int{1, 4} {
		t.Run(fmt.Sprintf("%d threads", threads), func(t *testing.T) {
			cat, mgr := countFixture(t, threads)
			exec := query.NewExecutor(cat, mgr, nil)
			before := query.NewExecutor(cat, queryOnly{mgr}, nil)
			base := query.Request{
				From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
				MaxTimeRange: 24 * time.Hour, Limit: 100,
			}
			for _, tc := range []struct {
				name    string
				search  string
				filter  query.Node
				from    time.Time
				matches int64
			}{
				{"all", "", nil, base.From, 10000},
				{"time", "", nil, time.Date(2026, 5, 12, 14, 20, 0, 0, time.UTC), 4000},
				{"search", "second", nil, base.From, 4000},
				{"attribute", "", query.Leaf{Field: "attributes.tag", Op: query.OpEq, Value: "first", CaseSensitive: true}, base.From, 6000},
				{"none", "third", nil, base.From, 0},
			} {
				req := base
				req.Search, req.Filter, req.From = tc.search, tc.filter, tc.from
				for _, guard := range []int64{1, 3999, 4000, 4001, 6000, 6001, 10001} {
					n, exact, _, _, err := exec.Count(ctx, req, int(guard))
					if err != nil {
						t.Fatalf("%s guard %d: %v", tc.name, guard, err)
					}
					wantN, wantExact := tc.matches, tc.matches < guard
					if !wantExact {
						wantN = guard - 1
					}
					if n != wantN || exact != wantExact {
						t.Errorf("%s guard %d: count %d exact %v, want %d %v", tc.name, guard, n, exact, wantN, wantExact)
					}
					bn, bexact, _, _, err := before.Count(ctx, req, int(guard))
					if err != nil || bn != n || bexact != exact {
						t.Errorf("%s guard %d: the previous count gives %d %v %v, CountActive %d %v", tc.name, guard, bn, bexact, err, n, exact)
					}
				}
			}
		})
	}
}

// Count answers an open segment's CountActive as it answered
// QueryActive: not open counts 0, a reopen still in progress fails the
// count (the unavailable case is TestExecutor_SkipsUnavailableSegment).
func TestCount_OpenSegmentCountFaults(t *testing.T) {
	ctx := context.Background()
	cat, mgr := countFixture(t, 2)
	req := query.Request{
		From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
		MaxTimeRange: 24 * time.Hour, Limit: 100,
	}
	n, _, _, _, err := query.NewExecutor(cat, countFault{next: mgr}, nil).Count(ctx, req, 0)
	if err != nil || n != 0 {
		t.Errorf("count of a segment not open = %d, %v; want 0", n, err)
	}
	_, _, _, _, err = query.NewExecutor(cat, countFault{next: mgr, err: segments.ErrSegmentReopening}, nil).Count(ctx, req, 0)
	if !errors.Is(err, segments.ErrSegmentReopening) {
		t.Errorf("count of a segment still reopening: %v, want ErrSegmentReopening", err)
	}
}

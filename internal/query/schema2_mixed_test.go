package query_test

import (
	"context"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
)

// schema2TwoHours seals evs into the 13:00 and 14:00 segments and
// rewrites the named ones as version 2.
func schema2TwoHours(t *testing.T, evs []ingest.Event, v2 ...string) *query.Executor {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	cut := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	clock := cut.Add(-5 * time.Minute)
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	var early, late []ingest.Event
	for _, ev := range evs {
		if ev.Timestamp.Before(cut) {
			early = append(early, ev)
		} else {
			late = append(late, ev)
		}
	}
	for _, step := range []struct {
		evs  []ingest.Event
		seal time.Time
	}{{early, cut.Add(5 * time.Minute)}, {late, cut.Add(65 * time.Minute)}} {
		if err := mgr.Flush(ctx, step.evs); err != nil {
			t.Fatal(err)
		}
		clock = step.seal
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// The others are version 1 files, as an older build sealed them.
	for _, id := range []string{"202605121300", "202605121400"} {
		if slices.Contains(v2, id) {
			continue
		}
		seg, err := cat.GetSegment(ctx, id)
		if err != nil || seg.State != catalog.StateSealed {
			t.Fatalf("segment %s: state %s, %v", id, seg.State, err)
		}
		if err := schema2test.Version1(ctx, seg.LocalPath.String); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range v2 {
		seg, err := cat.GetSegment(ctx, id)
		if err != nil || seg.State != catalog.StateSealed {
			t.Fatalf("segment %s: state %s, %v", id, seg.State, err)
		}
		if n, err := schema2test.Rewrite(ctx, seg.LocalPath.String, schema2test.Split); err != nil || n == 0 {
			t.Fatalf("rewrite %s: %d split, %v", id, n, err)
		}
	}
	e := query.NewExecutor(cat, mgr, nil)
	t.Cleanup(e.Close)
	return e
}

// #143: one search over version 1 and version 2 segments together
// pages through the same events as over version 1 segments alone, by
// time and by service, whichever of the segments is version 2.
func TestSchema2_MixedSegments(t *testing.T) {
	evs := schema2Events()
	for _, ev := range schema2Events() {
		ev.Timestamp = ev.Timestamp.Add(time.Hour)
		evs = append(evs, ev)
	}
	pages := func(e *query.Executor, q string, sort []query.SortKey) (out []schema2View) {
		t.Helper()
		req := schema2Req(t, q)
		req.To = time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC)
		req.Limit, req.Sort = 3, sort
		for i := 0; i < 20; i++ {
			r, err := e.Run(context.Background(), req)
			if err != nil {
				t.Fatalf("%q: %v", q, err)
			}
			for _, ev := range r.Events {
				out = append(out, schema2ViewOf(ev))
			}
			if r.NextCursor == "" {
				return out
			}
			req.Cursor = r.NextCursor
		}
		t.Fatalf("%q: no last page", q)
		return nil
	}
	want := schema2TwoHours(t, evs)
	if all := pages(want, "", nil); len(all) != len(evs) {
		t.Fatalf("%d events over both hours, want %d", len(all), len(evs))
	}
	for _, hours := range [][]string{{"202605121300"}, {"202605121400"}, {"202605121300", "202605121400"}} {
		got := schema2TwoHours(t, evs, hours...)
		for _, q := range schema2Queries {
			for _, sort := range [][]query.SortKey{nil, {{Field: "service", Order: "asc"}}} {
				if a, b := pages(want, q, sort), pages(got, q, sort); !reflect.DeepEqual(a, b) {
					t.Errorf("version 2 in %v, %q sorted by %v: %d events, want %d", hours, q, sort, len(b), len(a))
				}
			}
		}
	}
}

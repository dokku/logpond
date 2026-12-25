package query_test

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
)

// #143: a data directory written by main before any of #143 (a sealed
// version 1 segment with its manifest, an open segment with its WAL,
// the catalog) is read by the new code: the same events, and every id
// main handed out still resolves, before and after the open segment
// seals.
func TestMainFixture_ReadByNewCode(t *testing.T) {
	ctx := context.Background()
	dataDir, events, err := schema2test.MainFixture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if len(events.Sealed) == 0 || len(events.Open) == 0 {
		t.Fatalf("fixture events: %d sealed, %d open", len(events.Sealed), len(events.Open))
	}
	cat, err := catalog.Open(ctx, filepath.Join(dataDir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	if applied, err := cat.AppliedMigrations(ctx); err != nil || !slices.Contains(applied, 15) {
		t.Fatalf("migrations %v, %v", applied, err)
	}
	clock := time.Date(2026, 5, 12, 12, 30, 0, 0, time.UTC)
	set := promote.NewSet([]promote.Field{{Name: "attributes.user", Type: promote.TypeString}})
	mgr, err := segments.New(segments.Options{
		DataDir: dataDir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }, Promoted: set,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, mgr, nil)
	exec.SetPromoted(set)
	t.Cleanup(exec.Close)

	sealed, err := cat.GetSegment(ctx, "202605121100")
	if err != nil || sealed.State != catalog.StateSealed || sealed.Schema() != 1 {
		t.Fatalf("sealed segment: %+v, %v", sealed, err)
	}
	m, err := segments.ReadManifestFile(segments.LocalFilesBeside(sealed.LocalPath.String, sealed.ID).Manifest)
	if err != nil || m.Schema() != 1 || m.RowCount != int64(len(events.Sealed)) {
		t.Fatalf("manifest: %+v, %v", m, err)
	}

	view := func(ev query.ResultEvent) schema2test.FixtureEvent {
		return schema2test.FixtureEvent{Timestamp: ev.Timestamp, Service: ev.Service.String, Level: ev.Level.String, Message: ev.Message.String,
			Host: ev.Host.String, Source: ev.Source, Attributes: ev.Attributes, Raw: ev.Raw}
	}
	check := func(label string, hour int, want []schema2test.FixtureEvent) {
		t.Helper()
		resp, err := exec.Run(ctx, query.Request{
			From: time.Date(2026, 5, 12, hour, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, hour+1, 0, 0, 0, time.UTC),
			Limit: 100, MaxTimeRange: 24 * time.Hour, Sort: []query.SortKey{{Field: "timestamp", Order: "asc"}},
		})
		if err != nil || len(resp.Events) != len(want) {
			t.Fatalf("%s: %d events, want %d: %v", label, len(resp.Events), len(want), err)
		}
		for i, w := range want {
			pageID, tailID := w.PageID, w.TailID
			w.PageID, w.TailID = "", ""
			if got := view(resp.Events[i]); got != w {
				t.Errorf("%s row %d: got %+v, want %+v", label, i, got, w)
			}
			for kind, id := range map[string]string{"page": pageID, "tail": tailID} {
				res, err := exec.Event(ctx, id)
				if err != nil {
					t.Errorf("%s row %d: %s id from main: %v", label, i, kind, err)
					continue
				}
				if got := view(res.Event); got != w {
					t.Errorf("%s row %d: %s id from main names %+v", label, i, kind, got)
				}
			}
		}
		// Free text reads message and raw on these version 1 rows.
		req := query.Request{From: time.Date(2026, 5, 12, hour, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, hour+1, 0, 0, 0, time.UTC),
			MaxTimeRange: 24 * time.Hour, Search: `"msg\":\"timeout"`}
		if n, _, _, _, err := exec.Count(ctx, req, 0); err != nil || n != 1 {
			t.Errorf("%s: free text across the message's edge: %d, %v", label, n, err)
		}
	}
	check("sealed", 11, events.Sealed)
	check("open", 12, events.Open)

	clock = time.Date(2026, 5, 12, 13, 5, 0, 0, time.UTC)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if seg, err := cat.GetSegment(ctx, "202605121200"); err != nil || seg.State != catalog.StateSealed {
		t.Fatalf("open segment after the seal: %+v, %v", seg, err)
	}
	check("open, sealed by the new code", 12, events.Open)
}

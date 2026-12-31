package query_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// closed443 is a manager whose hour id cannot be opened, with the bounds
// of its window alone.
type closed443 struct {
	*segments.Manager
	id     string
	lo, hi time.Time
}

var errClosed443 = diskspace.NeedsMemoryError{Advice: "raise memory_limits.duckdb above 128MB"}

func (c closed443) QueryActive(context.Context, string, string, ...any) (*sql.Rows, bool, error) {
	return nil, true, errClosed443
}
func (c closed443) CountActive(context.Context, string, string, ...any) (int64, bool, error) {
	return 0, true, errClosed443
}
func (c closed443) ActiveBounds(string) (time.Time, time.Time, bool) { return c.lo, c.hi, true }
func (c closed443) UnavailableIDs() []string                         { return []string{c.id} }
func (c closed443) Unopened() []segments.UnopenedSegment {
	return []segments.UnopenedSegment{{ID: c.id, GivenBytes: 128e6}}
}

// #443: an event whose id names an hour that cannot be opened is not
// "gone", also when the event's time is outside the hour's window, and a
// search over that time names the hour once its bounds take late events
// in.
func TestEvent443_InAnHourThatNeedsMemory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB", Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	late := now.Add(-48 * time.Hour)
	if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: late, Source: "s", Message: "late", Rest: "late"}}); err != nil {
		t.Fatal(err)
	}
	req := query.Request{From: late.Add(-time.Minute), To: late.Add(time.Minute), Limit: 10}
	res, err := query.NewExecutor(cat, mgr, nil).Run(ctx, req)
	if err != nil || len(res.Events) != 1 {
		t.Fatalf("%d events, %v", len(res.Events), err)
	}
	hour := now.Truncate(time.Hour)
	src := closed443{mgr, "202605121300", hour, hour.Add(time.Hour)}
	_, err = query.NewExecutor(cat, src, nil).Event(ctx, res.Events[0].ID)
	if !errors.Is(err, diskspace.ErrNeedsMemory) {
		t.Errorf("Event = %v, want that its hour needs more memory", err)
	}
	src.lo = time.Time{} // as the manager gives it after a start
	if out, err := query.NewExecutor(cat, src, nil).Run(ctx, req); err != nil || len(out.Unavailable) != 1 {
		t.Errorf("a search of the late event's time names %v, %v; want the hour", out.Unavailable, err)
	}
}

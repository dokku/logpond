package ui

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
)

// #435: the banner of a segment that holds events of far-off years offers
// the searched range, not every segment up to those events.
func TestRehydrateBanner435_StaysInRange(t *testing.T) {
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	from := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	if err := cat.InsertSegment(ctx, catalog.Segment{
		ID: "202605121000", State: catalog.StateArchived, SizeBytes: 1, ArchiveRef: sql.NullString{String: "ref", Valid: true},
		TimeStart: time.Time{}, TimeEnd: time.Date(12000, 1, 1, 0, 0, 0, 0, time.UTC), WindowStart: from, WindowEnd: from.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	s := &Server{catalog: cat, archiveBackend: rehydrate39Backend{caps: archive.Capabilities{Name: "s3", Retrieve: true}}}
	b := s.rehydrateBanner(ctx, from, from.Add(time.Hour))
	if b == nil || b.From != "2026-05-12T10:00:00Z" || b.To != "2026-05-12T11:00:00Z" {
		t.Fatalf("banner %+v", b)
	}
}

// A segment with one event gives a range a rehydrate accepts, and the
// label of a range within a minute names that minute.
func TestRehydrateBanner435_LoneEvent(t *testing.T) {
	now := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		at              time.Time
		from, to, label string
	}{
		{time.Date(2026, 5, 12, 10, 59, 59, 0, time.UTC), "2026-05-12T10:59:59Z", "2026-05-12T10:59:59.000001Z", "May 12 10:59 UTC"},
		{catalog.MaxSegmentTime, "9999-12-31T23:59:59.999998Z", "9999-12-31T23:59:59.999999Z", "Dec 31 23:59, 9999 UTC"},
		{catalog.MinSegmentTime, "0000-01-01T00:00:00Z", "0000-01-01T00:00:00.000001Z", "Jan 1 00:00, 0 UTC"},
	} {
		b := buildRehydrateBanner([]catalog.Segment{{ID: "a", TimeStart: c.at, TimeEnd: c.at}}, true, nil, "", now)
		if b.From != c.from || b.To != c.to || b.Span != c.label {
			t.Errorf("%s: %s to %s, %q", c.at, b.From, b.To, b.Span)
		}
	}
}

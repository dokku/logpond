package query_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// unavailableSource answers one id as unavailable while the disk is
// full, and another with a plain error when fail is set.
type unavailableSource struct {
	next        *segments.Manager
	unavailable string
	fail        string
}

func (u *unavailableSource) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	switch id {
	case u.unavailable:
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, diskspace.ErrSegmentUnavailable)
	case u.fail:
		return nil, true, errors.New("boom")
	}
	return u.next.QueryActive(ctx, id, sqlText, args...)
}

// CountActive injects the same faults, so counts take the path they
// take in production (#241).
func (u *unavailableSource) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	switch id {
	case u.unavailable:
		return 0, true, fmt.Errorf("querying active segment %s: %w", id, diskspace.ErrSegmentUnavailable)
	case u.fail:
		return 0, true, errors.New("boom")
	}
	return u.next.CountActive(ctx, id, sqlText, args...)
}

// QueryActiveUnordered injects the same faults, so facets take the path
// they take in production (#240).
func (u *unavailableSource) QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error) {
	switch id {
	case u.unavailable:
		return true, fmt.Errorf("querying active segment %s: %w", id, diskspace.ErrSegmentUnavailable)
	case u.fail:
		return true, errors.New("boom")
	}
	return u.next.QueryActiveUnordered(ctx, id, scan, sqlText, args...)
}

func (u *unavailableSource) UnavailableIDs() []string { return []string{u.unavailable} }

// #144: search, histogram and count skip an open segment that cannot be
// read while the disk is full and report it; any other error still
// fails the query; an export skips one that was unavailable when it
// started and fails on one that becomes unavailable.
func TestExecutor_SkipsUnavailableSegment(t *testing.T) {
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
	for _, ts := range []time.Time{time.Date(2026, 5, 12, 13, 10, 0, 0, time.UTC), time.Date(2026, 5, 12, 14, 10, 0, 0, time.UTC)} {
		now = ts.Add(20 * time.Minute)
		if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: ts, Source: "default", Attributes: map[string]any{}, Rest: ts.Format(time.Kitchen)}}); err != nil {
			t.Fatal(err)
		}
	}
	src := &unavailableSource{next: mgr, unavailable: "202605121300"}
	exec := query.NewExecutor(cat, src, nil)
	req := query.Request{From: time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC), MaxTimeRange: 24 * time.Hour, Limit: 100}

	resp, err := exec.Run(ctx, req)
	if err != nil || len(resp.Events) != 1 || fmt.Sprint(resp.Unavailable) != "[202605121300]" {
		t.Fatalf("search: %d events, unavailable %v, err %v", len(resp.Events), resp.Unavailable, err)
	}
	h, err := exec.Histogram(ctx, req)
	if err != nil || h.Total != 1 || fmt.Sprint(h.Unavailable) != "[202605121300]" {
		t.Fatalf("histogram: total %d, unavailable %v, err %v", h.Total, h.Unavailable, err)
	}
	cctx, un := query.WithUnavailable(ctx)
	n, _, _, _, err := exec.Count(cctx, req, 1000)
	if err != nil || n != 1 || fmt.Sprint(un.IDs()) != "[202605121300]" {
		t.Fatalf("count: %d, unavailable %v, err %v", n, un.IDs(), err)
	}

	got := 0
	if _, err := exec.Stream(query.WithExportUnavailable(ctx, exec.UnavailableNow()), req, query.StreamAll, func(query.ResultEvent) error { got++; return nil }); err != nil || got != 1 {
		t.Fatalf("export with the segment unavailable from the start: %d events, %v", got, err)
	}
	if _, err := exec.Stream(query.WithExportUnavailable(ctx, nil), req, query.StreamAll, func(query.ResultEvent) error { return nil }); !errors.Is(err, diskspace.ErrSegmentUnavailable) {
		t.Fatalf("export with the segment becoming unavailable: %v", err)
	}

	src.unavailable, src.fail = "", "202605121300"
	if _, err := exec.Run(ctx, req); err == nil {
		t.Fatal("another QueryActive error did not fail the search")
	}
}

package catalog

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

// insertRehydrated adds a rehydrated segment whose evict_after was
// written by MarkSegmentRehydrated, as the rehydrate jobs write it.
func insertRehydrated(t *testing.T, cat *Catalog, id string, evict *time.Time) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	if err := cat.InsertSegment(ctx, Segment{
		ID: id, State: StateArchived, TimeStart: now.Add(-time.Hour), TimeEnd: now,
		RowCount: 1, SizeBytes: 1, CreatedAt: now,
		S3URL: sql.NullString{String: "s3://b/" + id, Valid: true},
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := cat.MarkSegmentRehydrated(ctx, id, RehydrateUpdate{LocalPath: "/r/" + id, EvictAfter: evict}); err != nil {
		t.Fatalf("mark: %v", err)
	}
}

func evictOf(t *testing.T, cat *Catalog, id string) *time.Time {
	t.Helper()
	seg, err := cat.GetSegment(context.Background(), id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !seg.EvictAfter.Valid {
		return nil
	}
	v := seg.EvictAfter.Time
	return &v
}

func TestCompareAndSetEvictAfter_MatchesFirstTryWithNanoseconds(t *testing.T) {
	cat := openTestCatalog(t)
	// A value with nanoseconds, as time.Now() gives, must round-trip.
	evict := time.Date(2026, 12, 16, 9, 12, 3, 123456789, time.UTC)
	insertRehydrated(t, cat, "a", &evict)
	read := evictOf(t, cat, "a")
	next := read.Add(24 * time.Hour)
	ok, err := cat.CompareAndSetEvictAfter(context.Background(), "a", read, &next)
	if err != nil || !ok {
		t.Fatalf("cas = %v, %v; want true", ok, err)
	}
	if got := evictOf(t, cat, "a"); got == nil || !got.Equal(next) {
		t.Fatalf("evict_after = %v, want %v", got, next)
	}
}

func TestCompareAndSetEvictAfter_NullAndLostRace(t *testing.T) {
	cat := openTestCatalog(t)
	insertRehydrated(t, cat, "p", nil)
	next := time.Now().UTC().Add(time.Hour)
	ok, err := cat.CompareAndSetEvictAfter(context.Background(), "p", nil, &next)
	if err != nil || !ok {
		t.Fatalf("NULL should match NULL: %v, %v", ok, err)
	}
	// The value changed since "before" was read: no match.
	stale := next.Add(-time.Minute)
	ok, err = cat.CompareAndSetEvictAfter(context.Background(), "p", &stale, nil)
	if err != nil || ok {
		t.Fatalf("stale before should lose: %v, %v", ok, err)
	}
	// Not rehydrated: no match.
	if err := cat.ClearLocalFile(context.Background(), "p", StateArchived); err != nil {
		t.Fatal(err)
	}
	ok, _ = cat.CompareAndSetEvictAfter(context.Background(), "p", nil, &next)
	if ok {
		t.Fatalf("archived row must not match")
	}
}

func TestClaimExpiredRehydrated(t *testing.T) {
	ctx := context.Background()
	cat := openTestCatalog(t)
	// Sub-second value, and one later the same day: the claim compares
	// the exact value read, not time ordering.
	past := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond).Add(987 * time.Nanosecond)
	insertRehydrated(t, cat, "x", &past)
	read := evictOf(t, cat, "x")

	if ok, _ := cat.ClaimExpiredRehydrated(ctx, "x", nil, StateArchived); ok {
		t.Fatal("nil read must not claim")
	}
	later := read.Add(3 * time.Hour)
	if ok, _ := cat.ClaimExpiredRehydrated(ctx, "x", &later, StateArchived); ok {
		t.Fatal("a different value must not claim")
	}
	// An Extend between the sweep's read and its claim wins.
	ext := read.Add(7 * 24 * time.Hour)
	if ok, err := cat.CompareAndSetEvictAfter(ctx, "x", read, &ext); err != nil || !ok {
		t.Fatalf("extend: %v %v", ok, err)
	}
	if ok, _ := cat.ClaimExpiredRehydrated(ctx, "x", read, StateArchived); ok {
		t.Fatal("claim after an extend must not match")
	}
	cur := evictOf(t, cat, "x")
	ok, err := cat.ClaimExpiredRehydrated(ctx, "x", cur, StateArchived)
	if err != nil || !ok {
		t.Fatalf("claim on the current value: %v %v", ok, err)
	}
	seg, _ := cat.GetSegment(ctx, "x")
	if seg.State != StateArchived || seg.LocalPath.Valid || seg.EvictAfter.Valid {
		t.Fatalf("after claim: %+v", seg)
	}
	// Not rehydrated any more: no second claim.
	if ok, _ := cat.ClaimExpiredRehydrated(ctx, "x", cur, StateArchived); ok {
		t.Fatal("claimed twice")
	}
}

func TestMarkSegmentRehydratedIfNot_AndRestore(t *testing.T) {
	ctx := context.Background()
	cat := openTestCatalog(t)
	now := time.Now().UTC()
	_ = cat.InsertSegment(ctx, Segment{ID: "m", State: StateArchived, TimeStart: now, TimeEnd: now.Add(time.Hour), CreatedAt: now})
	ev := now.Add(time.Hour)
	ok, err := cat.MarkSegmentRehydratedIfNot(ctx, "m", RehydrateUpdate{LocalPath: "/r/m", EvictAfter: &ev})
	if err != nil || !ok {
		t.Fatalf("first mark: %v %v", ok, err)
	}
	ok, err = cat.MarkSegmentRehydratedIfNot(ctx, "m", RehydrateUpdate{LocalPath: "/other", EvictAfter: nil})
	if err != nil || ok {
		t.Fatalf("second mark must not match: %v %v", ok, err)
	}
	if got := evictOf(t, cat, "m"); got == nil {
		t.Fatal("second mark un-pinned or changed the limit")
	}
	ok, err = cat.RestoreRehydratedFile(ctx, "m", RehydrateUpdate{LocalPath: "/r/m2", ParquetSHA256: "abc", EvictAfter: nil})
	if err != nil || !ok {
		t.Fatalf("restore: %v %v", ok, err)
	}
	seg, _ := cat.GetSegment(ctx, "m")
	if seg.LocalPath.String != "/r/m2" || !seg.EvictAfter.Valid || seg.ParquetSHA256.String != "abc" {
		t.Fatalf("restore changed the wrong fields: %+v", seg)
	}
	_ = cat.ClearLocalFile(ctx, "m", StateArchived)
	if ok, _ := cat.RestoreRehydratedFile(ctx, "m", RehydrateUpdate{LocalPath: "/x"}); ok {
		t.Fatal("restore must only match a rehydrated row")
	}
}

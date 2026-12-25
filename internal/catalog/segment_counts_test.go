package catalog

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func lv(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

func TestSegmentCounts_RoundTrip(t *testing.T) {
	groups := []MinuteCount{
		{Minute: 29_626_620, Level: lv("info"), Count: 10},
		{Minute: 29_626_620, Level: sql.NullString{}, Count: 2},
		{Minute: 29_626_625, Level: lv("error"), Count: 3},
		{Minute: 29_626_620, Level: lv("info"), Count: 5}, // merged with the first
		{Minute: -3, Level: lv(""), Count: 1},
	}
	sc := NewSegmentCounts(groups)
	if sc.Totals || len(sc.Levels) != 4 || sc.Total() != 21 {
		t.Fatalf("built %+v", sc)
	}
	got, err := DecodeSegmentCounts(sc.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Levels, sc.Levels) || !reflect.DeepEqual(got.Entries, sc.Entries) {
		t.Fatalf("round trip:\n got %+v\nwant %+v", got, sc)
	}
	for _, bad := range [][]byte{nil, {2, 0}, sc.Encode()[:len(sc.Encode())-1], append(sc.Encode(), 0)} {
		if _, err := DecodeSegmentCounts(bad); err == nil {
			t.Fatalf("decoded corrupt %v", bad)
		}
	}
}

func TestSegmentCounts_TotalsOverCap(t *testing.T) {
	var groups []MinuteCount
	for i := 0; i <= MaxCountLevels; i++ {
		groups = append(groups, MinuteCount{Minute: int64(i % 3), Level: lv(fmt.Sprintf("l%d", i)), Count: 1})
	}
	sc := NewSegmentCounts(groups)
	if !sc.Totals || len(sc.Levels) != 0 || len(sc.Entries) != 3 || sc.Total() != MaxCountLevels+1 {
		t.Fatalf("built %+v", sc)
	}
	got, err := DecodeSegmentCounts(sc.Encode())
	if err != nil || !got.Totals || !reflect.DeepEqual(got.Entries, sc.Entries) {
		t.Fatalf("round trip %+v %v", got, err)
	}
}

func countsCatalog(t *testing.T) (*Catalog, context.Context) {
	t.Helper()
	ctx := context.Background()
	c, err := Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, ctx
}

var countsStart = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)

func sealedWithCounts(t *testing.T, c *Catalog, ctx context.Context, id string) SealedSegmentUpdate {
	t.Helper()
	if err := c.InsertSegment(ctx, Segment{ID: id, State: StateActive, TimeStart: countsStart, TimeEnd: countsStart.Add(time.Hour), CreatedAt: countsStart}); err != nil {
		t.Fatal(err)
	}
	sc := NewSegmentCounts([]MinuteCount{{Minute: 1, Level: lv("info"), Count: 2}, {Minute: 2, Level: lv("warn"), Count: 1}})
	return SealedSegmentUpdate{RowCount: 3, SizeBytes: 10, LocalPath: "/x/" + id + ".parquet", ParquetSHA256: "ABC", TimeStart: countsStart, TimeEnd: countsStart.Add(time.Hour), Counts: &sc}
}

func TestMarkSegmentSealed_StoresCounts(t *testing.T) {
	c, ctx := countsCatalog(t)
	u := sealedWithCounts(t, c, ctx, "202605121400")
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); err != nil {
		t.Fatal(err)
	}
	seg, err := c.GetSegment(ctx, "202605121400")
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.SegmentCountsFor(ctx, []string{"202605121400", "nope"})
	if err != nil || len(got) != 1 {
		t.Fatalf("counts %v %v", got, err)
	}
	sc := got["202605121400"]
	if !sc.ValidFor(seg) || sc.Total() != 3 {
		t.Fatalf("stored counts %+v not valid for %+v", sc, seg)
	}
	// Hash compared without case; row count and state must match.
	seg.ParquetSHA256.String = "abc"
	if !sc.ValidFor(seg) {
		t.Fatal("hash case should not matter")
	}
	for name, mod := range map[string]func(s *Segment){
		"sha":    func(s *Segment) { s.ParquetSHA256.String = "def" },
		"rows":   func(s *Segment) { s.RowCount = 4 },
		"lost":   func(s *Segment) { s.State = StateLost },
		"active": func(s *Segment) { s.State = StateActive },
		"nofile": func(s *Segment) { s.LocalPath = sql.NullString{} },
	} {
		s := seg
		mod(&s)
		if sc.ValidFor(s) {
			t.Fatalf("%s: counts still valid", name)
		}
	}
	// Deleting the segment deletes its counts.
	if err := c.DeleteSegment(ctx, "202605121400"); err != nil {
		t.Fatal(err)
	}
	if got, _ := c.SegmentCountsFor(ctx, []string{"202605121400"}); len(got) != 0 {
		t.Fatalf("counts outlived their segment: %v", got)
	}
}

func TestMarkSegmentSealed_CountsInsertFailsStillSeals(t *testing.T) {
	c, ctx := countsCatalog(t)
	u := sealedWithCounts(t, c, ctx, "202605121400")
	sealCountsHook = func() error { return errors.New("boom") }
	t.Cleanup(func() { sealCountsHook = nil })
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); err != nil {
		t.Fatalf("seal failed with the counts: %v", err)
	}
	seg, _ := c.GetSegment(ctx, "202605121400")
	if seg.State != StateSealed {
		t.Fatalf("state %s", seg.State)
	}
	if got, _ := c.SegmentCountsFor(ctx, []string{"202605121400"}); len(got) != 0 {
		t.Fatalf("counts stored: %v", got)
	}
	// A row that is not active is refused as before, counts or not.
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); !errors.Is(err, ErrNotActive) {
		t.Fatalf("second seal: %v", err)
	}
}

func TestMarkSegmentSealed_CountsNotAddingUpAreSkipped(t *testing.T) {
	c, ctx := countsCatalog(t)
	u := sealedWithCounts(t, c, ctx, "202605121400")
	u.RowCount = 4
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); err != nil {
		t.Fatal(err)
	}
	if got, _ := c.SegmentCountsFor(ctx, []string{"202605121400"}); len(got) != 0 {
		t.Fatalf("counts that do not add up stored: %v", got)
	}
}

func TestStoreSegmentCounts_Guard(t *testing.T) {
	c, ctx := countsCatalog(t)
	u := sealedWithCounts(t, c, ctx, "202605121400")
	u.Counts = nil
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); err != nil {
		t.Fatal(err)
	}
	sc := NewSegmentCounts([]MinuteCount{{Minute: 1, Level: lv("info"), Count: 3}})
	sc.SHA, sc.Rows = "abc", 3
	for name, bad := range map[string]func(s SegmentCounts) SegmentCounts{
		"sha":   func(s SegmentCounts) SegmentCounts { s.SHA = "def"; return s },
		"rows":  func(s SegmentCounts) SegmentCounts { s.Rows = 4; return s },
		"total": func(s SegmentCounts) SegmentCounts { s.Entries = nil; return s },
	} {
		if ok, err := c.StoreSegmentCounts(ctx, "202605121400", bad(sc)); ok || err != nil {
			t.Fatalf("%s: stored=%v err=%v", name, ok, err)
		}
	}
	if ok, err := c.StoreSegmentCounts(ctx, "202605121400", sc); !ok || err != nil {
		t.Fatalf("store: %v %v", ok, err)
	}
	// A segment that turned lost (or lost its file) refuses a fill.
	if err := c.ClearLocalFile(ctx, "202605121400", StateLost); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB().ExecContext(ctx, `DELETE FROM segment_counts`); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.StoreSegmentCounts(ctx, "202605121400", sc); ok || err != nil {
		t.Fatalf("stored for a lost segment: %v %v", ok, err)
	}
}

func TestPruneSegmentCounts(t *testing.T) {
	c, ctx := countsCatalog(t)
	for _, id := range []string{"202605121400", "202605121500", "202605121600", "202605121700", "202605121800"} {
		u := sealedWithCounts(t, c, ctx, id)
		if err := c.MarkSegmentSealed(ctx, id, u); err != nil {
			t.Fatal(err)
		}
	}
	// A row count corrected after the seal no longer matches its counts.
	if _, err := c.DB().ExecContext(ctx, `UPDATE segments SET row_count = 4 WHERE id = '202605121800'`); err != nil {
		t.Fatal(err)
	}
	if err := c.UpdateSegmentState(ctx, "202605121500", StateLost); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB().ExecContext(ctx, `UPDATE segments SET parquet_sha256 = 'other' WHERE id = '202605121600'`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB().ExecContext(ctx, `UPDATE segments SET parquet_sha256 = 'abc' WHERE id = '202605121700'`); err != nil {
		t.Fatal(err)
	}
	n, err := c.PruneSegmentCounts(ctx)
	if err != nil || n != 3 {
		t.Fatalf("pruned %d %v, want 3", n, err)
	}
	got, _ := c.SegmentCountsFor(ctx, []string{"202605121400", "202605121500", "202605121600", "202605121700", "202605121800"})
	if len(got) != 2 || got["202605121400"].Rows != 3 || got["202605121700"].Rows != 3 {
		t.Fatalf("left %v", got)
	}
}

// An older Logpond (migrations up to v9) opens a catalog with v10
// applied, and its deletes still remove the counts.
func TestSegmentCounts_Downgrade(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.db")
	c, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	u := sealedWithCounts(t, c, ctx, "202605121400")
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	core := CoreMigrations()
	old, err := Open(ctx, path, migrationsBefore(core, 10))
	if err != nil {
		t.Fatalf("v9 Logpond on a v10 catalog: %v", err)
	}
	defer old.Close()
	if err := old.DeleteSegment(ctx, "202605121400"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := old.DB().QueryRowContext(ctx, `SELECT count(*) FROM segment_counts`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("counts left after delete: %d %v", n, err)
	}
}

// A catalog an older Logpond (migrations up to v9) wrote gains the
// table when this release opens it, and seals then store counts.
func TestSegmentCounts_UpgradeInPlace(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.db")
	core := CoreMigrations()
	old, err := Open(ctx, path, migrationsBefore(core, 10))
	if err != nil {
		t.Fatal(err)
	}
	// The row is written with an older Logpond's column list: the
	// current insert names columns later migrations add (#143).
	if _, err := old.DB().ExecContext(ctx, `INSERT INTO segments(id, state, time_start, time_end, row_count, size_bytes, created_at, window_start, window_end)
        VALUES(?, ?, ?, ?, 0, 0, ?, ?, ?)`, "202605121300", StateActive, countsStart, countsStart.Add(time.Hour), countsStart, countsStart, countsStart.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := old.DB().QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE name = 'segment_counts'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("v9 catalog has the table: %d %v", n, err)
	}
	_ = old.Close()
	c, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("upgrading a v9 catalog: %v", err)
	}
	defer c.Close()
	u := sealedWithCounts(t, c, ctx, "202605121400")
	if err := c.MarkSegmentSealed(ctx, "202605121400", u); err != nil {
		t.Fatal(err)
	}
	got, err := c.SegmentCountsFor(ctx, []string{"202605121300", "202605121400"})
	if err != nil || len(got) != 1 || got["202605121400"].Total() != 3 {
		t.Fatalf("counts after the upgrade %v %v", got, err)
	}
}

// The builder keeps per-minute totals once a segment has more than
// MaxCountLevels levels, with the same result as building from every
// group at once.
func TestCountsBuilder_CapsLevels(t *testing.T) {
	var b CountsBuilder
	var groups []MinuteCount
	for i := 0; i < MaxCountLevels+10; i++ {
		g := MinuteCount{Minute: int64(i % 3), Level: lv(fmt.Sprintf("l%03d", i)), Count: int64(i + 1)}
		groups = append(groups, g)
		b.Add(g)
	}
	got, want := b.Counts(), NewSegmentCounts(groups)
	if !got.Totals || len(got.Levels) != 0 || got.Total() != want.Total() || len(got.Entries) != 3 {
		t.Fatalf("builder %+v", got)
	}
	for i := range got.Entries {
		if got.Entries[i] != want.Entries[i] {
			t.Fatalf("entry %d: %+v, want %+v", i, got.Entries[i], want.Entries[i])
		}
	}
	if b.groups != nil || b.seen != nil {
		t.Fatal("the builder kept its groups past the cap")
	}
}

// A blob claiming more entries than its bytes can hold is refused
// before anything is allocated for them.
func TestDecodeSegmentCounts_ClaimedEntriesPastLength(t *testing.T) {
	sc := NewSegmentCounts([]MinuteCount{{Minute: 1, Level: lv("info"), Count: 2}})
	b := sc.Encode()
	if _, err := DecodeSegmentCounts(b); err != nil {
		t.Fatal(err)
	}
	// The entry count is the varint before the last entry's 3 bytes
	// (minute delta, level, count); claim 2^20 entries instead.
	head := b[:len(b)-4]
	claim := binary.AppendUvarint(nil, 1<<20)
	bad := append(append(append([]byte{}, head...), claim...), b[len(b)-3:]...)
	if _, err := DecodeSegmentCounts(bad); err == nil {
		t.Fatal("decoded a blob claiming more entries than it holds")
	}
}

// migrationsBefore returns the migrations older than version v.
func migrationsBefore(all []Migration, v int) []Migration {
	var out []Migration
	for _, m := range all {
		if m.Version < v {
			out = append(out, m)
		}
	}
	return out
}

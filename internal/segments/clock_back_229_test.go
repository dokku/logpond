package segments_test

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// #229: the clock goes back into a window that is already sealed. The
// window's events must not be lost, hidden, or written over the
// window's sealed Parquet.

func ev229(ts time.Time, raw string) ingest.Event {
	return ingest.Event{Timestamp: ts, Source: "default", Level: "info", Attributes: map[string]any{}, Rest: raw}
}

// searchAll returns every raw line search finds in [from, to].
func searchAll(t *testing.T, exec *query.Executor, from, to time.Time) ([]string, error) {
	t.Helper()
	resp, err := exec.Run(context.Background(), query.Request{From: from, To: to, Limit: 1000, MaxTimeRange: 24 * time.Hour})
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range resp.Events {
		out = append(out, e.Raw)
	}
	sort.Strings(out)
	return out, nil
}

func TestClockBack_IntoSealedWindow(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	exec := query.NewExecutor(cat, mgr, nil)
	w13 := "202605121300"
	sealedPath := filepath.Join(dir, "segments", "sealed", "segment-"+w13+".parquet")

	// 13:00 window: two events, then sealed at 14:30.
	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(13, 30, 0), "a-0"), ev229(at(13, 31, 0), "a-1")}); err != nil {
		t.Fatal(err)
	}
	clock.Set(at(14, 30, 0))
	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(14, 30, 0), "b-0")}); err != nil {
		t.Fatal(err)
	}
	if sealed, err := mgr.SealOnce(ctx); err != nil || len(sealed) != 1 || sealed[0] != w13 {
		t.Fatalf("first seal: %v %v", sealed, err)
	}
	row, _ := cat.GetSegment(ctx, w13)
	origHash := row.ParquetSHA256.String
	t.Logf("before the jump: row %s state=%s rows=%d hash=%s", w13, row.State, row.RowCount, origHash[:12])

	// The clock goes back to 13:40, inside the sealed window.
	clock.Set(at(13, 40, 0))
	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(13, 40, 0), "c-0")}); err != nil {
		t.Errorf("flush after the jump: %v", err)
	}
	t.Logf("after the jump: current id %s, active files %v", mgr.CurrentSegmentID(), activeNames(t, dir))
	row, _ = cat.GetSegment(ctx, w13)
	t.Logf("after the jump: row %s state=%s", w13, row.State)
	if _, err := os.Stat(filepath.Join(dir, "segments", "active", w13+".duckdb")); err == nil {
		t.Errorf("an active file for %s was opened next to its %s row", w13, row.State)
	}
	lid := w13 + "-late-1"
	if lrow, err := cat.GetSegment(ctx, lid); err != nil || lrow.State != catalog.StateActive {
		t.Errorf("late segment %s: row %+v err=%v, want active", lid, lrow.State, err)
	}
	got, err := searchAll(t, exec, at(13, 0, 0), at(14, 59, 0))
	t.Logf("search while open: %v err=%v", got, err)
	if want := []string{"a-0", "a-1", "b-0", "c-0"}; !equalStrings(got, want) {
		t.Errorf("search while the reopened window is open = %v, want %v", got, want)
	}

	// The clock moves past 15:00 + grace: both windows seal.
	clock.Set(at(15, 1, 0))
	sealed, err := mgr.SealOnce(ctx)
	t.Logf("second seal pass: sealed=%v err=%v", sealed, err)
	if err != nil {
		t.Errorf("seal pass after the jump: %v", err)
	}
	row, rerr := cat.GetSegment(ctx, w13)
	t.Logf("after the second seal: row %s state=%s rows=%d hash-changed=%v err=%v", w13, row.State, row.RowCount, row.ParquetSHA256.String != origHash, rerr)
	if _, err := os.Stat(sealedPath); err != nil {
		t.Errorf("the window's original Parquet is gone after the reopened window's seal: %v", err)
	} else if p := parquetRows(t, sealedPath); len(p) != 2 {
		t.Errorf("the window's Parquet holds %d rows, want its original 2", len(p))
	}
	if row.State != catalog.StateSealed || row.ParquetSHA256.String != origHash {
		t.Errorf("the window's row changed: state=%s hash-changed=%v", row.State, row.ParquetSHA256.String != origHash)
	}
	late := parquetRows(t, latePath(dir, lid))
	if attrs, ok := late["c-0"]; !ok || len(late) != 1 || !strings.Contains(attrs, `"logpond_late":true`) || !strings.Contains(attrs, w13) {
		t.Errorf("late Parquet %s holds %v, want c-0 marked late for %s", lid, late, w13)
	}
	if lrow, err := cat.GetSegment(ctx, lid); err != nil || lrow.State != catalog.StateSealed {
		t.Errorf("late segment %s after its seal: %s err=%v, want sealed", lid, lrow.State, err)
	}
	got, err = searchAll(t, exec, at(13, 0, 0), at(14, 59, 0))
	t.Logf("search after the second seal: %v err=%v", got, err)
	if want := []string{"a-0", "a-1", "b-0", "c-0"}; !equalStrings(got, want) {
		t.Errorf("search after the seal = %v, want %v", got, want)
	}

	// A restart then reconciles the files with the catalog.
	mgr2 := restart(t, mgr, cat, dir, clock)
	rec, err := segments.RecoverAll(ctx, mgr2)
	t.Logf("restart: recover=%+v err=%v", rec, err)
	row, _ = cat.GetSegment(ctx, w13)
	t.Logf("after restart: row %s state=%s", w13, row.State)
	if row.State == catalog.StateLost {
		t.Errorf("row %s was marked lost after the restart", w13)
	}
	exec2 := query.NewExecutor(cat, mgr2, nil)
	got, err = searchAll(t, exec2, at(13, 0, 0), at(14, 59, 0))
	t.Logf("search after restart: %v err=%v", got, err)
	if want := []string{"a-0", "a-1", "b-0", "c-0"}; !equalStrings(got, want) {
		t.Errorf("search after restart = %v, want %v", got, want)
	}
}

// The window's row is archived (its Parquet only in the archive) when the
// clock goes back into it.
func TestClockBack_IntoArchivedWindow(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	w13 := "202605121300"
	sealedPath := filepath.Join(dir, "segments", "sealed", "segment-"+w13+".parquet")

	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(13, 30, 0), "a-0")}); err != nil {
		t.Fatal(err)
	}
	clock.Set(at(14, 30, 0))
	if sealed, err := mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("first seal: %v %v", sealed, err)
	}
	// Archive it: the row turns archived and the local copy goes.
	if err := cat.UpdateSegmentState(ctx, w13, catalog.StateArchived); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(sealedPath); err != nil {
		t.Fatal(err)
	}

	clock.Set(at(13, 40, 0))
	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(13, 40, 0), "c-0")}); err != nil {
		t.Errorf("flush after the jump: %v", err)
	}
	clock.Set(at(15, 1, 0))
	for i := 0; i < 3; i++ {
		sealed, err := mgr.SealOnce(ctx)
		t.Logf("seal pass %d: sealed=%v err=%v", i, sealed, err)
		clock.Set(clock.Now().Add(31 * time.Minute)) // past any backoff
	}
	row, _ := cat.GetSegment(ctx, w13)
	t.Logf("after the seals: row %s state=%s", w13, row.State)
	if row.State != catalog.StateArchived {
		t.Errorf("row %s state = %s, want archived", w13, row.State)
	}
	if _, err := os.Stat(sealedPath); err == nil {
		t.Errorf("a local Parquet named after the archived window appeared: %s", sealedPath)
	}
	if _, err := os.Stat(filepath.Join(dir, "segments", "active", w13+".duckdb")); err == nil {
		t.Errorf("the reopened window's file is still open: its rows never reached a sealed Parquet")
	}
	t.Logf("active files: %v", activeNames(t, dir))

	// A restart runs the copy check against the archived row's row_count.
	mgr2 := restart(t, mgr, cat, dir, clock)
	rec, err := segments.RecoverAll(ctx, mgr2)
	t.Logf("restart: recover=%+v err=%v", rec, err)
	found := false
	entries, _ := os.ReadDir(filepath.Join(dir, "segments", "sealed"))
	for _, e := range entries {
		rows := parquetRows(t, filepath.Join(dir, "segments", "sealed", e.Name()))
		t.Logf("sealed file %s: %d rows", e.Name(), len(rows))
		if _, ok := rows["c-0"]; ok {
			found = true
		}
	}
	segs, _ := cat.ListSegments(ctx)
	for _, s := range segs {
		t.Logf("catalog row %s state=%s rows=%d", s.ID, s.State, s.RowCount)
	}
	t.Logf("active files after restart: %v", activeNames(t, dir))
	if !found {
		t.Errorf("event c-0, written after the clock went back, is in no sealed Parquet after the restart")
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

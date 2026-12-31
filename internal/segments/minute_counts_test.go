package segments_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// flushLevels writes n events across 13:00-13:59 with a few levels, a
// missing one among them.
func flushLevels(t *testing.T, e *diskEnv, n int) {
	t.Helper()
	levels := []string{"info", "warn", "error", ""}
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{
			Timestamp: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC).Add(time.Duration(i) * 7 * time.Second),
			Source:    "default", Level: levels[i%len(levels)], Attributes: map[string]any{}, Rest: fmt.Sprintf("r-%d", i),
		}
	}
	if err := e.mgr.Flush(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
}

func groupKey(g catalog.MinuteCount) string {
	l := "<null>"
	if g.Level.Valid {
		l = g.Level.String
	}
	return fmt.Sprintf("%d/%s=%d", g.Minute, l, g.Count)
}

// #130: a seal stores the segment's counts per minute and level with
// its row, and they match the sealed Parquet.
func TestSeal_StoresMinuteCounts(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	flushLevels(t, e, 500)
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	row, err := e.cat.GetSegment(ctx, w13)
	if err != nil || row.State != catalog.StateSealed {
		t.Fatalf("row %+v %v", row, err)
	}
	got, err := e.cat.SegmentCountsFor(ctx, []string{w13})
	if err != nil {
		t.Fatal(err)
	}
	sc, ok := got[w13]
	if !ok || !sc.ValidFor(row) || sc.Total() != 500 {
		t.Fatalf("counts %+v for row %+v", sc, row)
	}
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rows, err := conn.Conn().QueryContext(ctx, duckdb.MinuteCountsSQL("read_parquet('"+row.LocalPath.String+"')"))
	if err != nil {
		t.Fatal(err)
	}
	want, err := duckdb.ScanMinuteCounts(rows)
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	var a, b []string
	for _, x := range sc.Entries {
		a = append(a, groupKey(catalog.MinuteCount{Minute: x.Minute, Level: sc.Levels[x.Level], Count: x.Count}))
	}
	for _, x := range want.Entries {
		b = append(b, groupKey(catalog.MinuteCount{Minute: x.Minute, Level: want.Levels[x.Level], Count: x.Count}))
	}
	sort.Strings(a)
	sort.Strings(b)
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatalf("stored counts differ from the Parquet's:\n%v\n%v", a, b)
	}
}

// A failed count never fails the seal: the segment seals without
// counts.
func TestSeal_MinuteCountsFailureStillSeals(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	flushLevels(t, e, 50)
	segments.SetMinuteCountsHook(e.mgr, func(string) error { return errors.New("boom") })
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if _, err := e.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	row, err := e.cat.GetSegment(ctx, w13)
	if err != nil || row.State != catalog.StateSealed {
		t.Fatalf("row %+v %v", row, err)
	}
	if got, _ := e.cat.SegmentCountsFor(ctx, []string{w13}); len(got) != 0 {
		t.Fatalf("counts stored: %v", got)
	}
}

// A seal whose catalog write commits but reports an error (the
// markSealed hook stands in for an ambiguous commit) is resolved as
// committed, as before #130, and keeps its counts.
func TestSeal_MinuteCountsCommitReportedFailed(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	flushLevels(t, e, 50)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(id string, err error) error {
		if err != nil {
			return err
		}
		return errors.New("commit reported failed")
	}})
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	_, _ = e.mgr.SealOnce(ctx)
	row, err := e.cat.GetSegment(ctx, w13)
	if err != nil || row.State != catalog.StateSealed || !row.LocalPath.Valid {
		t.Fatalf("row %+v %v", row, err)
	}
	if st := segments.StateOf(e.mgr); len(st.Active)+len(st.Sealing)+len(st.Unresolved) != 0 {
		t.Fatalf("seal not resolved as committed: %+v", st)
	}
	got, _ := e.cat.SegmentCountsFor(ctx, []string{w13})
	if sc, ok := got[w13]; !ok || !sc.ValidFor(row) {
		t.Fatalf("counts %v", got)
	}
}

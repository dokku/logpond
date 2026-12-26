package segments_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #435: a seal cut off before its catalog write is finished from the
// Parquet with its events' times, 0001-01-01 among them. Taken as missing,
// it became the window's start, after the late event the segment ends with.
func TestUnsetTime435_FinishedFromDisk(t *testing.T) {
	for name, cut := range map[string]string{
		"row still active": `UPDATE segments SET state = 'active', local_path = NULL, parquet_sha256 = NULL, sealed_at = NULL,
			time_start = window_start, time_end = window_end`,
		"no row": `DELETE FROM segments`,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			e := newDiskEnv(t, 50*gib)
			if err := e.mgr.Flush(ctx, []ingest.Event{lateEvent(time.Time{}, "unset"), lateEvent(at12(10), "late")}); err != nil {
				t.Fatal(err)
			}
			// The open segment's files are still there when a seal is cut off.
			active, left := filepath.Join(e.dir, "segments", "active"), filepath.Join(t.TempDir(), "left")
			if err := os.CopyFS(left, os.DirFS(active)); err != nil {
				t.Fatal(err)
			}
			e.clock.Set(e.clock.Now().Add(time.Hour))
			if ids, err := e.mgr.SealOnce(ctx); err != nil || len(ids) != 1 {
				t.Fatalf("seal: %v %v", ids, err)
			}
			if _, err := e.cat.DB().Exec(cut); err != nil {
				t.Fatal(err)
			}
			_ = e.mgr.Close()
			if err := os.RemoveAll(active); err != nil {
				t.Fatal(err)
			}
			if err := os.CopyFS(active, os.DirFS(left)); err != nil {
				t.Fatal(err)
			}
			e.restart(t)
			if _, err := e.mgr.Recover(ctx); err != nil {
				t.Fatal(err)
			}
			segs, err := e.cat.ListSegments(ctx)
			if err != nil || len(segs) != 1 || segs[0].State != "sealed" || !segs[0].TimeStart.IsZero() || !segs[0].TimeEnd.Equal(at12(10)) {
				t.Errorf("segments %+v %v", segs, err)
			}
			if _, raws := searchRaw(t, ctx, query.NewExecutor(e.cat, e.mgr, nil), at12(0), at12(30), ""); len(raws) != 1 || raws[0] != "late" {
				t.Errorf("search found %v", raws)
			}
		})
	}
}

// #435: the row an earlier version wrote in that case starts at its window
// and ends before it. The start repairs it to its events' bounds.
func TestUnsetTime435_RepairsCutOffRow(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 50*gib)
	if err := e.mgr.Flush(ctx, []ingest.Event{lateEvent(time.Time{}, "unset"), lateEvent(at12(5), "late-5"), lateEvent(at12(10), "late-10")}); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(e.clock.Now().Add(time.Hour))
	if ids, err := e.mgr.SealOnce(ctx); err != nil || len(ids) != 1 {
		t.Fatalf("seal: %v %v", ids, err)
	}
	if _, err := e.cat.DB().Exec(`UPDATE segments SET time_start = window_start`); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(e.cat, e.mgr, nil)
	if _, raws := searchRaw(t, ctx, exec, at12(0), at12(7), ""); len(raws) != 0 {
		t.Fatalf("the row is not the broken one: found %v", raws)
	}
	for _, want := range []int{1, 0} {
		if n, err := e.cat.RepairSegmentTimes(ctx); err != nil || n != want {
			t.Fatalf("repaired %d, %v, want %d", n, err, want)
		}
	}
	segs, err := e.cat.ListSegments(ctx)
	if err != nil || len(segs) != 1 || !segs[0].TimeStart.IsZero() || !segs[0].TimeEnd.Equal(at12(10)) {
		t.Errorf("segments %+v %v", segs, err)
	}
	if _, raws := searchRaw(t, ctx, exec, at12(0), at12(7), ""); len(raws) != 1 || raws[0] != "late-5" {
		t.Errorf("search found %v", raws)
	}
}

package segments_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #204: an active segment is two files, and recovery seals a second
// file an older Logpond left behind into its own late Parquet.

const lateWindow = "202605121300"

// plantB writes an older Logpond's leftover second file for window id:
// n rows in <id>.duckdb.b, left in its WAL, plus one row that #208
// already marked late for the 12:00 window.
func plantB(t *testing.T, dir, id string, n int) string {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(dir, "segments", "active", id+".duckdb.b")
	raw, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, stmt := range []string{
		"SET checkpoint_threshold='1TB'",
		"PRAGMA disable_checkpoint_on_shutdown",
		"ATTACH '" + path + "' AS x",
		strings.Replace(duckdb.SchemaSQL, "EXISTS events", "EXISTS x.events", 1),
		fmt.Sprintf(`INSERT INTO x.events ("timestamp", service, level, message, host, source, attributes, rest) SELECT TIMESTAMP '2026-05-12 13:40:00' + to_milliseconds(i), NULL, 'info', NULL, NULL, 'default', '{}', 'b-' || i FROM range(%d) t(i)`, n),
		`INSERT INTO x.events ("timestamp", service, level, message, host, source, attributes, rest) VALUES (TIMESTAMP '2026-05-12 13:41:00', NULL, 'info', NULL, NULL, 'default', '{"logpond_late":true,"logpond_intended_segment":"202605121200"}', 'already-late')`,
	} {
		if _, err := raw.Conn().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return path
}

// sealWindow flushes one event into the 13:00 window and seals it, so
// its row is sealed with a local Parquet.
func sealWindow(t *testing.T, mgr *segments.Manager, clock *fakeClock) {
	t.Helper()
	ctx := context.Background()
	if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC), Source: "default", Attributes: map[string]any{}, Rest: "a-0"}}); err != nil {
		t.Fatal(err)
	}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if sealed, err := mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
}

// restart closes mgr and returns a fresh manager on the same data.
func restart(t *testing.T, mgr *segments.Manager, cat *catalog.Catalog, dir string, clock *fakeClock) *segments.Manager {
	t.Helper()
	_ = mgr.Close()
	m, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB", Catalog: cat, Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func latePath(dir, lid string) string {
	return filepath.Join(dir, "segments", "sealed", "segment-"+lid+".parquet")
}

// parquetRows reads a Parquet file's raw lines and attributes.
func parquetRows(t *testing.T, path string) map[string]string {
	t.Helper()
	ctx := context.Background()
	r, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rows, err := r.Conn().QueryContext(ctx, "SELECT rest, attributes::VARCHAR FROM read_parquet('"+path+"')")
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var raw, attrs string
		if err := rows.Scan(&raw, &attrs); err != nil {
			t.Fatal(err)
		}
		out[raw] = attrs
	}
	return out
}

func activeNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "segments", "active"))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

func checkLateSealed(t *testing.T, dir string, rec segments.RecoverAllResult, mgr *segments.Manager, lid string, want int) {
	t.Helper()
	if fmt.Sprint(rec.LateSealed) != "["+lid+"]" {
		t.Errorf("LateSealed = %v, want [%s]", rec.LateSealed, lid)
	}
	got := parquetRows(t, latePath(dir, lid))
	if len(got) != want+1 {
		t.Errorf("late parquet holds %d rows, want %d", len(got), want+1)
	}
	if a := got["b-0"]; !strings.Contains(a, `"logpond_late":true`) || !strings.Contains(a, `"logpond_intended_segment":"`+lateWindow+`"`) {
		t.Errorf("b-0 attributes = %s", a)
	}
	if a := got["already-late"]; !strings.Contains(a, `"logpond_intended_segment":"202605121200"`) {
		t.Errorf("an already-late event lost its intended segment: %s", a)
	}
	for _, name := range activeNames(t, dir) {
		if strings.HasPrefix(name, lateWindow) {
			t.Errorf("%s is left in the active folder", name)
		}
	}
	if rows, ok, _ := mgr.QueryActive(context.Background(), lateWindow, "SELECT 1"); ok {
		if rows != nil {
			_ = rows.Close()
		}
		t.Error("the window was reopened as an active segment")
	}
}

func TestRecover_LateSealsB(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, cat *catalog.Catalog, dir string)
		state   string // the window row's state afterwards, "" for none
	}{
		{name: "next to a sealed parquet", state: catalog.StateSealed},
		{name: "next to an archived row", state: catalog.StateArchived, prepare: func(t *testing.T, cat *catalog.Catalog, dir string) {
			if err := cat.UpdateSegmentState(ctx, lateWindow, catalog.StateArchived); err != nil {
				t.Fatal(err)
			}
			_ = os.Remove(latePath(dir, lateWindow))
		}},
		{name: "next to a lost row", state: catalog.StateLost, prepare: func(t *testing.T, cat *catalog.Catalog, dir string) {
			if err := cat.UpdateSegmentState(ctx, lateWindow, catalog.StateLost); err != nil {
				t.Fatal(err)
			}
			_ = os.Remove(latePath(dir, lateWindow))
		}},
		{name: "no row for an old window", prepare: func(t *testing.T, cat *catalog.Catalog, dir string) {
			if err := cat.DeleteSegment(ctx, lateWindow); err != nil {
				t.Fatal(err)
			}
			_ = os.Remove(latePath(dir, lateWindow))
		}},
		{name: "active row with a local parquet", state: catalog.StateSealed, prepare: func(t *testing.T, cat *catalog.Catalog, dir string) {
			if err := cat.UpdateSegmentState(ctx, lateWindow, catalog.StateActive); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{}
			clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
			mgr, cat, dir := newTestManager(t, clock)
			sealWindow(t, mgr, clock)
			before, _ := cat.GetSegment(ctx, lateWindow)
			if tc.prepare != nil {
				tc.prepare(t, cat, dir)
			}
			clock.Set(time.Date(2026, 5, 12, 16, 30, 0, 0, time.UTC))
			plantB(t, dir, lateWindow, 20)
			mgr = restart(t, mgr, cat, dir, clock)
			rec, err := segments.RecoverAll(ctx, mgr)
			if err != nil {
				t.Fatalf("recover: %v", err)
			}
			checkLateSealed(t, dir, rec, mgr, lateWindow+"-late-1", 20)
			late, err := cat.GetSegment(ctx, lateWindow+"-late-1")
			if err != nil || late.State != catalog.StateSealed || late.RowCount != 21 {
				t.Errorf("late row = %+v, %v", late, err)
			}
			// A late Parquet is a version 2 file, and its row says so,
			// so an archive writes a version 2 manifest for it (#394).
			if onDisk, err := segments.ParquetSchemaVersion(late.LocalPath.String); err != nil || onDisk != segments.SchemaVersion2 || late.Schema() != onDisk {
				t.Errorf("late row schema %d, file %d, %v", late.Schema(), onDisk, err)
			}
			win, err := cat.GetSegment(ctx, lateWindow)
			switch {
			case tc.state == "" && err == nil:
				t.Errorf("a row was made for the window: %+v", win)
			case tc.state != "" && (err != nil || win.State != tc.state):
				t.Errorf("window row = %+v, %v; want state %s", win, err, tc.state)
			case tc.state == catalog.StateArchived && win.RowCount != before.RowCount:
				t.Errorf("the archived row's row count changed from %d to %d", before.RowCount, win.RowCount)
			}
		})
	}
}

// A lone B for the current window is reopened, not sealed late.
func TestRecover_ReopensBForTheCurrentWindow(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 50, 0, 0, time.UTC))
	mgr, _, dir := newTestManager(t, clock)
	plantB(t, dir, lateWindow, 20)
	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.LateSealed) != 0 {
		t.Errorf("LateSealed = %v, want none", rec.LateSealed)
	}
	rows, ok, err := mgr.QueryActive(ctx, lateWindow, "SELECT count(*) FROM events")
	if err != nil || !ok {
		t.Fatalf("query: %v %v", ok, err)
	}
	defer rows.Close()
	var n int64
	if rows.Next() {
		_ = rows.Scan(&n)
	}
	if n != 21 {
		t.Errorf("reopened segment holds %d rows, want 21", n)
	}
}

// Every crash point of a late seal finishes on the next recovery, with
// every row once.
func TestRecover_LateSealCrashPoints(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*segments.Manager, *catalog.Catalog, string, *fakeClock) {
		clock := &fakeClock{}
		clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
		mgr, cat, dir := newTestManager(t, clock)
		sealWindow(t, mgr, clock)
		plantB(t, dir, lateWindow, 20)
		return mgr, cat, dir, clock
	}
	active := func(dir, name string) string { return filepath.Join(dir, "segments", "active", name) }

	t.Run("after the fold", func(t *testing.T) {
		mgr, cat, dir, clock := setup(t)
		if err := duckdb.FoldWAL(ctx, active(dir, lateWindow+".duckdb.b")); err != nil {
			t.Fatal(err)
		}
		mgr = restart(t, mgr, cat, dir, clock)
		rec, err := segments.RecoverAll(ctx, mgr)
		if err != nil {
			t.Fatal(err)
		}
		checkLateSealed(t, dir, rec, mgr, lateWindow+"-late-1", 20)
	})

	t.Run("after the rename", func(t *testing.T) {
		mgr, cat, dir, clock := setup(t)
		if err := duckdb.FoldWAL(ctx, active(dir, lateWindow+".duckdb.b")); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(active(dir, lateWindow+".duckdb.b"), active(dir, lateWindow+"-late-1.duckdb.b")); err != nil {
			t.Fatal(err)
		}
		mgr = restart(t, mgr, cat, dir, clock)
		rec, err := segments.RecoverAll(ctx, mgr)
		if err != nil {
			t.Fatal(err)
		}
		checkLateSealed(t, dir, rec, mgr, lateWindow+"-late-1", 20)
	})

	t.Run("after the parquet rename, before the catalog", func(t *testing.T) {
		mgr, cat, dir, clock := setup(t)
		mgr = restart(t, mgr, cat, dir, clock)
		if _, err := segments.RecoverAll(ctx, mgr); err != nil {
			t.Fatal(err)
		}
		// Put the state back to just before the catalog insert: the
		// Parquet is in place, its row is not, and the reserved file is
		// still there.
		if err := cat.DeleteSegment(ctx, lateWindow+"-late-1"); err != nil {
			t.Fatal(err)
		}
		reserved := active(dir, lateWindow+"-late-1.duckdb.b")
		plantB(t, dir, lateWindow, 20)
		if err := duckdb.FoldWAL(ctx, active(dir, lateWindow+".duckdb.b")); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(active(dir, lateWindow+".duckdb.b"), reserved); err != nil {
			t.Fatal(err)
		}
		mgr = restart(t, mgr, cat, dir, clock)
		rec, err := segments.RecoverAll(ctx, mgr)
		if err != nil {
			t.Fatal(err)
		}
		if len(rec.LateSealed) != 0 || fmt.Sprint(rec.SealedRegistered) != "["+lateWindow+"-late-1]" {
			t.Errorf("LateSealed %v, SealedRegistered %v; want the parquet registered, nothing sealed again", rec.LateSealed, rec.SealedRegistered)
		}
		if _, err := os.Stat(reserved); !os.IsNotExist(err) {
			t.Errorf("the reserved file is left: %v", err)
		}
		if got := parquetRows(t, latePath(dir, lateWindow+"-late-1")); len(got) != 21 {
			t.Errorf("late parquet holds %d rows, want 21", len(got))
		}
	})

	t.Run("stray WAL next to reserved files", func(t *testing.T) {
		mgr, cat, dir, clock := setup(t)
		// late-1 is reserved and folded; a second B was renamed to
		// late-2 without its WAL.
		if err := duckdb.FoldWAL(ctx, active(dir, lateWindow+".duckdb.b")); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(active(dir, lateWindow+".duckdb.b"), active(dir, lateWindow+"-late-1.duckdb.b")); err != nil {
			t.Fatal(err)
		}
		plantB(t, dir, lateWindow, 30)
		if err := os.Rename(active(dir, lateWindow+".duckdb.b"), active(dir, lateWindow+"-late-2.duckdb.b")); err != nil {
			t.Fatal(err)
		}
		mgr = restart(t, mgr, cat, dir, clock)
		rec, err := segments.RecoverAll(ctx, mgr)
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(rec.LateSealed) != "["+lateWindow+"-late-1 "+lateWindow+"-late-2]" {
			t.Fatalf("LateSealed = %v", rec.LateSealed)
		}
		if got := parquetRows(t, latePath(dir, lateWindow+"-late-2")); len(got) != 31 {
			t.Errorf("late-2 holds %d rows, want 31 (the WAL's rows included)", len(got))
		}
		for _, name := range activeNames(t, dir) {
			if strings.HasPrefix(name, lateWindow) {
				t.Errorf("%s is left in the active folder", name)
			}
		}
	})
}

// A new late seal takes the lowest number no sealed file, catalog row or
// reserved file uses.
func TestRecover_LateNumbering(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	plantB(t, dir, lateWindow, 5)
	mgr = restart(t, mgr, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatal(err)
	}
	// late-1 is sealed. A reserved late-2 and a new B arrive.
	plantB(t, dir, lateWindow, 6)
	a := filepath.Join(dir, "segments", "active")
	if err := duckdb.FoldWAL(ctx, filepath.Join(a, lateWindow+".duckdb.b")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(a, lateWindow+".duckdb.b"), filepath.Join(a, lateWindow+"-late-2.duckdb.b")); err != nil {
		t.Fatal(err)
	}
	plantB(t, dir, lateWindow, 7)
	mgr = restart(t, mgr, cat, dir, clock)
	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rec.LateSealed) != "["+lateWindow+"-late-2 "+lateWindow+"-late-3]" {
		t.Errorf("LateSealed = %v, want late-2 and late-3", rec.LateSealed)
	}
	if got := parquetRows(t, latePath(dir, lateWindow+"-late-3")); len(got) != 8 {
		t.Errorf("late-3 holds %d rows, want 8", len(got))
	}
}

// A catalog rebuilt from the sealed folder registers a window's Parquet
// and its late Parquet, and marks neither lost.
func TestRecover_RegistersLateParquetFromDisk(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	plantB(t, dir, lateWindow, 5)
	mgr = restart(t, mgr, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{lateWindow, lateWindow + "-late-1"} {
		if err := cat.DeleteSegment(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	mgr = restart(t, mgr, cat, dir, clock)
	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(rec.SealedRegistered)
	if fmt.Sprint(rec.SealedRegistered) != "["+lateWindow+" "+lateWindow+"-late-1]" || len(rec.LostMarked) != 0 {
		t.Errorf("SealedRegistered %v, LostMarked %v", rec.SealedRegistered, rec.LostMarked)
	}
	late, err := cat.GetSegment(ctx, lateWindow+"-late-1")
	if err != nil || late.RowCount != 6 || late.TimeStart.Before(time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)) {
		t.Errorf("late row = %+v, %v", late, err)
	}
}

// A seal removes both files and both WALs.
func TestSeal_RemovesBothFiles(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, _, dir := newCheckpointManager(t, clock)
	if err := mgr.Flush(ctx, wideEvents(clock.Now(), "one", 1000)); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Flush(ctx, wideEvents(clock.Now().Add(time.Second), "two", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "segments", "active", lateWindow+".duckdb.b")); err != nil {
		t.Fatalf("no B file: %v", err)
	}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if sealed, err := mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
	for _, name := range activeNames(t, dir) {
		if strings.HasPrefix(name, lateWindow) && !strings.HasSuffix(name, ".tmp") {
			t.Errorf("%s is left after the seal", name)
		}
	}
	if got := parquetRows(t, latePath(dir, lateWindow)); len(got) != 1010 {
		t.Errorf("parquet holds %d rows, want 1010", len(got))
	}
}

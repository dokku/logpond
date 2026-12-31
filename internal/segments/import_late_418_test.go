package segments_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// #418: an import whose id is one this server uses, or is about to use,
// never costs it an event.

// importRow registers an imported segment id with rows events, as the
// import routes do. It reports whether the id was free.
func importRow(cat *catalog.Catalog, dir, id string, rows int64) bool {
	return cat.InsertImportedSegment(context.Background(), catalog.ImportedSegment{
		ID: id, TimeStart: at(14, 0, 0), TimeEnd: at(15, 0, 0), RowCount: rows, SizeBytes: 1,
		LocalPath: filepath.Join(dir, "rehydrated", "segment-"+id+".parquet"), ParquetSHA256: "imported",
	}) == nil
}

// setImportState moves an imported row on as an eviction or an archive
// does.
func setImportState(t *testing.T, cat *catalog.Catalog, id, state string) {
	t.Helper()
	if state == catalog.StateRehydrated {
		return
	}
	if err := cat.ClearLocalFile(context.Background(), id, state); err != nil {
		t.Fatal(err)
	}
}

// sealedRaws is the raw text of every event in a Parquet that a sealed
// row of the catalog points at: what a search finds.
func sealedRaws(t *testing.T, cat *catalog.Catalog) []string {
	t.Helper()
	rows, err := cat.ListSegments(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range rows {
		if r.State != catalog.StateSealed {
			continue
		}
		for raw := range parquetRows(t, r.LocalPath.String) {
			out = append(out, raw)
		}
	}
	sort.Strings(out)
	return out
}

func wantSealedRaws(t *testing.T, cat *catalog.Catalog, want ...string) {
	t.Helper()
	sort.Strings(want)
	if got := sealedRaws(t, cat); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sealed events %v, want %v", got, want)
	}
}

func wantImported(t *testing.T, cat *catalog.Catalog, id, state string) {
	t.Helper()
	row, err := cat.GetSegment(context.Background(), id)
	if err != nil || row.State != state || row.SealedAt.Valid || row.ParquetSHA256.String != "imported" {
		t.Errorf("imported row %s = %+v, %v; want it unchanged", id, row, err)
	}
}

// lateClosed is a manager whose 14:00 window has sealed on demand and
// whose live late segment holds the event b, closed with its files left.
func lateClosed(t *testing.T) (*segments.Manager, *catalog.Catalog, string, *fakeClock) {
	t.Helper()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, cat, dir := newTestManager(t, clock)
	startSealLoop(t, mgr)
	flushRaw(t, mgr, clock.Now(), "a")
	sealNow(t, mgr)
	flushRaw(t, mgr, clock.Now(), "b")
	_ = mgr.Close()
	return mgr, cat, dir, clock
}

// A restart finds a live late segment's files next to an import's row,
// as an earlier version left them, whose row_count is the files' own.
func TestImport418_RestartEqualRowCount(t *testing.T) {
	for _, state := range []string{catalog.StateRehydrated, catalog.StateArchived, catalog.StateLost} {
		for _, late := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s late=%v", state, late), func(t *testing.T) {
				ctx := context.Background()
				var mgr *segments.Manager
				var cat *catalog.Catalog
				var dir string
				var clock *fakeClock
				id, want := windowID(14)+"-late-1", []string{"a", "b"}
				if late {
					mgr, cat, dir, clock = lateClosed(t)
				} else {
					clock = &fakeClock{}
					clock.Set(at(14, 30, 0))
					mgr, cat, dir = newTestManager(t, clock)
					flushRaw(t, mgr, clock.Now(), "b")
					id, want = windowID(14), []string{"b"}
				}
				_ = mgr.Close()
				if err := cat.DeleteSegment(ctx, id); err != nil {
					t.Fatal(err)
				}
				if !importRow(cat, dir, id, 1) {
					t.Fatal("import refused")
				}
				setImportState(t, cat, id, state)
				m := restart(t, mgr, cat, dir, clock)
				if _, err := segments.RecoverAll(ctx, m); err != nil {
					t.Fatal(err)
				}
				wantSealedRaws(t, cat, want...)
				wantImported(t, cat, id, state)
			})
		}
	}
}

// An import takes the id of a reserved late file before it is sealed:
// before the job runs, or while it writes the row.
func TestImport418_ReservedFile(t *testing.T) {
	const lid = lateWindow + "-late-1"
	for name, during := range map[string]bool{"before the seal": false, "during the seal": true} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			clock := &fakeClock{}
			clock.Set(at(13, 30, 0))
			mgr, cat, dir := newTestManager(t, clock)
			sealWindow(t, mgr, clock)
			path := filepath.Join(dir, "segments", "active", lateWindow+".duckdb.b")
			if got := plantB(t, dir, lateWindow, 2); got != path {
				t.Fatal(got)
			}
			m := restart(t, mgr, cat, dir, clock)
			if _, err := segments.ReserveLateFile(ctx, m, lateWindow, path); err != nil {
				t.Fatal(err)
			}
			if during {
				var once sync.Once
				segments.SetClockHooks(m, segments.ClockHooks{LateInsert: func(string) error {
					once.Do(func() { importRow(cat, dir, lid, 3) })
					return nil
				}})
			} else if !importRow(cat, dir, lid, 3) {
				t.Fatal("import refused")
			}
			segments.EnqueueSealReserved(m, lateWindow, lid, filepath.Join(dir, "segments", "active", lid+".duckdb.b"))
			segments.DrainQueue(ctx, m, nil)
			wantSealedRaws(t, cat, "a-0", "already-late", "b-0", "b-1")
			wantImported(t, cat, lid, catalog.StateRehydrated)
			// The file sealed under a new id: its row has its Parquet's
			// schema version, as any seal's has (#394).
			renumbered, err := cat.GetSegment(ctx, lateWindow+"-late-2")
			if err != nil || !renumbered.SealedAt.Valid {
				t.Fatalf("renumbered row = %+v, %v", renumbered, err)
			}
			if onDisk, err := segments.ParquetSchemaVersion(renumbered.LocalPath.String); err != nil || onDisk != segments.SchemaVersion2 || renumbered.Schema() != onDisk {
				t.Errorf("renumbered row schema %d, file %d, %v", renumbered.Schema(), onDisk, err)
			}
			if names := activeNames(t, dir); len(names) != 0 {
				t.Errorf("files left in active/: %v", names)
			}
			if _, err := os.Stat(latePath(dir, lid)); err == nil {
				t.Error("a Parquet was left under the import's id")
			}
		})
	}
}

// A reserved file goes only when its row is this server's seal of it: a
// sealed row with another number of events is not.
func TestImport418_SealedRowOfAnotherFile(t *testing.T) {
	ctx := context.Background()
	const lid = lateWindow + "-late-1"
	clock := &fakeClock{}
	clock.Set(at(13, 30, 0))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	m := restart(t, mgr, cat, dir, clock)
	if _, err := segments.ReserveLateFile(ctx, m, lateWindow, plantB(t, dir, lateWindow, 2)); err != nil {
		t.Fatal(err)
	}
	// A Parquet from elsewhere, put in segments/sealed/ by hand.
	data, err := os.ReadFile(latePath(dir, lateWindow))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(latePath(dir, lid), data, 0o644); err != nil {
		t.Fatal(err)
	}
	m = restart(t, m, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, m); err != nil {
		t.Fatal(err)
	}
	wantSealedRaws(t, cat, "a-0", "a-0", "already-late", "b-0", "b-1")
}

// An import takes the id of a segment that is opening. The segment opens
// under the next late id, and no file is left under the import's.
func TestImport418_OpeningSegment(t *testing.T) {
	w := windowID(14)
	for _, id := range []string{w, w + "-late-1"} {
		t.Run(id, func(t *testing.T) {
			clock := &fakeClock{}
			clock.Set(at(14, 30, 0))
			mgr, cat, dir := newTestManager(t, clock)
			segments.SetTestHooks(mgr, segments.TestHooks{BeforeOpen: func(got string) {
				if got == id {
					importRow(cat, dir, id, 1)
				}
			}})
			startSealLoop(t, mgr)
			flushRaw(t, mgr, clock.Now(), "a")
			sealNow(t, mgr)
			flushRaw(t, mgr, clock.Now(), "b")
			for _, open := range segments.StateOf(mgr).Active {
				if open == id {
					t.Errorf("%s opened under the import's row", id)
				}
				if row, err := cat.GetSegment(context.Background(), open); err != nil || row.State != catalog.StateActive {
					t.Errorf("open segment %s has row %+v, %v", open, row, err)
				}
			}
			sealNow(t, mgr)
			wantSealedRaws(t, cat, "a", "b")
			wantImported(t, cat, id, catalog.StateRehydrated)
			for _, n := range activeNames(t, dir) {
				if strings.HasPrefix(n, id+".") {
					t.Errorf("%s left in active/", n)
				}
			}
		})
	}
}

// Segments are sealed on demand again and again while the next late ids
// are imported: late-1, 5 and so on just as their segments open, and the
// id after each before it is picked, and any id a file waits to be sealed
// under. Then a restart. Every event is
// stored and sealed.
func TestImport418_SealsWhileImporting(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(14, 30, 0))
	mgr, cat, dir := newTestManager(t, clock)
	w := windowID(14)
	var taken []string
	segments.SetTestHooks(mgr, segments.TestHooks{BeforeOpen: func(id string) {
		_, n, _ := segments.ParseLateID(id)
		if n%4 != 1 {
			return
		}
		for _, id := range []string{id, fmt.Sprintf("%s-late-%d", w, n+1)} {
			if importRow(cat, dir, id, 1) {
				taken = append(taken, id)
			}
		}
	}})
	// The id of a file that waits for its late seal is taken too.
	segments.SetClockHooks(mgr, segments.ClockHooks{LateInsert: func(lid string) error {
		importRow(cat, dir, lid, 1)
		return nil
	}})
	startSealLoop(t, mgr)
	var want []string
	for i := range 6 {
		raw := fmt.Sprintf("e-%02d", i)
		flushRaw(t, mgr, clock.Now(), raw)
		want = append(want, raw)
		if i < 5 {
			_, _ = mgr.SealNow(ctx, segments.SealWatch{})
		}
	}
	if len(taken) == 0 {
		t.Fatal("no id was imported")
	}
	m := restart(t, mgr, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, m); err != nil {
		t.Fatal(err)
	}
	clock.Set(at(16, 0, 0))
	if _, err := m.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	segments.DrainQueue(ctx, m, nil)
	wantSealedRaws(t, cat, want...)
	for _, id := range taken {
		wantImported(t, cat, id, catalog.StateRehydrated)
	}
}

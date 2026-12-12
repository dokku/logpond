package segments_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// #231: a segment's catalog row keeps its window, the range its id
// names, beside its events' earliest and latest times.

func checkWindow(t *testing.T, cat *catalog.Catalog, id string, start, end time.Time) catalog.Segment {
	t.Helper()
	row, err := cat.GetSegment(context.Background(), id)
	if err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	if !row.WindowStart.Equal(start) || !row.WindowEnd.Equal(end) {
		t.Fatalf("%s window = %s..%s, want %s..%s", id, row.WindowStart, row.WindowEnd, start, end)
	}
	return row
}

func TestWindowBounds(t *testing.T) {
	w := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		id    string
		width time.Duration
		ok    bool
		end   time.Time
	}{
		{"202605121300", time.Hour, true, w.Add(time.Hour)},
		{"202605121300-late-2", time.Hour, true, w.Add(time.Hour)},
		{"202605121300", 30 * time.Minute, true, w.Add(30 * time.Minute)},
		// A width of zero is taken as the default hour: never an empty
		// window.
		{"202605121300", 0, true, w.Add(time.Hour)},
		{"not-a-window", time.Hour, false, time.Time{}},
	} {
		start, end, ok := segments.WindowBounds(tc.width)(tc.id)
		if ok != tc.ok || (ok && (!start.Equal(w) || !end.Equal(tc.end))) {
			t.Errorf("WindowBounds(%s)(%q) = %s..%s %v", tc.width, tc.id, start, end, ok)
		}
	}
}

func TestImportWindow(t *testing.T) {
	w := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	lo, hi := w.Add(-72*time.Hour), w.Add(10*time.Minute)
	base := segments.Manifest{SegmentID: "202605121300", TimeStart: lo, TimeEnd: hi}

	withWindow := base
	withWindow.WindowStart, withWindow.WindowEnd = w, w.Add(30*time.Minute)
	foreign := base
	foreign.SegmentID = "from-another-tool"
	for name, tc := range map[string]struct {
		m          segments.Manifest
		width      time.Duration
		start, end time.Time
	}{
		"manifest window":   {withWindow, time.Hour, w, w.Add(30 * time.Minute)},
		"window from id":    {base, time.Hour, w, w.Add(time.Hour)},
		"width 0 is 1h":     {base, 0, w, w.Add(time.Hour)},
		"foreign id events": {foreign, time.Hour, lo, hi},
	} {
		start, end := segments.ImportWindow(tc.m, tc.width)
		if !start.Equal(tc.start) || !end.Equal(tc.end) {
			t.Errorf("%s: %s..%s, want %s..%s", name, start, end, tc.start, tc.end)
		}
	}
}

func TestManifest_WindowFields(t *testing.T) {
	w := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	m := segments.Manifest{
		ManifestVersion: segments.ManifestVersion, SegmentID: "202605121300",
		TimeStart: w.Add(-time.Hour), TimeEnd: w.Add(time.Minute),
		ParquetFilename: "segment-202605121300.parquet", ParquetSHA256: "abc",
	}
	buf, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(buf), "window_") {
		t.Fatalf("a manifest without a window encodes one: %s", buf)
	}
	// A manifest from before #231 decodes and validates.
	var old segments.Manifest
	if err := json.Unmarshal(buf, &old); err != nil || old.Validate() != nil || !old.WindowStart.IsZero() {
		t.Fatalf("old manifest: %+v %v %v", old, err, old.Validate())
	}
	m.WindowStart, m.WindowEnd = w, w.Add(time.Hour)
	buf, _ = m.Encode()
	var got segments.Manifest
	if err := json.Unmarshal(buf, &got); err != nil || !got.WindowStart.Equal(w) || !got.WindowEnd.Equal(w.Add(time.Hour)) || got.Validate() != nil {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	m.WindowStart, m.WindowEnd = w, w.Add(-time.Minute)
	if err := m.Validate(); err == nil {
		t.Fatal("a window ending before it starts validated")
	}
}

// A seal writes the events' bounds, an old late event and one far
// ahead included, and keeps the window.
func TestSeal_KeepsWindow(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 2)
	e.flushLate13(t) // late events at 12:10 and 12:20
	ahead := time.Date(2027, 5, 12, 0, 0, 0, 0, time.UTC)
	if err := e.mgr.Flush(ctx, []ingest.Event{lateEvent(ahead, "ahead")}); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if sealed, err := e.mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, err)
	}
	row := checkWindow(t, e.cat, w13, w13Start, w13End)
	if row.State != catalog.StateSealed || !row.TimeStart.Equal(at12(10)) || !row.TimeEnd.Equal(ahead) {
		t.Fatalf("sealed row %s %s..%s, want the events' bounds", row.State, row.TimeStart, row.TimeEnd)
	}
}

// A seal whose catalog write fails with the row gone puts the row back
// with its window.
func TestSeal_PutBackKeepsWindow(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	ctx := context.Background()
	e.flush13(t, "a", 2)
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(id string, err error) error {
		if err == nil {
			if derr := e.cat.DeleteSegment(ctx, id); derr != nil {
				t.Errorf("delete: %v", derr)
			}
		}
		return errors.New("injected catalog failure")
	}})
	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if _, err := e.mgr.SealOnce(ctx); err == nil {
		t.Fatal("seal succeeded")
	}
	row := checkWindow(t, e.cat, w13, w13Start, w13End)
	if row.State != catalog.StateActive {
		t.Fatalf("row %s, want active", row.State)
	}
}

// A deferred insert of an active row (#144) writes its window.
func TestDeferredInsert_Window(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	path := filepath.Join(dir, "segments", "active", w13+".duckdb")
	if err := segments.RunDeferredInsertActive(context.Background(), mgr, w13, path); err != nil {
		t.Fatal(err)
	}
	checkWindow(t, cat, w13, w13Start, w13End)
}

// A late segment (#229) takes its window's window, open and sealed.
func TestLateSegment_Window(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(at(13, 30, 0))
	mgr, cat, _ := newTestManager(t, clock)
	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(13, 30, 0), "a-0")}); err != nil {
		t.Fatal(err)
	}
	clock.Set(at(14, 30, 0))
	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(14, 30, 0), "b-0")}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	clock.Set(at(13, 40, 0))
	// An old late event lands in the late segment too.
	if err := mgr.Flush(ctx, []ingest.Event{ev229(at(13, 40, 0), "c-0"), ev229(at(9, 0, 0), "old")}); err != nil {
		t.Fatal(err)
	}
	lid := w13 + "-late-1"
	checkWindow(t, cat, lid, w13Start, w13End)
	clock.Set(at(15, 1, 0))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	row := checkWindow(t, cat, lid, w13Start, w13End)
	if row.State != catalog.StateSealed || row.TimeStart.After(at(13, 40, 0)) {
		t.Fatalf("sealed late row %s %s..%s", row.State, row.TimeStart, row.TimeEnd)
	}
}

// A late Parquet sealed from a leftover second file (#204) takes its
// window's window.
func TestLateParquet_Window(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	clock.Set(time.Date(2026, 5, 12, 16, 30, 0, 0, time.UTC))
	plantB(t, dir, lateWindow, 5)
	mgr = restart(t, mgr, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatal(err)
	}
	checkWindow(t, cat, lateWindow+"-late-1", w13Start, w13End)
}

// Recovery registers an unknown sealed Parquet with the window its id
// names and its events' bounds.
func TestRecover_RegisteredParquetWindow(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	mgr, cat, dir := newTestManager(t, clock)
	sealWindow(t, mgr, clock)
	if err := cat.DeleteSegment(ctx, w13); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(parquet13(dir)); err != nil {
		t.Fatal(err)
	}
	mgr = restart(t, mgr, cat, dir, clock)
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatal(err)
	}
	row := checkWindow(t, cat, w13, w13Start, w13End)
	if ts := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC); !row.TimeStart.Equal(ts) || !row.TimeEnd.Equal(ts) {
		t.Fatalf("time bounds %s..%s, want the event's", row.TimeStart, row.TimeEnd)
	}
}

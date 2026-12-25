package api

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/parquettest"
)

// #411: a triplet whose check ended with the process twice is refused at
// the next start; the first time it is tried again, since that can be a
// restart. A stop that ends the check in order does not count.
func TestImportWatcher411_CheckEndsTheProcess(t *testing.T) {
	ctx := context.Background()
	_, cat, dataDir := newNested410(t)
	parquet := parquetBytes("payload")
	drop410(t, dataDir, "one", sampleManifest("one", parquet, start410), parquet)
	notes := func() int {
		n, _ := filepath.Glob(filepath.Join(dataDir, "rehydrated", checkNotePrefix+"*"))
		return len(n)
	}
	died := func(stem string) {
		// A panic past the note's removal is as near as a test gets: the
		// note is put back as it was during the check.
		t.Helper()
		w := watcher410(cat, dataDir)
		var note string
		var held []byte
		cctx, cancel := context.WithCancel(ctx)
		w.checking = func(string) {
			g, _ := filepath.Glob(filepath.Join(dataDir, "rehydrated", checkNotePrefix+"*"))
			for _, p := range g {
				note = p
				held, _ = os.ReadFile(p)
			}
			cancel()
		}
		_ = w.Sweep(cctx)
		if note == "" {
			t.Fatalf("%s: no note during the check", stem)
		}
		write410(t, note, held)
	}

	stopped, cancel := context.WithCancel(ctx)
	w := watcher410(cat, dataDir)
	w.checking = func(string) { cancel() }
	_ = w.Sweep(stopped)
	if notes() != 0 {
		t.Fatal("a stop in order left a note")
	}

	died("one")
	died("one")
	// Another triplet does not reset the count, nor pays for it.
	other := parquetBytes("other")
	drop410(t, dataDir, "two", sampleManifest("two", other, start410), other)
	sweep410(t, watcher410(cat, dataDir))
	reason, err := os.ReadFile(filepath.Join(dataDir, "import", "failed", "one", "error.txt"))
	if err != nil || !strings.Contains(string(reason), "Logpond stopped 2 times while it checked this file") {
		t.Fatalf("error.txt %q, %v", reason, err)
	}
	if _, err := cat.GetSegment(ctx, "two"); err != nil {
		t.Errorf("the other triplet: %v", err)
	}
	if notes() != 0 {
		t.Error("a note is left")
	}

	// Moved back, it starts over; so does one that changed.
	for _, s := range []string{".parquet", ".manifest.json", ".ready"} {
		if err := os.Rename(filepath.Join(dataDir, "import", "failed", "one", "one"+s), filepath.Join(dataDir, "import", "one"+s)); err != nil {
			t.Fatal(err)
		}
	}
	died("one")
	sweep410(t, watcher410(cat, dataDir))
	if seg, err := cat.GetSegment(ctx, "one"); err != nil || seg.State != catalog.StateRehydrated {
		t.Errorf("after one bad end: %v", err)
	}
}

// #411: a check that failed for a reason that can pass is tried again
// after a wait that doubles, at once when the files change.
func TestImport411_UncheckedIsRetried(t *testing.T) {
	ctx := context.Background()
	_, cat, dataDir := newNested410(t)
	parquet := parquettest.Bytes("payload")
	m := sampleManifest("one", parquet, start410)
	now := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	importNow = func() time.Time { return now }
	t.Cleanup(func() { importNow = time.Now })

	// The staged copy is gone when the check opens it.
	gone := func() {
		stages, _ := filepath.Glob(filepath.Join(dataDir, "rehydrated", watchStagePrefix+"*"))
		for _, s := range stages {
			_ = os.Remove(filepath.Join(s, "parquet"))
		}
	}
	checks := 0
	w := watcher410(cat, dataDir)
	w.checking = func(string) { checks++; gone() }
	drop410(t, dataDir, "one", m, parquet)
	at := func(d time.Duration, want int) {
		t.Helper()
		now = now.Add(d)
		if err := w.Sweep(ctx); err != nil {
			t.Fatal(err)
		}
		if checks != want {
			t.Fatalf("%d checks, want %d", checks, want)
		}
	}
	at(0, 1)
	at(30*time.Second, 1)
	at(30*time.Second, 2)
	at(time.Minute, 2)
	at(time.Minute, 3)
	if err := os.Chtimes(filepath.Join(dataDir, "import", "one.ready"), now, now); err != nil {
		t.Fatal(err)
	}
	at(0, 4)
	w.checking = nil
	at(time.Minute, 4)
	if _, err := cat.GetSegment(ctx, "one"); err != nil {
		t.Errorf("once it can be checked: %v", err)
	}
}

package ingest

import (
	"bytes"
	"context"
	"errors"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Regression tests from the review of #334 (#326).

// openJObs opens the journal in dir with ring and an observer.
func openJObs(t *testing.T, dir string, ring int64) (*Journal, *countObs) {
	t.Helper()
	obs := &countObs{}
	j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: ring, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return j, obs
}

func skipIfRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root reads files without permission")
	}
}

func unreadable(t *testing.T, path string) {
	t.Helper()
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o644) })
}

// B1: retrying a held journal chunk while the store is down never reads
// on in the journal, so an unreadable segment does not count the held
// events lost, the journal is not removed under them, and pending never
// goes below 0 once they store.
func TestReview_HeldJournalChunkNotCountedLost(t *testing.T) {
	skipIfRoot(t)
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	ring := int64(2 << 20)
	appendJ(t, openJRing(t, dir, ring), evs("e", 5, 200<<10))
	j, obs := openJObs(t, dir, ring)
	store := &poisonStore{down: "unknown"}
	f, _, _, _, _ := isoFlusher(t, store, ring)
	f.SetJournal(j)
	held := f.Held()
	if held == 0 || held >= 5 {
		t.Fatalf("held %d, want part of the segment", held)
	}
	ctx := context.Background()
	f.store(ctx, f.held)
	unreadable(t, segFiles(t, dir)[0])
	for range maxJournalReadFailures + 1 {
		f.retryHeld(ctx)
	}
	if obs.lost != 0 || j.Pending() != 5 || f.Quarantined() != 0 || f.Held() != held {
		t.Fatalf("lost %d, pending %d, quarantined %d, held %d", obs.lost, j.Pending(), f.Quarantined(), f.Held())
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("the journal was removed: %v", err)
	}
	// The store comes back: the held events store, then the unreadable
	// rest of the segment is set aside, counting only those.
	store.set(func(s *poisonStore) { s.down = "" })
	f.retryHeld(ctx)
	for range maxJournalReadFailures + 1 {
		if f.journalWait {
			f.loadChunk()
		}
	}
	if got, _ := store.got(); len(got) != held {
		t.Fatalf("stored %d, want the %d held", len(got), held)
	}
	if obs.lost != int64(5-held) || j.Pending() != 0 {
		t.Fatalf("lost %d (want %d), pending %d", obs.lost, 5-held, j.Pending())
	}
}

// B1: a lone journalled row held for evidence while its own segment
// turns unreadable is not counted lost; quarantined, it keeps the
// journal, and a stop writes it to the journal again since its segment
// was set aside.
func TestReview_LentSuspectOfSetAsideSegmentJournalledAtStop(t *testing.T) {
	skipIfRoot(t)
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	ring := int64(2 << 20)
	first := marked("a", 3, map[int]string{0: "U"})
	for i := range first {
		first[i].Rest += strings.Repeat(" ", 300<<10)
	}
	appendJ(t, openJRing(t, dir, ring), first)
	j, obs := openJObs(t, dir, ring)
	store := &poisonStore{}
	f, _, _, dc, _ := isoFlusher(t, store, ring)
	f.SetJournal(j)
	if f.Held() != 1 {
		t.Fatalf("held %d, want the lone first row", f.Held())
	}
	ctx := context.Background()
	f.store(ctx, f.held)
	if !f.heldNeedsEvidence {
		t.Fatal("a lone unknown row does not look for evidence")
	}
	unreadable(t, segFiles(t, dir)[0])
	for i := 0; i < maxJournalReadFailures+1 && f.Quarantined() == 0; i++ {
		f.retryHeld(ctx)
	}
	if f.Quarantined() != 1 {
		t.Fatalf("quarantined %d", f.Quarantined())
	}
	if obs.lost != 2 || j.Pending() != 1 {
		t.Fatalf("lost %d (want 2), pending %d (want the suspect)", obs.lost, j.Pending())
	}
	if j.finish() {
		t.Fatal("the journal was removed while a suspect is lent")
	}
	f.shutdown()
	if dc.dropped != 0 || j.Pending() != 1 || len(segFiles(t, dir)) != 1 {
		t.Fatalf("dropped %d, pending %d, %d segments", dc.dropped, j.Pending(), len(segFiles(t, dir)))
	}
	_ = j.Close()
	j2, _ := openJObs(t, dir, ring)
	c, err := j2.loadChunk()
	if err != nil || len(c) != 1 || c[0].Message != "Ua-0" {
		t.Fatalf("journal after the stop: %v %v", messages(c), err)
	}
}

// S1: a pause keeps the failed-flush budget, so a store that is down
// ends in a held result with a backoff and a log even when every flush
// is slower than the pause allows.
func TestReview_PauseKeepsBudget(t *testing.T) {
	store := &poisonStore{down: "unknown"}
	f, _, _, _, logs := isoFlusher(t, store, 64<<20)
	f.bisectBudget = 0
	ctx := context.Background()
	r := f.store(ctx, msgs(64, nil))
	for i := 0; r == storePaused && i < 1000; i++ {
		r = f.store(ctx, f.held)
	}
	_, calls := store.got()
	if r != storeHeld {
		t.Fatalf("store = %v after %d flushes, want held", r, calls)
	}
	if budget := 2*bits.Len(uint(63)) + 2; calls > budget {
		t.Fatalf("%d flushes, want at most %d", calls, budget)
	}
	if f.Held() != 64 || f.Quarantined() != 0 || f.backoff == 0 {
		t.Fatalf("held %d, quarantined %d, backoff %v", f.Held(), f.Quarantined(), f.backoff)
	}
	if !strings.Contains(logs.String(), "storing events failed") {
		t.Fatal("no failure log")
	}
}

// S2: with the quarantine full, a held candidate keeps its place before
// newer events.
func TestReview_FullQuarantineKeepsOrder(t *testing.T) {
	store := &poisonStore{}
	f, b, _, _, _ := isoFlusher(t, store, 64<<20)
	marks := map[int]string{}
	for i := range 17 {
		marks[i*50+25] = "U"
	}
	ctx := context.Background()
	f.store(ctx, msgs(17*50, marks))
	if f.Quarantined() != maxSuspects || f.Held() != 1 || f.heldNeedsEvidence {
		t.Fatalf("quarantined %d, held %d, needs evidence %v", f.Quarantined(), f.Held(), f.heldNeedsEvidence)
	}
	if err := b.Append(named("n1", "n2")); err != nil {
		t.Fatal(err)
	}
	f.retryHeld(ctx)
	if got, _ := store.got(); slices.Contains(got, "n1") {
		t.Fatal("newer events stored past a held candidate")
	}
	if f.Held() != 1 || b.Len() != 2 {
		t.Fatalf("held %d, buffered %d", f.Held(), b.Len())
	}
}

// S3: while the store is down, the held events stay one batch.
func TestReview_HeldDoesNotGrow(t *testing.T) {
	for _, kind := range []string{"unknown", "retained"} {
		store := &poisonStore{down: kind}
		f, b, _, _, _ := isoFlusher(t, store, 64<<20)
		f.batch = 100
		if err := b.Append(msgs(600, nil)); err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		f.drainOnce(ctx)
		for i := range 5 {
			f.retryHeld(ctx)
			if f.Held() != 100 {
				t.Fatalf("%s: held %d after retry %d, want 100", kind, f.Held(), i+1)
			}
		}
	}
}

// S3: a lone row with the store down takes newer events once, not on
// every retry.
func TestReview_LoneRowTakesNewerEventsOnce(t *testing.T) {
	store := &poisonStore{}
	f, b, _, _, _ := isoFlusher(t, store, 64<<20)
	f.batch = 10
	ctx := context.Background()
	f.store(ctx, msgs(1, map[int]string{0: "U"}))
	store.set(func(s *poisonStore) { s.down = "unknown" })
	if err := b.Append(msgs(50, nil)); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		f.retryHeld(ctx)
	}
	if f.Held() != 11 || f.Quarantined() != 0 {
		t.Fatalf("held %d (want 11), quarantined %d", f.Held(), f.Quarantined())
	}
}

// S3: a lone row failing for lack of memory goes to the quarantine with
// nothing added to it.
func TestReview_LoneRetainedRowQuarantinedAlone(t *testing.T) {
	store := &poisonStore{}
	f, b, _, _, _ := isoFlusher(t, store, 64<<20)
	ctx := context.Background()
	f.store(ctx, msgs(1, map[int]string{0: "R"}))
	if f.Held() != 1 || f.heldNeedsEvidence || !f.heldLoneRetained {
		t.Fatalf("held %d, evidence %v, retained %v", f.Held(), f.heldNeedsEvidence, f.heldLoneRetained)
	}
	if err := b.Append(named("n1")); err != nil {
		t.Fatal(err)
	}
	if r := f.retryHeld(ctx); r != storeOK || f.Quarantined() != 1 || b.Len() != 1 {
		t.Fatalf("retry %v, quarantined %d, buffered %d", r, f.Quarantined(), b.Len())
	}
}

// S4: a store that is down at the end of a replay quarantines nothing.
func TestReview_DownStoreAtEndOfReplayQuarantinesNothing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	appendJ(t, openJ(t, dir), evs("e", 100, 0))
	j := openJ(t, dir)
	store := &poisonStore{down: "unknown"}
	f, _, _, _, _ := isoFlusher(t, store, testRing)
	f.SetJournal(j)
	ctx := context.Background()
	f.store(ctx, f.held)
	for range 3 {
		f.retryHeld(ctx)
	}
	if f.Quarantined() != 0 || f.Held() != 100 {
		t.Fatalf("quarantined %d, held %d", f.Quarantined(), f.Held())
	}
}

// S5: a dead-letter file deleted by an operator is not padded with NULs
// by the next write, failed or not.
func TestReview_DeadLetterDeletedFileNoPadding(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dl")
	d := OpenDeadLetter(DeadLetterOptions{Dir: dir})
	big := deadEvent{ev: Event{Rest: strings.Repeat("a", 4096)}, reason: "conversion"}
	if n, _ := d.Write([]deadEvent{big}); n != 1 {
		t.Fatal("first write")
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*"+deadLetterExt))
	if err := os.Remove(files[0]); err != nil {
		t.Fatal(err)
	}
	ok := d.open
	d.open = func(p string) (deadLetterFile, error) {
		f, err := ok(p)
		if err != nil {
			return nil, err
		}
		return failingDLFile{f.(*os.File)}, nil
	}
	if n, err := d.Write([]deadEvent{{ev: Event{Rest: "x"}}}); n != 0 || err == nil {
		t.Fatalf("failed write: %d %v", n, err)
	}
	d.open = ok
	if n, err := d.Write([]deadEvent{{ev: Event{Rest: "after"}}}); n != 1 || err != nil {
		t.Fatalf("write: %d %v", n, err)
	}
	files, _ = filepath.Glob(filepath.Join(dir, "*"+deadLetterExt))
	for _, p := range files {
		data, _ := os.ReadFile(p)
		if bytes.IndexByte(data, 0) >= 0 {
			t.Fatalf("%s holds NUL bytes", p)
		}
	}
	if recs := readDeadLetters(t, dir); len(recs) != 1 || recs[0].Raw != "after" {
		t.Fatalf("records %+v", recs)
	}
}

// closeFailDLFile fails Close after writing and syncing.
type closeFailDLFile struct{ *os.File }

func (f closeFailDLFile) Close() error {
	_ = f.File.Close()
	return errors.New("close failed")
}

// A Close error after the records were synced is not a failed write.
func TestReview_DeadLetterCloseAfterSyncNotDropped(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dl")
	d := OpenDeadLetter(DeadLetterOptions{Dir: dir})
	ok := d.open
	d.open = func(p string) (deadLetterFile, error) {
		f, err := ok(p)
		if err != nil {
			return nil, err
		}
		return closeFailDLFile{f.(*os.File)}, nil
	}
	if n, err := d.Write([]deadEvent{{ev: Event{Rest: "kept"}}}); n != 1 || err != nil {
		t.Fatalf("write: %d %v", n, err)
	}
	if recs := readDeadLetters(t, dir); len(recs) != 1 {
		t.Fatalf("records %+v", recs)
	}
}

// R2-S1: a lone journalled row that stores on the retry that looked for
// evidence, at the end of the journal, is no longer lent, so the journal
// is removed at once without a false "none could be loaded" error.
func TestReview_LoneJournalRowStoredAtEndRemovesJournal(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	appendJ(t, openJ(t, dir), marked("a", 1, map[int]string{0: "U"}))
	j := openJ(t, dir)
	store := &poisonStore{cured: map[string]bool{}}
	f, _, _, _, logs := isoFlusher(t, store, testRing)
	f.SetJournal(j)
	ctx := context.Background()
	f.store(ctx, f.held)
	if !f.heldNeedsEvidence {
		t.Fatal("a lone unknown row does not look for evidence")
	}
	store.set(func(s *poisonStore) { s.cured["Ua-0"] = true })
	if r := f.retryHeld(ctx); r != storeOK {
		t.Fatalf("retry = %v", r)
	}
	if got, _ := store.got(); !slices.Equal(got, []string{"Ua-0"}) {
		t.Fatalf("stored %v", got)
	}
	if strings.Contains(logs.String(), "none could be loaded") {
		t.Fatalf("false error: %s", logs.String())
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the journal is still there: %v", err)
	}
	if f.Quarantined() != 0 || j.Pending() != 0 {
		t.Fatalf("quarantined %d, pending %d", f.Quarantined(), j.Pending())
	}
}

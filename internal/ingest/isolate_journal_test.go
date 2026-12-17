package ingest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// #326 and the journal: suspects from a replayed chunk stay pending
// while the journal goes on.

// marked returns evs with the messages at the given positions prefixed.
func marked(prefix string, n int, marks map[int]string) []Event {
	out := evs(prefix, n, 10)
	for i, m := range marks {
		out[i].Message = m + out[i].Message
	}
	return out
}

func runIso(t *testing.T, f *Flusher) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	return func() { cancel(); <-done }
}

// A journal of two segments with an unknown poison row in the first:
// the second replays this run, before buffered events, and the journal
// is removed once the suspect stores.
func TestReplay_SuspectDoesNotHoldLaterSegments(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	seg0 := marked("a", 3, map[int]string{1: "U"})
	seg1 := evs("b", 2, 10)
	appendJ(t, j, seg0)
	appendJ(t, j, seg1)
	_ = j.Close()
	if n := len(segFiles(t, dir)); n != 2 {
		t.Fatalf("%d segments, want 2", n)
	}
	j = openJ(t, dir)
	store := &poisonStore{cured: map[string]bool{}}
	f, b, _, dc, logs := isoFlusher(t, store, testRing)
	f.SetSuspectRulesForTest(time.Millisecond, time.Millisecond, 5, time.Hour)
	f.SetJournal(j)
	stop := runIso(t, f)
	if err := b.Append(evs("n", 2, 10)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the rest and the newer events", func() bool { got, _ := store.got(); return len(got) == 6 })
	got, _ := store.got()
	if want := []string{"a-0", "a-2", "b-0", "b-1", "n-0", "n-1"}; !slices.Equal(got, want) {
		t.Fatalf("stored %v, want %v", got, want)
	}
	waitFor(t, "only the suspect pending", func() bool { return j.Pending() == 1 })
	waitFor(t, "only the suspect's segment left", func() bool { return len(segFiles(t, dir)) == 1 })
	store.set(func(s *poisonStore) { s.cured["Ua-1"] = true })
	waitFor(t, "the suspect stored", func() bool { got, _ := store.got(); return len(got) == 7 })
	waitFor(t, "the journal removed", func() bool { _, err := os.Stat(dir); return errors.Is(err, os.ErrNotExist) })
	stop()
	if dc.total() != 0 {
		t.Fatalf("set aside %d", dc.total())
	}
	if strings.Contains(logs.String(), "none could be loaded") {
		t.Fatalf("logged the journal as stuck: %s", logs.String())
	}
}

// Suspect A pins segment 0 and suspect B comes from segment 1; when A
// stores and segment 0 goes, B is not loaded a second time.
func TestReplay_SuspectNeverLoadedTwice(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, marked("a", 3, map[int]string{1: "U"}))
	appendJ(t, j, marked("b", 3, map[int]string{1: "U"}))
	_ = j.Close()
	j = openJ(t, dir)
	store := &poisonStore{cured: map[string]bool{}}
	f, _, _, _, _ := isoFlusher(t, store, testRing)
	f.SetSuspectRulesForTest(time.Millisecond, time.Millisecond, 5, time.Hour)
	f.SetJournal(j)
	stop := runIso(t, f)
	waitFor(t, "both suspects quarantined", func() bool { got, _ := store.got(); return len(got) == 4 })
	store.set(func(s *poisonStore) { s.cured["Ua-1"] = true })
	waitFor(t, "A stored", func() bool { got, _ := store.got(); return len(got) == 5 })
	time.Sleep(20 * time.Millisecond)
	store.set(func(s *poisonStore) { s.cured["Ub-1"] = true })
	waitFor(t, "the journal empty", func() bool { return j.Pending() == 0 })
	stop()
	got, _ := store.got()
	assertOnce(t, got, []string{"a-0", "a-2", "b-0", "b-2", "Ua-1", "Ub-1"})
}

// A read error on a later chunk of a segment that already gave up a
// suspect sets the segment aside without counting the suspect, which
// stays pending and resolves once; pending never goes negative.
func TestJournal_SetAsideSkipsLoanedEvents(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads files without permission")
	}
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	ring := int64(2 << 20) // 512KiB chunks, 1MiB segments
	j := openJRing(t, dir, ring)
	appendJ(t, j, evs("e", 5, 200<<10))
	_ = j.Close()
	obs := &countObs{}
	j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: ring, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	segs := segFiles(t, dir)
	c, err := j.loadChunk()
	if err != nil || len(c) == 0 || len(c) >= 5 {
		t.Fatalf("first chunk %d events, %v; want part of a segment", len(c), err)
	}
	// The chunk's first event is quarantined, the rest stored.
	j.lend(c[0])
	atts, err := j.intentRuns(c)
	if err != nil {
		t.Fatal(err)
	}
	j.markStoredAttempts(atts, c, c[:1])
	if err := os.Chmod(segs[0], 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(segs[0], 0o644) })
	inSeg := 0
	for _, s := range j.segs {
		if s.path == segs[0] {
			inSeg = int(s.n)
		}
	}
	for range maxJournalReadFailures + 1 {
		_, _ = j.loadChunk()
	}
	wantLost := int64(inSeg - len(c))
	if obs.lost != wantLost {
		t.Fatalf("lost %d, want %d (the segment's unread events only)", obs.lost, wantLost)
	}
	pendingAfter := j.Pending()
	// The suspect resolves.
	atts, _ = j.intentRuns(c[:1])
	j.markStoredAttempts(atts, c[:1], nil)
	j.unlend(c[0])
	if j.Pending() != pendingAfter-1 || j.Pending() < 0 {
		t.Fatalf("pending %d after the suspect stored (was %d)", j.Pending(), pendingAfter)
	}
}

// Two fully replayed segments after a pinned one are removed while the
// suspect waits, and a stop then journals its events.
func TestReplay_StoredSegmentsAfterPinnedOneRemoved(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, marked("a", 3, map[int]string{0: "U"}))
	appendJ(t, j, evs("b", 3, 10))
	appendJ(t, j, evs("c", 3, 10))
	_ = j.Close()
	j = openJ(t, dir)
	store := &poisonStore{}
	f, b, _, dc, _ := isoFlusher(t, store, testRing)
	f.SetSuspectRulesForTest(time.Hour, time.Hour, 5, time.Hour)
	f.SetJournal(j)
	stop := runIso(t, f)
	waitFor(t, "the rest replayed", func() bool { got, _ := store.got(); return len(got) == 8 })
	waitFor(t, "only the pinned segment left", func() bool { return len(segFiles(t, dir)) == 1 })
	store.set(func(s *poisonStore) { s.down = "transient" })
	if err := b.Append(evs("n", 4, 10)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a failed store", func() bool { _, calls := store.got(); return calls > 8 })
	stop()
	if dc.dropped != 0 || j.Pending() != 5 {
		t.Fatalf("dropped %d, pending %d; want the suspect and the 4 newer journalled", dc.dropped, j.Pending())
	}
}

// One attempt per run: a part with two runs leaves in doubt only its
// own events after a kill, and every attempt gets a STORED record.
func TestJournal_AttemptPerRun(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 10, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	part := append(append([]Event(nil), c[0:3]...), c[6:9]...)
	atts, err := j.intentRuns(part)
	if err != nil || len(atts) != 2 {
		t.Fatalf("%d attempts, %v; want 2", len(atts), err)
	}
	_ = j.Close()
	obs := &countObs{}
	j2, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	if obs.inDoubt != 6 {
		t.Fatalf("in doubt %d, want the part's 6", obs.inDoubt)
	}
	_ = j2.Close()

	dir = filepath.Join(t.TempDir(), "ingest-journal")
	j = openJ(t, dir)
	appendJ(t, j, evs("e", 10, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ = j.loadChunk()
	part = append(append([]Event(nil), c[0:3]...), c[6:9]...)
	atts, _ = j.intentRuns(part)
	// Nothing in the second run stored: it still gets its STORED.
	j.markStoredAttempts(atts, part, part[3:])
	_ = j.Close()
	obs = &countObs{}
	if _, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, Observer: obs}); err != nil {
		t.Fatal(err)
	}
	if obs.inDoubt != 0 {
		t.Fatalf("in doubt %d after every attempt was answered", obs.inDoubt)
	}
}

// A replayed part with more than 64 runs is split, so no store writes
// more than 64 INTENT records.
func TestReplay_PartSplitAtRunCap(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 300, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	// Store every other event, so the rest is 150 runs.
	var odd []Event
	for i := range c {
		if i%2 == 1 {
			odd = append(odd, c[i])
		}
	}
	j.markStored(mustIntent(t, j, c), c, odd)
	_ = j.Close()
	j = openJ(t, dir)
	store := &poisonStore{}
	var parts []int
	f := NewFlusher(NewBuffer(testRing), time.Millisecond, 0, func(ctx context.Context, b []Event) ([]Event, error) {
		parts = append(parts, runBreaks(b)+1)
		return store.flush(ctx, b)
	}, nil)
	f.SetJournal(j)
	if f.Held() != 150 {
		t.Fatalf("held %d", f.Held())
	}
	f.store(context.Background(), f.held)
	if len(parts) != 3 {
		t.Fatalf("%d flushes (runs %v), want 3 pieces", len(parts), parts)
	}
	for _, r := range parts {
		if r > maxAttemptRuns {
			t.Fatalf("a piece of %d runs", r)
		}
	}
	if j.Pending() != 0 {
		t.Fatalf("pending %d", j.Pending())
	}
}

func mustIntent(t *testing.T, j *Journal, c []Event) uint64 {
	t.Helper()
	a, err := j.intent(c)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// A journal whose last chunk is a lone row failing for a reason not
// recognised quarantines it (nothing left to compare with), so the
// buffer drains and the start goes on.
func TestReplay_LoneUnknownRowDoesNotStallStart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, marked("a", 1, map[int]string{0: "U"}))
	_ = j.Close()
	j = openJ(t, dir)
	store := &poisonStore{}
	f, b, _, _, _ := isoFlusher(t, store, testRing)
	f.SetSuspectRulesForTest(time.Hour, time.Hour, 5, time.Hour)
	f.SetJournal(j)
	stop := runIso(t, f)
	if err := b.Append(evs("n", 3, 10)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the newer events", func() bool { got, _ := store.got(); return len(got) == 3 })
	stop()
}

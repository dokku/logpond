package ingest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// #330: once a row is set aside as unknown by #326's evidence rule, a
// later row in the same segment that fails alone with the identical
// message is set aside at once.

// rememberByEvidence quarantines one U row and sets it aside by the
// evidence rule (rules 0, 0, 5, 0), by hand, before Run.
func rememberByEvidence(t *testing.T, f *Flusher, store *poisonStore, dc *deadCount) {
	t.Helper()
	ctx := context.Background()
	f.SetSuspectRulesForTest(0, 0, 5, 0)
	before := dc.total()
	f.store(ctx, msgs(3, map[int]string{1: "U"}))
	if f.Quarantined() != 1 {
		t.Fatalf("quarantined %d, want 1", f.Quarantined())
	}
	for i := 0; i < 20 && f.Quarantined() > 0; i++ {
		f.store(ctx, msgs(2, nil))
		f.retrySuspects(ctx)
	}
	if f.Quarantined() != 0 || dc.total() != before+1 {
		t.Fatalf("not set aside by evidence: quarantined %d, set aside %d", f.Quarantined(), dc.total()-before)
	}
}

// Many rows failing with the same unknown message at about 10 a second
// keep ingest flowing once the first is set aside: none waits in the
// quarantine, nothing is held, every one is set aside at once.
func TestRepeat_SameMessageTenPerSecond(t *testing.T) {
	store := &poisonStore{}
	f, b, dl, dc, _ := isoFlusher(t, store, 16<<10)
	var repeats atomic.Int64
	f.OnRepeatSetAside(func(n int) { repeats.Add(int64(n)) })

	// Phase 1, by hand before Run: one row set aside by evidence.
	rememberByEvidence(t, f, store, dc)

	// Phase 2: a minimum age far longer than the phase, so the evidence
	// rule cannot set anything aside; only the repeat rule can.
	f.SetSuspectRulesForTest(time.Millisecond, 10*time.Millisecond, 5, time.Minute)
	var maxQuarantine atomic.Int64
	f.OnQuarantine(func(n int) {
		for {
			cur := maxQuarantine.Load()
			if int64(n) <= cur || maxQuarantine.CompareAndSwap(cur, int64(n)) {
				return
			}
		}
	})
	stop := runIso(t, f)
	stopped := false
	defer func() {
		if !stopped {
			stop()
		}
	}()

	const rows = 30
	for i := range rows {
		bad := Event{Source: "web", Message: fmt.Sprintf("U-p2-%d", i), Rest: fmt.Sprintf(`{"bad":%d}`, i),
			Timestamp: time.Date(2026, 5, 12, 11, 0, 0, i, time.UTC)}
		good := Event{Source: "web", Message: fmt.Sprintf("g-p2-%d", i), Rest: fmt.Sprintf(`{"good":%d}`, i),
			Timestamp: time.Date(2026, 5, 12, 11, 0, 1, i, time.UTC)}
		if err := b.Append([]Event{bad, good}); err != nil {
			t.Fatalf("append %d refused: %v", i, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	waitFor(t, "every phase-2 bad row to be set aside", func() bool { return dc.total() == rows+1 })
	stop()
	stopped = true

	if m := maxQuarantine.Load(); m != 0 {
		t.Errorf("quarantine reached %d during phase 2, want 0", m)
	}
	if f.Held() != 0 || f.Quarantined() != 0 {
		t.Errorf("held %d, quarantined %d", f.Held(), f.Quarantined())
	}
	if got := repeats.Load(); got != rows {
		t.Errorf("repeats = %d, want %d", got, rows)
	}
	got, _ := store.got()
	stored := map[string]bool{}
	for _, m := range got {
		stored[m] = true
	}
	for i := range rows {
		if !stored[fmt.Sprintf("g-p2-%d", i)] {
			t.Errorf("good row %d not stored", i)
		}
	}
	dc.mu.Lock()
	unknown := dc.reasons["unknown"]
	dc.mu.Unlock()
	if unknown != rows+1 {
		t.Errorf("unknown set aside %d, want %d", unknown, rows+1)
	}
	if recs := readDeadLetters(t, dl.Dir()); len(recs) != rows+1 {
		t.Errorf("dead letters %d, want %d", len(recs), rows+1)
	}
}

// repeatCount counts OnRepeatSetAside on the test's goroutine (the
// flusher is driven by hand).
func repeatCount(f *Flusher) *int {
	n := new(int)
	f.OnRepeatSetAside(func(k int) { *n += k })
	return n
}

// A batch whose every row fails with the remembered message is cleared
// in one store: the matched rows reset the failed-flush count, so the
// bisection does not end and hold them. Good rows among them store.
func TestRepeat_AllRowsOfABatch(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	repeats := repeatCount(f)
	rememberByEvidence(t, f, store, dc)
	ctx := context.Background()
	all := map[int]string{}
	for i := range 64 {
		all[i] = "U"
	}
	if r := f.store(ctx, msgs(64, all)); r != storeOK || f.Held() != 0 || f.Quarantined() != 0 {
		t.Fatalf("store = %v, held %d, quarantined %d", r, f.Held(), f.Quarantined())
	}
	if *repeats != 64 {
		t.Fatalf("repeats = %d, want 64", *repeats)
	}
	half := map[int]string{}
	for i := 0; i < 64; i += 2 {
		half[i] = "U"
	}
	before, _ := store.got()
	batch := msgs(64, half)
	if r := f.store(ctx, batch); r != storeOK || f.Held() != 0 || f.Quarantined() != 0 {
		t.Fatalf("mixed: store = %v, held %d, quarantined %d", r, f.Held(), f.Quarantined())
	}
	got, _ := store.got()
	if want := without(batch, func(e Event) bool { return kindOf(e) != "" }); !slices.Equal(got[len(before):], want) {
		t.Fatalf("stored %v, want %v", got[len(before):], want)
	}
	if *repeats != 96 {
		t.Fatalf("repeats = %d, want 96", *repeats)
	}
}

// A row failing alone with a different unknown message still needs
// #326's evidence.
func TestRepeat_DifferentMessageNeedsEvidence(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	repeats := repeatCount(f)
	rememberByEvidence(t, f, store, dc)
	ctx := context.Background()
	f.store(ctx, msgs(3, map[int]string{1: "V"}))
	if f.Quarantined() != 1 || dc.total() != 1 {
		t.Fatalf("quarantined %d, set aside %d", f.Quarantined(), dc.total())
	}
	tries := 0
	for f.Quarantined() > 0 && tries < 20 {
		f.store(ctx, msgs(2, nil))
		f.retrySuspects(ctx)
		tries++
	}
	// One retry primes it, then 5 counted failures.
	if f.Quarantined() != 0 || tries != 6 || dc.total() != 2 || *repeats != 0 {
		t.Fatalf("quarantined %d after %d tries, set aside %d, repeats %d", f.Quarantined(), tries, dc.total(), *repeats)
	}
}

// A new segment starts fresh: the same message needs the evidence again
// there, and only then goes at once.
func TestRepeat_NewSegmentStartsFresh(t *testing.T) {
	store := &poisonStore{segment: "A"}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	repeats := repeatCount(f)
	rememberByEvidence(t, f, store, dc)
	store.set(func(s *poisonStore) { s.segment = "B" })
	rememberByEvidence(t, f, store, dc)
	if *repeats != 0 {
		t.Fatalf("repeats = %d in a new segment", *repeats)
	}
	f.store(context.Background(), msgs(3, map[int]string{1: "U"}))
	if f.Quarantined() != 0 || dc.total() != 3 || *repeats != 1 {
		t.Fatalf("quarantined %d, set aside %d, repeats %d", f.Quarantined(), dc.total(), *repeats)
	}
}

// A retained failure is never set aside, even with a remembered message.
func TestRepeat_RetainedNotMatched(t *testing.T) {
	store := &poisonStore{text: "refused"}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	repeats := repeatCount(f)
	rememberByEvidence(t, f, store, dc)
	ctx := context.Background()
	f.store(ctx, msgs(3, map[int]string{1: "R"}))
	for range 10 {
		f.store(ctx, msgs(2, nil))
		f.retrySuspects(ctx)
	}
	if f.Quarantined() != 1 || dc.total() != 1 || *repeats != 0 {
		t.Fatalf("quarantined %d, set aside %d, repeats %d", f.Quarantined(), dc.total(), *repeats)
	}
}

// A suspect waiting with the same message is set aside at its next retry
// once the first is set aside by evidence, though it is younger than the
// minimum age and has fewer counted failures.
func TestRepeat_WaitingSuspectSetAsideAtNextRetry(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	repeats := repeatCount(f)
	f.SetSuspectRulesForTest(0, 0, 5, time.Minute)
	ctx := context.Background()
	f.store(ctx, msgs(3, map[int]string{1: "U"}))
	f.suspects[0].since = time.Now().Add(-2 * time.Minute)
	f.store(ctx, msgs(3, map[int]string{2: "U"}))
	if f.Quarantined() != 2 {
		t.Fatalf("quarantined %d, want 2", f.Quarantined())
	}
	for i := 0; i < 20 && f.Quarantined() == 2; i++ {
		f.store(ctx, msgs(2, nil))
		f.retrySuspects(ctx)
	}
	if f.Quarantined() != 0 || dc.total() != 2 || *repeats != 1 {
		t.Fatalf("quarantined %d, set aside %d, repeats %d", f.Quarantined(), dc.total(), *repeats)
	}
}

// The risk the decision accepts: a store failing for every row with a
// message already set aside in its segment sets every row aside instead
// of holding (before anything is remembered it holds,
// TestIsolate_UnknownStoreWideHolds).
func TestRepeat_StoreWideUnknownAfterRemembered(t *testing.T) {
	store := &poisonStore{segment: "seg"}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	repeats := repeatCount(f)
	rememberByEvidence(t, f, store, dc)
	store.set(func(s *poisonStore) { s.down = "unknown" })
	if r := f.store(context.Background(), msgs(8, nil)); r != storeOK || f.Held() != 0 {
		t.Fatalf("store = %v, held %d", r, f.Held())
	}
	if dc.total() != 9 || *repeats != 8 {
		t.Fatalf("set aside %d, repeats %d", dc.total(), *repeats)
	}
}

func poison(seg, msg string) *PoisonError {
	return &PoisonError{Segment: seg, Err: errors.New(msg)}
}

// The table holds at most 16 distinct messages per segment and 4
// segments, deduplicated; a new Flusher remembers nothing.
func TestRepeatMessages_Bounds(t *testing.T) {
	var r repeatMessages
	for i := range 16 {
		if !r.remember(poison("a", fmt.Sprint("m", i))) {
			t.Fatalf("m%d not new", i)
		}
		if r.remember(poison("a", fmt.Sprint("m", i))) {
			t.Fatalf("m%d remembered twice", i)
		}
	}
	for i := range 16 {
		if !r.match(poison("a", fmt.Sprint("m", i))) {
			t.Fatalf("m%d forgotten by a duplicate", i)
		}
	}
	r.remember(poison("a", "m16"))
	if r.match(poison("a", "m0")) || !r.match(poison("a", "m1")) || !r.match(poison("a", "m16")) {
		t.Fatal("the 17th message did not forget only the oldest")
	}
	if r.match(poison("b", "m1")) {
		t.Fatal("matched in another segment")
	}
	if r.match(&PoisonError{Segment: "a", Retain: true, Reason: "memory", Err: errors.New("m1")}) ||
		r.match(&PoisonError{Segment: "a", Known: true, Reason: "conversion", Err: errors.New("m1")}) {
		t.Fatal("matched a retained or known refusal")
	}
	for _, s := range []string{"b", "c", "d"} {
		r.remember(poison(s, "x"))
	}
	r.match(poison("a", "m1")) // a is now the most recently used
	r.remember(poison("e", "x"))
	if r.match(poison("b", "x")) || !r.match(poison("a", "m1")) || !r.match(poison("e", "x")) {
		t.Fatal("a 5th segment did not forget the least recently used")
	}
	if len(r.segments) != repeatSegments {
		t.Fatalf("%d segments", len(r.segments))
	}
	f := NewFlusher(NewBuffer(1<<20), time.Second, 0, nil, nil)
	if len(f.repeats.segments) != 0 {
		t.Fatal("a new flusher remembers messages")
	}
}

// A journal replay: the message is remembered by an evidence set-aside
// in the same run, then later journalled rows with it go at once and the
// journal resolves.
func TestRepeat_JournalReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, marked("a", 3, map[int]string{1: "U"}))
	appendJ(t, j, evs("b", 2, 10))
	appendJ(t, j, marked("c", 5, map[int]string{0: "U", 2: "U", 4: "U"}))
	_ = j.Close()
	j, obs := openJObs(t, dir, testRing)
	store := &poisonStore{}
	f, _, dl, dc, _ := isoFlusher(t, store, testRing)
	repeats := repeatCount(f)
	f.SetJournal(j)
	ctx := context.Background()
	if f.Held() != 3 {
		t.Fatalf("chunk 1 holds %d, want 3", f.Held())
	}
	f.store(ctx, f.held) // a-0, a-2 store; Ua-1 quarantined
	if f.Quarantined() != 1 || f.Held() != 2 {
		t.Fatalf("after chunk 1: quarantined %d, held %d", f.Quarantined(), f.Held())
	}
	f.retrySuspects(ctx) // primes it
	f.store(ctx, f.held) // chunk 2 stores: the evidence
	if f.Held() != 5 {
		t.Fatalf("chunk 3 holds %d, want 5", f.Held())
	}
	f.SetSuspectRulesForTest(0, 0, 1, 0)
	f.retrySuspects(ctx) // set aside by evidence; the message is remembered
	if f.Quarantined() != 0 || dc.total() != 1 || *repeats != 0 {
		t.Fatalf("quarantined %d, set aside %d, repeats %d", f.Quarantined(), dc.total(), *repeats)
	}
	f.store(ctx, f.held) // chunk 3: the bad rows go at once
	if f.Held() != 0 || f.Quarantined() != 0 || *repeats != 3 || dc.total() != 4 {
		t.Fatalf("held %d, quarantined %d, repeats %d, set aside %d", f.Held(), f.Quarantined(), *repeats, dc.total())
	}
	got, _ := store.got()
	assertOnce(t, got, []string{"a-0", "a-2", "b-0", "b-1", "c-1", "c-3"})
	if recs := readDeadLetters(t, dl.Dir()); len(recs) != 4 {
		t.Fatalf("dead letters %d, want 4", len(recs))
	}
	obs.mu.Lock()
	pending := obs.pending
	obs.mu.Unlock()
	if j.Pending() != 0 || pending != 0 {
		t.Fatalf("pending %d (observed %d), want 0", j.Pending(), pending)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the journal was not removed: %v", err)
	}
}

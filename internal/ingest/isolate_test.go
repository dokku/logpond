package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// #326: rows a segment refuses. poisonStore stores a batch whole or
// refuses it whole, like one segment's transaction: a batch holding an
// event whose message starts with K (known refusal), U (unknown) or R
// (retained) fails with that kind of PoisonError; down makes every call
// fail with a kind ("transient" is a plain error). Every U row fails with
// the same message; a V row fails as unknown with a message of its own
// (#330), and text, when set, is every failure's message.
type poisonStore struct {
	mu      sync.Mutex
	stored  []string
	calls   int
	stores  uint64
	down    string
	segment string
	// failAfter makes calls past it fail with a transient error.
	failAfter int
	// cured messages store whatever their mark.
	cured map[string]bool
	text  string
}

func kindOf(ev Event) string {
	switch {
	case strings.HasPrefix(ev.Message, "K"):
		return "known"
	case strings.HasPrefix(ev.Message, "U"), strings.HasPrefix(ev.Message, "V"):
		return "unknown"
	case strings.HasPrefix(ev.Message, "R"):
		return "retained"
	}
	return ""
}

func (s *poisonStore) flush(_ context.Context, batch []Event) ([]Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	kind := s.down
	if s.failAfter > 0 && s.calls > s.failAfter {
		kind = "transient"
	}
	own := ""
	if kind == "" {
		for _, ev := range batch {
			if k := kindOf(ev); k != "" && !s.cured[ev.Message] {
				kind = k
				if strings.HasPrefix(ev.Message, "V") {
					own = ev.Message
				}
				break
			}
		}
	}
	if kind == "" {
		for _, ev := range batch {
			s.stored = append(s.stored, ev.Message)
		}
		s.stores++
		return nil, nil
	}
	seg := s.segment
	if seg == "" {
		seg = "seg"
	}
	base := fmt.Errorf("refused (%s)", kind)
	switch {
	case s.text != "":
		base = errors.New(s.text)
	case own != "":
		base = fmt.Errorf("refused (unknown %s)", own)
	}
	switch kind {
	case "known":
		return batch, fmt.Errorf("writing: %w", &PoisonError{Reason: "conversion", Known: true, Segment: seg, SegmentStores: s.stores, Err: base})
	case "unknown":
		return batch, fmt.Errorf("writing: %w", &PoisonError{Segment: seg, SegmentStores: s.stores, Err: base})
	case "retained":
		return batch, fmt.Errorf("writing: %w", &PoisonError{Reason: "memory", Retain: true, Segment: seg, SegmentStores: s.stores, Err: base})
	}
	return batch, base
}

func (s *poisonStore) got() ([]string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.stored...), s.calls
}

func (s *poisonStore) set(fn func(*poisonStore)) {
	s.mu.Lock()
	fn(s)
	s.mu.Unlock()
}

// msgs builds events named name-0.. with bad ones where marks says.
func msgs(n int, marks map[int]string) []Event {
	out := make([]Event, n)
	for i := range out {
		out[i] = Event{Source: "web", Message: fmt.Sprintf("%s%d", marks[i], i), Rest: fmt.Sprintf(`{"i":%d}`, i),
			Timestamp: time.Date(2026, 5, 12, 10, 0, 0, i, time.UTC)}
	}
	return out
}

func without(events []Event, drop func(Event) bool) []string {
	var out []string
	for _, ev := range events {
		if !drop(ev) {
			out = append(out, ev.Message)
		}
	}
	return out
}

type deadCount struct {
	mu      sync.Mutex
	reasons map[string]int
	dropped int
}

func (d *deadCount) total() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for _, v := range d.reasons {
		n += v
	}
	return n
}

// isoFlusher returns a flusher over store with a dead-letter folder in
// a temporary directory and a log captured in logs.
func isoFlusher(t *testing.T, store *poisonStore, ring int64) (*Flusher, *Buffer, *DeadLetter, *deadCount, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(&lockedWriter{w: logs}, nil))
	b := NewBuffer(ring)
	f := NewFlusher(b, time.Millisecond, 0, store.flush, logger)
	f.SetRetry(time.Millisecond, 5*time.Millisecond)
	dl := OpenDeadLetter(DeadLetterOptions{Dir: filepath.Join(t.TempDir(), "ingest-deadletter"), Logger: logger})
	f.SetDeadLetter(dl)
	dc := &deadCount{reasons: map[string]int{}}
	f.OnDeadLetter(func(r string, n int) { dc.mu.Lock(); dc.reasons[r] += n; dc.mu.Unlock() })
	f.OnDrop(func(e []Event, _ error) { dc.mu.Lock(); dc.dropped += len(e); dc.mu.Unlock() })
	f.SetSuspectRulesForTest(0, 0, 5, 0)
	return f, b, dl, dc, logs
}

type lockedWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func readDeadLetters(t *testing.T, dir string) []deadLetterRecord {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "*"+deadLetterExt))
	var out []deadLetterRecord
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			if line == "" {
				continue
			}
			var r deadLetterRecord
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Fatalf("record %q: %v", line, err)
			}
			out = append(out, r)
		}
	}
	return out
}

// One known bad row in 1,000: the other 999 are stored in order, the row
// is in the dead-letter folder, counted and logged, within the bisection
// bound.
func TestIsolate_OneKnownRowSetAside(t *testing.T) {
	store := &poisonStore{}
	f, _, dl, dc, logs := isoFlusher(t, store, 64<<20)
	batch := msgs(1000, map[int]string{637: "K"})
	if r := f.store(context.Background(), batch); r != storeOK {
		t.Fatalf("store = %v, want storeOK", r)
	}
	got, calls := store.got()
	if want := without(batch, func(e Event) bool { return kindOf(e) != "" }); !slices.Equal(got, want) {
		t.Fatalf("stored %d events, want the 999 others in order", len(got))
	}
	if bound := 1 + 2*bits.Len(uint(999)); calls > bound {
		t.Fatalf("%d flushes, want at most %d", calls, bound)
	}
	recs := readDeadLetters(t, dl.Dir())
	if len(recs) != 1 || recs[0].Raw != `{"i":637}` || recs[0].Reason != "conversion" || recs[0].Source != "web" || recs[0].Error == "" {
		t.Fatalf("dead letters %+v", recs)
	}
	if dc.reasons["conversion"] != 1 || dc.dropped != 0 {
		t.Fatalf("counted %v, dropped %d", dc.reasons, dc.dropped)
	}
	if !strings.Contains(logs.String(), "set aside events the segment refuses for good") || !strings.Contains(logs.String(), `"source":"web"`) {
		t.Fatalf("log %s", logs.String())
	}
	if f.Held() != 0 || f.Quarantined() != 0 {
		t.Fatalf("held %d, quarantined %d", f.Held(), f.Quarantined())
	}
}

// Several and all rows known bad.
func TestIsolate_ManyAndAllKnownRows(t *testing.T) {
	store := &poisonStore{}
	f, _, dl, dc, _ := isoFlusher(t, store, 64<<20)
	batch := msgs(500, map[int]string{0: "K", 3: "K", 250: "K", 499: "K"})
	f.store(context.Background(), batch)
	got, _ := store.got()
	if len(got) != 496 || dc.total() != 4 || len(readDeadLetters(t, dl.Dir())) != 4 {
		t.Fatalf("stored %d, set aside %d", len(got), dc.total())
	}

	store2 := &poisonStore{}
	f2, _, _, dc2, _ := isoFlusher(t, store2, 64<<20)
	marks := map[int]string{}
	for i := range 200 {
		marks[i] = "K"
	}
	f2.store(context.Background(), msgs(200, marks))
	_, calls := store2.got()
	if dc2.total() != 200 || calls > 2*200-1 {
		t.Fatalf("set aside %d in %d flushes", dc2.total(), calls)
	}
}

// A transient error mid-bisection holds the rest: nothing set aside,
// nothing stored twice, and the retry stores it.
func TestIsolate_TransientMidBisectionHolds(t *testing.T) {
	store := &poisonStore{failAfter: 4}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	batch := msgs(64, map[int]string{40: "K"})
	if r := f.store(context.Background(), batch); r != storeHeld {
		t.Fatalf("store = %v, want storeHeld", r)
	}
	if dc.total() != 0 {
		t.Fatalf("set aside %d on a transient error", dc.total())
	}
	got, _ := store.got()
	if len(got)+f.Held() != 64 {
		t.Fatalf("stored %d + held %d, want 64", len(got), f.Held())
	}
	store.set(func(s *poisonStore) { s.failAfter = 0 })
	f.store(context.Background(), f.held)
	got, _ = store.got()
	assertOnce(t, got, without(batch, func(e Event) bool { return kindOf(e) != "" }))
	if dc.total() != 1 || f.Held() != 0 {
		t.Fatalf("set aside %d, held %d", dc.total(), f.Held())
	}
}

// A transient first error holds the batch as before #326.
func TestIsolate_TransientHoldsAsBefore(t *testing.T) {
	store := &poisonStore{down: "transient"}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	f.store(context.Background(), msgs(100, nil))
	if _, calls := store.got(); calls != 1 || f.Held() != 100 || dc.total() != 0 || f.Quarantined() != 0 {
		t.Fatalf("calls %d, held %d, set aside %d, quarantined %d", calls, f.Held(), dc.total(), f.Quarantined())
	}
}

// A store failing every write with an unknown error stops within the
// failed-flush budget, holds everything, quarantines nothing.
func TestIsolate_UnknownStoreWideHolds(t *testing.T) {
	for _, kind := range []string{"unknown", "retained"} {
		store := &poisonStore{down: kind}
		f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
		f.store(context.Background(), msgs(5000, nil))
		_, calls := store.got()
		if budget := 2*bits.Len(uint(4999)) + 2; calls > budget {
			t.Fatalf("%s: %d flushes, want at most %d", kind, calls, budget)
		}
		if f.Held() != 5000 || f.Quarantined() != 0 || dc.total() != 0 {
			t.Fatalf("%s: held %d, quarantined %d, set aside %d", kind, f.Held(), f.Quarantined(), dc.total())
		}
	}
}

// Two unknown poison rows in different halves are both quarantined and
// the other 4,998 stored.
func TestIsolate_TwoUnknownRowsQuarantined(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	batch := msgs(5000, map[int]string{10: "U", 4000: "U"})
	if r := f.store(context.Background(), batch); r != storeOK {
		t.Fatalf("store = %v", r)
	}
	got, _ := store.got()
	if len(got) != 4998 || f.Quarantined() != 2 || f.Held() != 0 || dc.total() != 0 {
		t.Fatalf("stored %d, quarantined %d, held %d, set aside %d", len(got), f.Quarantined(), f.Held(), dc.total())
	}
}

// A suspect is set aside as unknown only after failures with evidence
// that the segment stores other rows; without evidence it waits.
func TestQuarantine_SetAsideOnlyWithEvidence(t *testing.T) {
	store := &poisonStore{}
	f, _, dl, dc, _ := isoFlusher(t, store, 64<<20)
	ctx := context.Background()
	f.store(ctx, msgs(10, map[int]string{4: "U"}))
	if f.Quarantined() != 1 {
		t.Fatalf("quarantined %d", f.Quarantined())
	}
	// No other writes: retries do not count.
	for range 10 {
		f.retrySuspects(ctx)
	}
	if f.Quarantined() != 1 || dc.total() != 0 {
		t.Fatalf("set aside without evidence: quarantined %d, set aside %d", f.Quarantined(), dc.total())
	}
	// Other rows store between retries: five counted failures.
	for i := range 5 {
		f.store(ctx, msgs(3, nil))
		f.retrySuspects(ctx)
		if i < 4 && f.Quarantined() != 1 {
			t.Fatalf("set aside after %d counted failures", i+1)
		}
	}
	if f.Quarantined() != 0 || dc.reasons["unknown"] != 1 {
		t.Fatalf("quarantined %d, reasons %v", f.Quarantined(), dc.reasons)
	}
	if recs := readDeadLetters(t, dl.Dir()); len(recs) != 1 || recs[0].Reason != "unknown" {
		t.Fatalf("dead letters %+v", recs)
	}
}

// The minimum age holds a suspect even with enough counted failures.
func TestQuarantine_MinimumAge(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	f.SetSuspectRulesForTest(0, 0, 1, time.Hour)
	ctx := context.Background()
	f.store(ctx, msgs(4, map[int]string{1: "U"}))
	for range 5 {
		f.store(ctx, msgs(2, nil))
		f.retrySuspects(ctx)
	}
	if f.Quarantined() != 1 || dc.total() != 0 {
		t.Fatalf("set aside before its minimum age")
	}
}

// A retained suspect (memory, internal) is never set aside, backs off to
// its own ceiling, and stores once it can.
func TestQuarantine_RetainedNeverSetAside(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	ctx := context.Background()
	f.store(ctx, msgs(4, map[int]string{2: "R"}))
	if f.Quarantined() != 1 {
		t.Fatalf("quarantined %d", f.Quarantined())
	}
	for range 10 {
		f.store(ctx, msgs(2, nil))
		f.retrySuspects(ctx)
	}
	if f.Quarantined() != 1 || dc.total() != 0 {
		t.Fatalf("a retained suspect was set aside")
	}
	f.suspectMaxRetry, f.suspectMaxRetained = time.Second, time.Hour
	s := f.suspects[0]
	s.backoff, s.nextTry = 50*time.Minute, time.Time{}
	f.retrySuspects(ctx)
	if s.backoff != time.Hour {
		t.Fatalf("retained backoff %v, want the 1h ceiling", s.backoff)
	}
	// It stores once the store takes it.
	s.ev.Message = "fine"
	s.nextTry = time.Time{}
	f.retrySuspects(ctx)
	if f.Quarantined() != 0 {
		t.Fatal("the suspect did not store")
	}
	if got, _ := store.got(); got[len(got)-1] != "fine" {
		t.Fatalf("stored %v", got)
	}
}

// A suspect whose segment changes (its window sealed and the row went to
// the current segment) starts a new baseline without counting.
func TestQuarantine_SegmentChangeResetsBaseline(t *testing.T) {
	store := &poisonStore{segment: "a"}
	f, _, _, dc, _ := isoFlusher(t, store, 64<<20)
	f.SetSuspectRulesForTest(0, 0, 1, 0)
	ctx := context.Background()
	f.store(ctx, msgs(4, map[int]string{1: "U"}))
	f.store(ctx, msgs(2, nil))
	store.set(func(s *poisonStore) { s.segment = "b" })
	f.retrySuspects(ctx)
	if f.Quarantined() != 1 || dc.total() != 0 {
		t.Fatal("a failure in a new segment counted")
	}
	if s := f.suspects[0]; s.segment != "b" {
		t.Fatalf("segment %q, want b", s.segment)
	}
	f.store(ctx, msgs(2, nil))
	f.retrySuspects(ctx)
	if f.Quarantined() != 0 || dc.total() != 1 {
		t.Fatal("a failure with evidence in the new segment did not count")
	}
}

// With 16 suspects the quarantine is full: a further candidate is held.
func TestQuarantine_FullHolds(t *testing.T) {
	store := &poisonStore{}
	f, _, _, _, _ := isoFlusher(t, store, 64<<20)
	marks := map[int]string{}
	for i := range 17 {
		marks[i*50+25] = "U"
	}
	f.store(context.Background(), msgs(17*50, marks))
	if f.Quarantined() != maxSuspects || f.Held() != 1 {
		t.Fatalf("quarantined %d, held %d", f.Quarantined(), f.Held())
	}
	got, _ := store.got()
	if len(got) != 17*50-17 {
		t.Fatalf("stored %d", len(got))
	}
}

// One suspect larger than a quarter of the buffer fits an empty
// quarantine, charged a quarter, so ingest still accepts a small batch;
// a second large one does not fit.
func TestQuarantine_OversizeSuspect(t *testing.T) {
	store := &poisonStore{}
	ring := int64(1 << 20)
	f, b, _, _, _ := isoFlusher(t, store, ring)
	big := Event{Message: "Ubig", Source: "web", Rest: strings.Repeat("x", int(ring))}
	f.store(context.Background(), []Event{big, {Message: "ok"}})
	if f.Quarantined() != 1 {
		t.Fatalf("quarantined %d", f.Quarantined())
	}
	if b.Bytes() != ring/4 {
		t.Fatalf("buffer charges %d, want a quarter of %d", b.Bytes(), ring)
	}
	if err := b.Append(msgs(3, nil)); err != nil {
		t.Fatalf("append beside an oversize suspect: %v", err)
	}
	big2 := big
	big2.Message = "Ubig2"
	if f.admit(big2, &PoisonError{}, errors.New("x")) {
		t.Fatal("a second oversize suspect fit")
	}
}

// A store whose single row fails for a reason not recognised, with
// nothing else to compare, is held; the retry takes newer events with
// it, which store, so the row is quarantined and ingest goes on.
func TestIsolate_LoneUnknownRowTakesNewerEventsForEvidence(t *testing.T) {
	store := &poisonStore{}
	f, b, _, _, _ := isoFlusher(t, store, 64<<20)
	ctx := context.Background()
	if r := f.store(ctx, msgs(1, map[int]string{0: "U"})); r != storeHeld {
		t.Fatalf("store = %v, want held", r)
	}
	if f.Quarantined() != 0 || !f.heldNeedsEvidence {
		t.Fatalf("quarantined %d, needs evidence %v", f.Quarantined(), f.heldNeedsEvidence)
	}
	if err := b.Append(named("n1", "n2")); err != nil {
		t.Fatal(err)
	}
	if r := f.retryHeld(ctx); r != storeOK {
		t.Fatalf("retry = %v", r)
	}
	got, _ := store.got()
	if !slices.Equal(got, []string{"n1", "n2"}) || f.Quarantined() != 1 || f.Held() != 0 {
		t.Fatalf("stored %v, quarantined %d, held %d", got, f.Quarantined(), f.Held())
	}
}

// The bisection's time budget pauses a store without a failure: no
// warning, held for an immediate retry, and the retries finish it.
func TestIsolate_PausedIsNotAFailure(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, logs := isoFlusher(t, store, 64<<20)
	f.bisectBudget = 0
	batch := msgs(64, map[int]string{9: "K", 50: "K"})
	ctx := context.Background()
	r := f.store(ctx, batch)
	if r != storePaused {
		t.Fatalf("store = %v, want paused", r)
	}
	for i := 0; r == storePaused && i < 1000; i++ {
		r = f.store(ctx, f.held)
	}
	if r != storeOK || dc.total() != 2 {
		t.Fatalf("store = %v, set aside %d", r, dc.total())
	}
	got, _ := store.got()
	assertOnce(t, got, without(batch, func(e Event) bool { return kindOf(e) != "" }))
	if strings.Contains(logs.String(), "storing events failed") {
		t.Fatalf("a pause logged a failure: %s", logs.String())
	}
}

// At a stop, a paused bisection goes on to the stop's own deadline, and
// suspects are journalled, never set aside.
func TestFlusher_ShutdownGoesOnAfterPauseAndJournalsSuspects(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	store := &poisonStore{}
	f, b, _, dc, _ := isoFlusher(t, store, testRing)
	f.SetJournal(j)
	f.SetRetry(time.Hour, time.Hour)
	f.SetSuspectRulesForTest(time.Hour, time.Hour, 1, 0)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if err := b.Append(msgs(8, map[int]string{3: "U"})); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the suspect", func() bool { got, _ := store.got(); return len(got) == 7 })
	f.bisectBudget = 0
	if err := b.Append(msgs(32, map[int]string{5: "K"})); err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
	if dc.reasons["conversion"] != 1 || dc.reasons["unknown"] != 0 {
		t.Fatalf("set aside %v", dc.reasons)
	}
	if j.Pending() != 1 {
		t.Fatalf("journal pending %d, want the suspect", j.Pending())
	}
	if b.Bytes() != 0 {
		t.Fatalf("buffer charges %d after the stop", b.Bytes())
	}
}

// Run wakes for a due suspect when nothing is held.
func TestFlusher_TimerFiresForSuspects(t *testing.T) {
	store := &poisonStore{}
	f, b, _, _, _ := isoFlusher(t, store, 64<<20)
	f.SetSuspectRulesForTest(5*time.Millisecond, 5*time.Millisecond, 5, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if err := b.Append(msgs(4, map[int]string{2: "U"})); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the rest stored", func() bool { got, _ := store.got(); return len(got) == 3 })
	_, before := store.got()
	waitFor(t, "suspect retries", func() bool { _, calls := store.got(); return calls >= before+3 })
	cancel()
	<-done
}

// --- dead-letter folder ---

func TestDeadLetter_CapPrefixAndOversize(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dl")
	d := OpenDeadLetter(DeadLetterOptions{Dir: dir, MaxBytes: 400})
	small := func(i int) deadEvent {
		return deadEvent{ev: Event{Source: "s", Rest: fmt.Sprintf("r%d", i)}, reason: "conversion", err: errors.New("e")}
	}
	n, err := d.Write([]deadEvent{small(0), small(1), small(2), small(3), small(4)})
	if n == 0 || n == 5 || err == nil {
		t.Fatalf("wrote %d (%v), want a prefix and a cap error", n, err)
	}
	if recs := readDeadLetters(t, dir); len(recs) != n || recs[0].Raw != "r0" {
		t.Fatalf("records %+v", recs)
	}
	huge := deadEvent{ev: Event{Rest: strings.Repeat("y", 1000)}, reason: "conversion"}
	if n, _ := d.Write([]deadEvent{huge}); n != 0 {
		t.Fatal("an oversize record went into a folder with records")
	}
	empty := OpenDeadLetter(DeadLetterOptions{Dir: filepath.Join(t.TempDir(), "dl2"), MaxBytes: 400})
	if n, err := empty.Write([]deadEvent{huge}); n != 1 || err != nil {
		t.Fatalf("oversize into an empty folder: %d, %v", n, err)
	}
}

func TestDeadLetter_RotatesAndRereadsSize(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dl")
	var sizes []int64
	d := OpenDeadLetter(DeadLetterOptions{Dir: dir, MaxBytes: 2000, FileBytes: 300, OnBytes: func(n int64) { sizes = append(sizes, n) }})
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	d.now = func() time.Time { clock = clock.Add(time.Second); return clock }
	rec := deadEvent{ev: Event{Rest: strings.Repeat("z", 150)}, reason: "conversion"}
	for range 4 {
		if n, err := d.Write([]deadEvent{rec}); n != 1 || err != nil {
			t.Fatalf("write: %d %v", n, err)
		}
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*"+deadLetterExt))
	if len(files) < 2 {
		t.Fatalf("%d files, want rotation", len(files))
	}
	for {
		if n, _ := d.Write([]deadEvent{rec}); n == 0 {
			break
		}
	}
	// Removing a file frees room without a restart.
	if err := os.Remove(files[0]); err != nil {
		t.Fatal(err)
	}
	if n, err := d.Write([]deadEvent{rec}); n != 1 || err != nil {
		t.Fatalf("write after removing a file: %d %v", n, err)
	}
	if sizes[len(sizes)-1] > 2000 {
		t.Fatalf("size %d over the cap", sizes[len(sizes)-1])
	}
}

// failingDLFile fails a write after keeping part of it.
type failingDLFile struct {
	*os.File
}

func (f failingDLFile) Write(p []byte) (int, error) {
	n, _ := f.File.Write(p[:len(p)/2])
	return n, errors.New("disk gone")
}

func TestDeadLetter_ShortWriteCutBack(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dl")
	d := OpenDeadLetter(DeadLetterOptions{Dir: dir})
	rec := deadEvent{ev: Event{Rest: "first"}, reason: "conversion"}
	if n, _ := d.Write([]deadEvent{rec}); n != 1 {
		t.Fatal("first write")
	}
	ok := d.open
	d.open = func(p string) (deadLetterFile, error) {
		f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0o644)
		return failingDLFile{f}, err
	}
	if n, err := d.Write([]deadEvent{{ev: Event{Rest: strings.Repeat("q", 500)}}}); n != 0 || err == nil {
		t.Fatalf("failed write: %d %v", n, err)
	}
	d.open = ok
	if recs := readDeadLetters(t, dir); len(recs) != 1 || recs[0].Raw != "first" {
		t.Fatalf("records after a cut-back write: %+v", recs)
	}
}

func TestDeadLetter_RecordForms(t *testing.T) {
	at := time.Date(2026, 12, 16, 1, 2, 3, 0, time.UTC)
	b := encodeDeadLetter(at, deadEvent{ev: Event{Source: "web", Timestamp: time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC), Rest: "a\xffb"}, reason: "conversion", err: errors.New("nope")})
	var r deadLetterRecord
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(r.Timestamp, "300000-01-01T00:00:00") || r.Time != "2026-12-16T01:02:03Z" || r.Error != "nope" {
		t.Fatalf("record %+v", r)
	}
	if r.RawBase64 == "" || r.Raw == "a\xffb" {
		t.Fatalf("invalid UTF-8 not kept in raw_base64: %+v", r)
	}
	b = encodeDeadLetter(at, deadEvent{ev: Event{Rest: "fine"}})
	if strings.Contains(string(b), "raw_base64") {
		t.Fatal("raw_base64 on a valid line")
	}
}

// A dead-letter folder that cannot be written drops and counts.
func TestIsolate_DeadLetterUnwritableDrops(t *testing.T) {
	store := &poisonStore{}
	f, _, _, dc, logs := isoFlusher(t, store, 64<<20)
	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	f.SetDeadLetter(OpenDeadLetter(DeadLetterOptions{Dir: filepath.Join(blocker, "dl")}))
	f.store(context.Background(), msgs(8, map[int]string{2: "K"}))
	if dc.dropped != 1 || dc.reasons["conversion"] != 1 {
		t.Fatalf("dropped %d, reasons %v", dc.dropped, dc.reasons)
	}
	if !strings.Contains(logs.String(), "dropping events the segment refuses") {
		t.Fatalf("log %s", logs.String())
	}
}

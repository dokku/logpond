package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// recStore is a FlushFunc that stores events by message, refusing those
// fail picks.
type recStore struct {
	mu     sync.Mutex
	stored []string
	fail   func(Event) bool
	calls  int
}

func (s *recStore) flush(_ context.Context, batch []Event) ([]Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	var un []Event
	for _, ev := range batch {
		if s.fail != nil && s.fail(ev) {
			un = append(un, ev)
			continue
		}
		s.stored = append(s.stored, ev.Message)
	}
	if len(un) > 0 {
		return un, errors.New("refused")
	}
	return nil, nil
}

func (s *recStore) setFail(fn func(Event) bool) {
	s.mu.Lock()
	s.fail = fn
	s.mu.Unlock()
}

func (s *recStore) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.stored...)
}

func evs(prefix string, n, pad int) []Event {
	out := make([]Event, n)
	for i := range out {
		out[i] = Event{
			Timestamp: time.Date(2026, 12, 10, 12, 0, 0, i, time.UTC),
			Source:    "default",
			Message:   fmt.Sprintf("%s-%d", prefix, i),
			Rest:      fmt.Sprintf(`{"m":"%s-%d","p":"%s"}`, prefix, i, strings.Repeat("x", pad)),
		}
	}
	return out
}

func messages(events []Event) []string {
	out := make([]string, len(events))
	for i, ev := range events {
		out[i] = ev.Message
	}
	return out
}

const testRing = 64 << 20

func openJ(t *testing.T, dir string) *Journal {
	t.Helper()
	return openJRing(t, dir, testRing)
}

func openJRing(t *testing.T, dir string, ring int64) *Journal {
	t.Helper()
	j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: ring})
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return j
}

func appendJ(t *testing.T, j *Journal, events []Event) {
	t.Helper()
	if dropped, err := j.Append(events); err != nil || len(dropped) > 0 {
		t.Fatalf("append: %d dropped, %v", len(dropped), err)
	}
}

// replayAll opens the journal in dir and runs a flusher over store until
// nothing is pending, then stops it, and returns the journal.
func replayAll(t *testing.T, dir string, store *recStore) *Journal {
	t.Helper()
	j := openJ(t, dir)
	b := NewBuffer(testRing)
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Millisecond, time.Millisecond)
	f.SetJournal(j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	waitFor(t, "the journal to be replayed", func() bool { return j.Pending() == 0 })
	cancel()
	<-done
	return j
}

func segFiles(t *testing.T, dir string) []string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(dir, "*"+segmentExt))
	sort.Strings(m)
	return m
}

func assertOnce(t *testing.T, got []string, want []string) {
	t.Helper()
	seen := map[string]int{}
	for _, g := range got {
		seen[g]++
	}
	for _, w := range want {
		if seen[w] != 1 {
			t.Errorf("%s stored %d times, want once", w, seen[w])
		}
	}
	if len(got) != len(want) {
		t.Errorf("stored %d events, want %d", len(got), len(want))
	}
}

func TestBuffer_CloseRefusesAppend(t *testing.T) {
	b := NewBuffer(1 << 20)
	if err := b.Append(named("a")); err != nil {
		t.Fatal(err)
	}
	b.Close()
	if !b.Closed() {
		t.Fatal("Closed() = false after Close")
	}
	if err := b.Append(named("b")); !errors.Is(err, ErrBufferClosed) {
		t.Fatalf("append after close: %v, want ErrBufferClosed", err)
	}
	if got := messages(b.Drain(10)); len(got) != 1 || got[0] != "a" {
		t.Fatalf("drained %v, want [a]", got)
	}
}

// TestFlusher_AppendAfterRunReturnsIsRefused guards the stop race: once
// the flusher's last pass is done, an append is refused rather than
// accepted and never stored.
func TestFlusher_AppendAfterRunReturnsIsRefused(t *testing.T) {
	b := NewBuffer(1 << 20)
	store := &recStore{}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.Run(ctx)
	if err := b.Append(named("late")); !errors.Is(err, ErrBufferClosed) {
		t.Fatalf("append after the flusher stopped: %v, want ErrBufferClosed", err)
	}
}

func TestFlusher_ShutdownJournalsHeldAndBuffered(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	b := NewBuffer(testRing)
	store := &recStore{fail: func(Event) bool { return true }}
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Hour, time.Hour)
	f.SetJournal(j)
	f.OnDrop(func(e []Event, _ error) { t.Errorf("dropped %d events", len(e)) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if err := b.Append(evs("held", 3, 10)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first attempt", func() bool { store.mu.Lock(); defer store.mu.Unlock(); return store.calls >= 1 })
	if err := b.Append(evs("buffered", 2, 10)); err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
	_ = j.Close()

	store2 := &recStore{}
	replayAll(t, dir, store2)
	want := []string{"held-0", "held-1", "held-2", "buffered-0", "buffered-1"}
	if got := store2.got(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("replayed %v, want %v in order", got, want)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("journal directory still there after replay: %v", err)
	}
}

func TestFlusher_ShutdownStoresWhenItCan(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	b := NewBuffer(testRing)
	store := &recStore{fail: func(Event) bool { return true }}
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Hour, time.Hour)
	f.SetJournal(j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if err := b.Append(evs("a", 2, 0)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first attempt", func() bool { store.mu.Lock(); defer store.mu.Unlock(); return store.calls >= 1 })
	store.setFail(nil)
	cancel()
	<-done
	if got := store.got(); len(got) != 2 {
		t.Fatalf("stored %v at shutdown, want both", got)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a journal was written though everything was stored")
	}
}

// blockingStore blocks until its context ends, then refuses the batch.
func blockingStore(ctx context.Context, batch []Event) ([]Event, error) {
	<-ctx.Done()
	return batch, ctx.Err()
}

func TestFlusher_ShutdownStoreBudget(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	b := NewBuffer(testRing)
	f := NewFlusher(b, time.Hour, 0, blockingStore, nil)
	f.SetShutdownBudget(100 * time.Millisecond)
	f.SetJournal(j)
	if err := b.Append(evs("a", 5, 0)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	f.Run(ctx)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("shutdown took %v with a 100ms budget", d)
	}
	if j.Pending() != 5 {
		t.Fatalf("journalled %d events, want 5", j.Pending())
	}
}

// TestFlusher_ShutdownDuringReplayKeepsOrder stops during a replay: the
// store phase only replays journal chunks, the buffer goes after them,
// and the next start stores everything once, journal first.
func TestFlusher_ShutdownDuringReplayKeepsOrder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("old", 4, 0))
	_ = j.Close()

	j = openJ(t, dir)
	b := NewBuffer(testRing)
	store := &recStore{fail: func(ev Event) bool { return ev.Message == "old-2" }}
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Hour, time.Hour)
	f.SetJournal(j)
	if err := b.Append(evs("new", 2, 0)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	waitFor(t, "the first replay attempt", func() bool { return len(store.got()) >= 3 })
	cancel()
	<-done
	if got := store.got(); strings.Join(got, ",") != "old-0,old-1,old-3" {
		t.Fatalf("stored %v before the stop; the buffer must wait for the journal", got)
	}
	_ = j.Close()

	store2 := &recStore{}
	replayAll(t, dir, store2)
	if got := store2.got(); strings.Join(got, ",") != "old-2,new-0,new-1" {
		t.Fatalf("replayed %v, want old-2 then the new events", got)
	}
}

func TestFlusher_ReplaysJournalBeforeBuffer(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("j", 3, 0))
	_ = j.Close()

	j = openJ(t, dir)
	b := NewBuffer(testRing)
	store := &recStore{}
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetJournal(j)
	if err := b.Append(evs("b", 2, 0)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	waitFor(t, "everything stored", func() bool { return len(store.got()) == 5 })
	cancel()
	<-done
	if got := store.got(); strings.Join(got, ",") != "j-0,j-1,j-2,b-0,b-1" {
		t.Fatalf("stored %v, want the journal first", got)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("journal not removed after replay")
	}
}

func TestFlusher_FirstChunkLoadedBeforeRun(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("j", 3, 100))
	_ = j.Close()

	j = openJ(t, dir)
	b := NewBuffer(testRing)
	f := NewFlusher(b, time.Hour, 0, (&recStore{}).flush, nil)
	f.SetJournal(j)
	if f.Held() != 3 {
		t.Fatalf("held %d events after SetJournal, want 3", f.Held())
	}
	var want int64
	for _, ev := range f.held {
		want += EventSize(ev)
	}
	if b.Bytes() != want {
		t.Fatalf("buffer charged %d, want %d", b.Bytes(), want)
	}
}

// TestFlusher_ReplayChunkChargeMovesOnce stores a journal of several
// chunks with partial failures and checks the charge never counts two
// chunks at once and always matches the held events.
func TestFlusher_ReplayChunkChargeMovesOnce(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	ring := int64(8 << 20) // chunks of 2MiB, segments of 1MiB
	j := openJRing(t, dir, ring)
	appendJ(t, j, evs("j", 60, 100<<10)) // about 6MiB
	_ = j.Close()

	j = openJRing(t, dir, ring)
	b := NewBuffer(ring)
	failOnce := map[string]bool{"j-3": true, "j-25": true}
	var mu sync.Mutex
	store := &recStore{fail: func(ev Event) bool {
		mu.Lock()
		defer mu.Unlock()
		if failOnce[ev.Message] {
			delete(failOnce, ev.Message)
			return true
		}
		return false
	}}
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Millisecond, time.Millisecond)
	f.SetJournal(j)
	limit := ring + j.chunkSize
	for b.Bytes() > 0 || j.Pending() > 0 {
		if len(f.held) == 0 {
			break
		}
		var want int64
		for _, ev := range f.held {
			want += EventSize(ev)
		}
		if b.Bytes() != want {
			t.Fatalf("charged %d, held events are %d", b.Bytes(), want)
		}
		if b.Bytes() > limit {
			t.Fatalf("charged %d, over the limit plus a chunk", b.Bytes())
		}
		f.store(context.Background(), f.held)
	}
	assertOnce(t, store.got(), messages(evs("j", 60, 0)))
	if b.Bytes() != 0 {
		t.Fatalf("charge left after the replay: %d", b.Bytes())
	}
}

func TestFlusher_ReplayFailureHolds(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("j", 3, 0))
	_ = j.Close()

	j = openJ(t, dir)
	b := NewBuffer(testRing)
	store := &recStore{fail: func(Event) bool { return true }}
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Hour, time.Hour)
	f.SetJournal(j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	waitFor(t, "a failed attempt", func() bool { store.mu.Lock(); defer store.mu.Unlock(); return store.calls >= 1 })
	if b.Bytes() == 0 {
		t.Fatal("held journal events are not charged to the buffer")
	}
	store.setFail(nil)
	f.Wake()
	waitFor(t, "the replay after Wake", func() bool { return j.Pending() == 0 })
	cancel()
	<-done
	assertOnce(t, store.got(), []string{"j-0", "j-1", "j-2"})
}

func TestJournal_RoundTrip(t *testing.T) {
	big := strings.Repeat("é<>&\"", 128<<10/7)
	cases := []Event{
		{
			Timestamp: time.Date(2026, 12, 10, 1, 2, 3, 456789123, time.UTC),
			Service:   "svc", Level: "warn", Message: big, Host: "h", Source: "src",
			Rest: "raw \xff\xfe invalid utf-8",
			Attributes: map[string]any{
				"n": json.Number("1e+21"), "b": true, "z": nil, "s": "<tag>",
				"a":      []any{json.Number("1"), "x", map[string]any{"k": json.Number("2.5")}},
				"nested": map[string]any{"deep": map[string]any{"v": "ünïcode"}},
			},
		},
		{Timestamp: time.Date(12000, 1, 1, 0, 0, 0, 1, time.UTC), Service: "\xc3", Rest: "{}"},
		{Timestamp: time.Unix(0, 0).UTC(), Attributes: map[string]any{"nan": math.NaN()}},
	}
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, cases)
	_ = j.Close()
	j = openJ(t, dir)
	got, err := j.loadChunk()
	if err != nil || len(got) != len(cases) {
		t.Fatalf("loaded %d events, err %v", len(got), err)
	}
	for i, want := range cases {
		g := got[i]
		// Invalid UTF-8 comes back as U+FFFD (#323), as ingest makes it
		// since; the rest of each string is kept byte for byte.
		want.Service, want.Rest = validUTF8([]byte(want.Service)), validUTF8([]byte(want.RawLine()))
		if !g.Timestamp.Equal(want.Timestamp) {
			t.Errorf("%d: timestamp %v, want %v", i, g.Timestamp, want.Timestamp)
		}
		if g.Service != want.Service || g.Level != want.Level || g.Message != want.Message ||
			g.Host != want.Host || g.Source != want.Source || g.RawLine() != want.RawLine() {
			t.Errorf("%d: core fields changed", i)
		}
		if a, b := EncodeAttributes(g.Attributes), EncodeAttributes(want.Attributes); a != b {
			t.Errorf("%d: attributes %s, want %s", i, a, b)
		}
	}
}

func TestJournal_LargestLegalEvent(t *testing.T) {
	line := strings.Repeat(`"<`, MaxBodyBytes/2)
	ev := Event{Timestamp: time.Now().UTC(), Rest: line, Attributes: map[string]any{"a": strings.Repeat("<", 1<<20)}}
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, []Event{ev})
	_ = j.Close()
	j = openJ(t, dir)
	got, err := j.loadChunk()
	if err != nil || len(got) != 1 || got[0].RawLine() != line {
		t.Fatalf("the 32MiB event did not come back: %d events, err %v", len(got), err)
	}
}

func TestJournal_RecordOverCapDroppedOthersKept(t *testing.T) {
	old := maxRecordBytes
	maxRecordBytes = 4 << 10
	t.Cleanup(func() { maxRecordBytes = old })
	events := evs("e", 3, 0)
	events[1].Rest = strings.Repeat("x", 8<<10)
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	dropped, err := j.Append(events)
	if len(dropped) != 1 || dropped[0].Message != "e-1" || err == nil {
		t.Fatalf("dropped %v, err %v; want e-1 with an error", messages(dropped), err)
	}
	_ = j.Close()
	store := &recStore{}
	replayAll(t, dir, store)
	assertOnce(t, store.got(), []string{"e-0", "e-2"})
}

// storeSome marks events stored through the journal's own bookkeeping,
// as a flusher attempt would.
func storeSome(t *testing.T, j *Journal, chunk []Event, ok func(Event) bool) {
	t.Helper()
	a, err := j.intent(chunk)
	if err != nil {
		t.Fatal(err)
	}
	var un []Event
	for _, ev := range chunk {
		if !ok(ev) {
			un = append(un, ev)
		}
	}
	j.markStored(a, chunk, un)
}

func TestJournal_SeqNotReusedAfterDamageCut(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("a", 10, 0))
	_ = j.Close()

	// Store the top half, then damage the segment at the 6th record, so
	// the cut removes the highest sequence numbers, which the ledger
	// still lists as stored.
	j = openJ(t, dir)
	chunk, _ := j.loadChunk()
	storeSome(t, j, chunk, func(ev Event) bool { return ev.journalSeq > 5 })
	_ = j.Close()
	seg := segFiles(t, dir)[0]
	corruptRecord(t, seg, 5)

	j = openJ(t, dir)
	if j.nextSeq != 11 {
		t.Fatalf("next sequence %d after the cut, want 11", j.nextSeq)
	}
	appendJ(t, j, evs("new", 3, 0))
	_ = j.Close()

	store := &recStore{}
	replayAll(t, dir, store)
	assertOnce(t, store.got(), []string{"a-0", "a-1", "a-2", "a-3", "a-4", "new-0", "new-1", "new-2"})
}

func TestJournal_SeqNotReusedAfterSegmentDeletion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("a", 5, 0))
	appendJ(t, j, evs("b", 5, 0)) // a second stop: its own segment, 6..10
	_ = j.Close()

	// Mark b's segment stored without a's, so the start deletes the
	// newest segment while an older one stays.
	j = openJ(t, dir)
	var bs []Event
	for i, ev := range evs("b", 5, 0) {
		ev.journalSeq = uint64(6 + i)
		bs = append(bs, ev)
	}
	storeSome(t, j, bs, func(Event) bool { return true })
	_ = j.Close()

	j = openJ(t, dir)
	if n := len(segFiles(t, dir)); n != 1 {
		t.Fatalf("%d segments, want b's deleted", n)
	}
	if j.nextSeq != 11 {
		t.Fatalf("next sequence %d after deleting the newest segment, want 11", j.nextSeq)
	}
	appendJ(t, j, evs("c", 2, 0))
	_ = j.Close()

	store := &recStore{}
	replayAll(t, dir, store)
	assertOnce(t, store.got(), append(messages(evs("a", 5, 0)), "c-0", "c-1"))
}

// corruptRecord flips a byte in the payload of segment record k (0-based).
func corruptRecord(t *testing.T, path string, k int) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	off := journalHeaderLen
	for i := 0; i < k; i++ {
		n := int(uint32(data[off+1]) | uint32(data[off+2])<<8 | uint32(data[off+3])<<16 | uint32(data[off+4])<<24)
		off += recordPrefixLen + n
	}
	data[off+recordPrefixLen+20] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestJournal_TruncatedAtEveryOffset(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src")
	j := openJ(t, src)
	appendJ(t, j, evs("e", 4, 3))
	_ = j.Close()
	seg := segFiles(t, src)[0]
	full, _ := os.ReadFile(seg)

	for cut := 0; cut <= len(full); cut++ {
		dir := filepath.Join(t.TempDir(), fmt.Sprintf("c%d", cut))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(seg)), full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing})
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		c, err := j.loadChunk()
		if err != nil {
			t.Fatalf("cut %d: load: %v", cut, err)
		}
		got := messages(c)
		for i, m := range got {
			if m != fmt.Sprintf("e-%d", i) {
				t.Fatalf("cut %d: got %v, not a prefix in order", cut, got)
			}
		}
		if cut%11 != 0 && cut != len(full) {
			_ = j.Close()
			continue
		}
		// An append after the repair is read back after the prefix.
		appendJ(t, j, evs("after", 1, 0))
		_ = j.Close()
		j2, _ := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing})
		var all []string
		for {
			c, _ := j2.loadChunk()
			if len(c) == 0 {
				break
			}
			all = append(all, messages(c)...)
			storeSome(t, j2, c, func(Event) bool { return true })
		}
		if n := len(all); n != len(got)+1 || all[n-1] != "after-0" {
			t.Fatalf("cut %d: after the repair, loaded %v", cut, all)
		}
		_ = j2.Close()
	}
}

func TestJournal_LedgerTruncatedAtEveryOffset(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src")
	j := openJ(t, src)
	appendJ(t, j, evs("e", 6, 0))
	_ = j.Close()
	j = openJ(t, src)
	c, _ := j.loadChunk()
	storeSome(t, j, c[:2], func(Event) bool { return true })
	storeSome(t, j, c[2:4], func(Event) bool { return true })
	_ = j.Close()
	ledger, _ := os.ReadFile(filepath.Join(src, ledgerName))
	seg := segFiles(t, src)[0]
	segData, _ := os.ReadFile(seg)

	for cut := 0; cut <= len(ledger); cut++ {
		dir := filepath.Join(t.TempDir(), fmt.Sprintf("c%d", cut))
		_ = os.MkdirAll(dir, 0o755)
		_ = os.WriteFile(filepath.Join(dir, filepath.Base(seg)), segData, 0o644)
		_ = os.WriteFile(filepath.Join(dir, ledgerName), ledger[:cut], 0o644)
		store := &recStore{}
		replayAll(t, dir, store)
		got := store.got()
		// Whatever the cut keeps of the ledger, e-4 and e-5 are replayed
		// once and nothing is lost; e-0..e-3 at most once.
		seen := map[string]int{}
		for _, g := range got {
			seen[g]++
		}
		for i := 0; i < 6; i++ {
			m := fmt.Sprintf("e-%d", i)
			if i >= 4 && seen[m] != 1 || seen[m] > 1 {
				t.Fatalf("cut %d: %s stored %d times", cut, m, seen[m])
			}
		}
	}
}

func TestJournal_ZeroTailAndShortHeader(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 2, 0))
	_ = j.Close()
	seg := segFiles(t, dir)[0]
	f, _ := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0o644)
	_, _ = f.Write(make([]byte, 4096))
	_ = f.Close()
	// A second segment cut short in its header.
	_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("%020d%s", 99, segmentExt)), []byte("LPJ"), 0o644)

	var discarded int64
	obs := &countObs{}
	j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	discarded = obs.discarded
	if discarded != 0 {
		t.Fatalf("torn writes counted as %d discarded bytes", discarded)
	}
	if j.Pending() != 2 {
		t.Fatalf("pending %d, want 2", j.Pending())
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "*.damaged-*")); len(m) != 0 {
		t.Fatalf("torn writes set aside as damage: %v", m)
	}
	_ = j.Close()
}

type countObs struct {
	mu                 sync.Mutex
	replayed, inDoubt  int
	discarded, pending int64
	lost               int64
}

func (o *countObs) JournalReplayed(n int)    { o.mu.Lock(); o.replayed += n; o.mu.Unlock() }
func (o *countObs) JournalPending(n int64)   { o.mu.Lock(); o.pending = n; o.mu.Unlock() }
func (o *countObs) JournalBytes(int64)       {}
func (o *countObs) JournalInDoubt(n int)     { o.mu.Lock(); o.inDoubt += n; o.mu.Unlock() }
func (o *countObs) JournalDiscarded(b int64) { o.mu.Lock(); o.discarded += b; o.mu.Unlock() }
func (o *countObs) JournalLost(n int64)      { o.mu.Lock(); o.lost += n; o.mu.Unlock() }

func TestJournal_DamagedSegment(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJRing(t, dir, 8<<20)
	appendJ(t, j, evs("e", 30, 100<<10)) // three segments of about 1MiB
	_ = j.Close()
	segs := segFiles(t, dir)
	if len(segs) < 2 {
		t.Fatalf("%d segments, want several", len(segs))
	}
	corruptRecord(t, segs[0], 2)
	obs := &countObs{}
	j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: 8 << 20, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	if obs.discarded == 0 {
		t.Fatal("damage not counted")
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "*.damaged-*")); len(m) != 1 {
		t.Fatalf("damaged copies %v, want one", m)
	}
	_ = j.Close()
	store := &recStore{}
	replayAll(t, dir, store)
	got := store.got()
	if got[0] != "e-0" || got[1] != "e-1" {
		t.Fatalf("replayed %v, want e-0, e-1 first", got[:2])
	}
	// The later segments are read in full.
	if got[len(got)-1] != "e-29" {
		t.Fatalf("last replayed %s, want e-29", got[len(got)-1])
	}
}

func TestJournal_BadSegmentHeader(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJRing(t, dir, 8<<20)
	appendJ(t, j, evs("e", 30, 100<<10))
	_ = j.Close()
	segs := segFiles(t, dir)
	data, _ := os.ReadFile(segs[0])
	data[30] ^= 0xff
	_ = os.WriteFile(segs[0], data, 0o644)
	store := &recStore{}
	replayAll(t, dir, store)
	got := store.got()
	if len(got) == 0 || got[0] == "e-0" || got[len(got)-1] != "e-29" {
		t.Fatalf("replayed %d events; want the first segment set aside and the rest replayed", len(got))
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "*.damaged-*")); len(m) != 1 {
		t.Fatalf("damaged copies %v, want one", m)
	}
}

func TestJournal_DamageKeepsLedger(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 6, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	storeSome(t, j, c, func(ev Event) bool { return ev.journalSeq <= 2 })
	_ = j.Close()
	corruptRecord(t, segFiles(t, dir)[0], 4)
	store := &recStore{}
	replayAll(t, dir, store)
	assertOnce(t, store.got(), []string{"e-2", "e-3"})
}

// TestJournal_DamagedLedgerCutAndAppended damages the ledger, opens it
// (cut at the damage), appends records, and checks they are read.
func TestJournal_DamagedLedgerCutAndAppended(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 6, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	storeSome(t, j, c[:2], func(Event) bool { return true })
	_ = j.Close()
	lp := filepath.Join(dir, ledgerName)
	data, _ := os.ReadFile(lp)
	data[len(data)-3] ^= 0xff // inside the last record
	_ = os.WriteFile(lp, data, 0o644)

	obs := &countObs{}
	j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	if obs.discarded == 0 {
		t.Fatal("ledger damage not counted")
	}
	c, _ = j.loadChunk()
	// e-0 and e-1's STORED was cut, so they are pending again.
	if len(c) != 6 {
		t.Fatalf("pending %v, want all six", messages(c))
	}
	storeSome(t, j, c, func(ev Event) bool { return ev.journalSeq <= 4 })
	_ = j.Close()
	j = openJ(t, dir)
	c, _ = j.loadChunk()
	if strings.Join(messages(c), ",") != "e-4,e-5" {
		t.Fatalf("after the appended STORED, pending %v, want e-4,e-5", messages(c))
	}
}

func TestJournal_FailedAttemptNotInDoubt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 3, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	storeSome(t, j, c, func(Event) bool { return false })
	_ = j.Close()
	obs := &countObs{}
	if _, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, Observer: obs}); err != nil {
		t.Fatal(err)
	}
	if obs.inDoubt != 0 {
		t.Fatalf("a failed attempt reported %d events in doubt", obs.inDoubt)
	}
}

func TestJournal_InDoubtAfterIntentOnly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 3, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	if _, err := j.intent(c); err != nil {
		t.Fatal(err)
	}
	_ = j.Close()
	obs := &countObs{}
	if _, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, Observer: obs}); err != nil {
		t.Fatal(err)
	}
	if obs.inDoubt != 3 {
		t.Fatalf("in doubt %d, want 3", obs.inDoubt)
	}
}

func TestJournal_LedgerBounded(t *testing.T) {
	old := ledgerRewriteBytes
	ledgerRewriteBytes = 16 << 10
	t.Cleanup(func() { ledgerRewriteBytes = old })
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 2000, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	// A fragmented partial store, then many failed attempts.
	storeSome(t, j, c, func(ev Event) bool { return ev.journalSeq%2 == 0 })
	var held []Event
	for _, ev := range c {
		if ev.journalSeq%2 == 1 {
			held = append(held, ev)
		}
	}
	st, _ := os.Stat(filepath.Join(dir, ledgerName))
	before := st.Size()
	const attempts = 500
	for i := 0; i < attempts; i++ {
		storeSome(t, j, held, func(Event) bool { return false })
	}
	_ = j.Close()
	st, _ = os.Stat(filepath.Join(dir, ledgerName))
	if per := (st.Size() - before) / attempts; per > 64 {
		t.Fatalf("a failed attempt on 1,000 fragmented events costs %d ledger bytes, want O(1)", per)
	}
	j = openJ(t, dir)
	next := j.nextAttempt
	st, _ = os.Stat(filepath.Join(dir, ledgerName))
	if st.Size() > ledgerRewriteBytes {
		t.Fatalf("ledger %d bytes after the startup rewrite", st.Size())
	}
	_ = j.Close()
	j = openJ(t, dir)
	if j.nextAttempt != next {
		t.Fatalf("next attempt %d after the rewrite, want %d", j.nextAttempt, next)
	}
	c, _ = j.loadChunk()
	if len(c) != 1000 {
		t.Fatalf("pending %d after the rewrite, want 1000", len(c))
	}
}

func TestJournal_FullyStoredSegmentsDeleted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	ring := int64(8 << 20)
	j := openJRing(t, dir, ring)
	appendJ(t, j, evs("e", 30, 100<<10))
	_ = j.Close()
	j = openJRing(t, dir, ring)
	before := len(segFiles(t, dir))
	if before < 2 {
		t.Fatalf("%d segments, want several", before)
	}
	hi := j.segs[0].hi()
	for {
		c, _ := j.loadChunk()
		if len(c) == 0 {
			t.Fatal("ran out of chunks")
		}
		if c[len(c)-1].journalSeq > hi {
			t.Fatalf("chunk ends at %d, past the first segment's last event %d", c[len(c)-1].journalSeq, hi)
		}
		storeSome(t, j, c, func(Event) bool { return true })
		if c[len(c)-1].journalSeq == hi {
			break
		}
	}
	if n := len(segFiles(t, dir)); n != before-1 {
		t.Fatalf("%d segments after storing the first, want %d", n, before-1)
	}
}

// TestJournal_CapCountsSegments stops during a partial replay: stored
// records still on disk are at most one segment, so the cap still takes
// a full buffer's worth of new events.
func TestJournal_CapCountsSegments(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	ring := int64(8 << 20)
	j := openJRing(t, dir, ring)
	big := evs("a", 200, 100<<10) // past 2 × ring plus a segment: the cap
	dropped, _ := j.Append(big)
	if len(dropped) == 0 {
		t.Fatal("the cap did not drop anything past 2 × the ring buffer")
	}
	for i, ev := range dropped {
		if ev.Message != big[len(big)-len(dropped)+i].Message {
			t.Fatalf("dropped %s, want the newest", ev.Message)
		}
	}
	_ = j.Close()
	j = openJRing(t, dir, ring)
	// Replay one chunk in part, then most of the journal.
	for k := 0; k < 4; k++ {
		c, _ := j.loadChunk()
		storeSome(t, j, c, func(Event) bool { return true })
	}
	c, _ := j.loadChunk()
	storeSome(t, j, c, func(ev Event) bool { return ev.journalSeq != c[0].journalSeq })
	var storedOnDisk int64
	for _, s := range j.segs {
		if j.stored.countIn(s.lo, s.hi()) > 0 {
			storedOnDisk += s.size
		}
	}
	if storedOnDisk > j.segBytes+int64(recordPrefixLen+(100<<10)+200) {
		t.Fatalf("segments holding stored records total %d bytes, over one segment (%d)", storedOnDisk, j.segBytes)
	}
}

// failFile fails writes after n bytes.
type failFile struct {
	*os.File
	left int
}

func (f *failFile) Write(p []byte) (int, error) {
	if len(p) > f.left {
		n, _ := f.File.Write(p[:f.left])
		f.left = 0
		return n, errors.New("no space left on device")
	}
	f.left -= len(p)
	return f.File.Write(p)
}

func TestJournal_WriteErrorKeepsPrefix(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	j.create = func(path string) (journalFile, error) {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		return &failFile{File: f, left: 3000}, nil
	}
	events := evs("e", 20, 200)
	dropped, err := j.Append(events)
	if err == nil || len(dropped) == 0 || len(dropped) == len(events) {
		t.Fatalf("dropped %d with err %v; want a prefix written", len(dropped), err)
	}
	written := len(events) - len(dropped)
	_ = j.Close()
	store := &recStore{}
	replayAll(t, dir, store)
	assertOnce(t, store.got(), messages(events[:written]))
}

func TestJournal_RemoveOrder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 2, 0))
	_ = j.Close()
	j = openJ(t, dir)
	c, _ := j.loadChunk()
	var sawLedgerOnly bool
	j.hooks.betweenRemove = func() {
		_, lerr := os.Stat(filepath.Join(dir, ledgerName))
		sawLedgerOnly = lerr == nil && len(segFiles(t, dir)) == 0
	}
	storeSome(t, j, c, func(Event) bool { return true })
	j.finish()
	if !sawLedgerOnly {
		t.Fatal("the ledger was not the last file removed")
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("journal directory left after removal")
	}
}

func TestJournal_IDMismatchNewestWins(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("old", 2, 0))
	_ = j.Close()
	other := filepath.Join(t.TempDir(), "other")
	j2 := openJ(t, other)
	j2.nextSeq = 50
	appendJ(t, j2, evs("new", 2, 0))
	_ = j2.Close()
	for _, p := range segFiles(t, other) {
		data, _ := os.ReadFile(p)
		_ = os.WriteFile(filepath.Join(dir, filepath.Base(p)), data, 0o644)
	}
	store := &recStore{}
	replayAll(t, dir, store)
	assertOnce(t, store.got(), []string{"new-0", "new-1"})
}

func TestJournal_EmptyDirectoryIsEmptyJournal(t *testing.T) {
	j := openJ(t, filepath.Join(t.TempDir(), "missing"))
	if j.Pending() != 0 {
		t.Fatal("pending in a missing journal")
	}
	c, err := j.loadChunk()
	if err != nil || len(c) != 0 {
		t.Fatalf("chunk %d, err %v", len(c), err)
	}
}

// TestFlusher_SignalDuringStoreKeepsOutcome is a guard: a store whose
// commit is under way when Logpond is told to stop reports its outcome,
// and what it stored is not journalled.
func TestFlusher_SignalDuringStoreKeepsOutcome(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	b := NewBuffer(testRing)
	inCommit, finish := make(chan struct{}), make(chan struct{})
	var once sync.Once
	store := func(_ context.Context, batch []Event) ([]Event, error) {
		once.Do(func() { close(inCommit); <-finish })
		return nil, nil
	}
	f := NewFlusher(b, time.Millisecond, 0, store, nil)
	f.SetJournal(j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if err := b.Append(evs("a", 3, 0)); err != nil {
		t.Fatal(err)
	}
	<-inCommit
	cancel()
	close(finish)
	<-done
	if j.Pending() != 0 {
		t.Fatalf("%d stored events were journalled", j.Pending())
	}
}

// undecodableRecord breaks the attributes JSON of record k in path and
// fixes its checksum, so the file reads back whole but the record does
// not decode.
func undecodableRecord(t *testing.T, path string, k int) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	off := journalHeaderLen
	for i := 0; i < k; i++ {
		n := int(binary.LittleEndian.Uint32(data[off+1 : off+5]))
		off += recordPrefixLen + n
	}
	n := int(binary.LittleEndian.Uint32(data[off+1 : off+5]))
	payload := data[off+recordPrefixLen : off+recordPrefixLen+n]
	i := bytes.Index(payload, []byte(`{"k":`))
	if i < 0 {
		t.Fatal("no attributes in the record")
	}
	payload[i] = '['
	c := crc32.Update(0, crcTable, data[off:off+5])
	c = crc32.Update(c, crcTable, payload)
	binary.LittleEndian.PutUint32(data[off+5:off+9], c)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// replayWith runs a flusher over store and the journal in dir until
// nothing is pending, with events appended to the buffer once it runs,
// and returns the observer. before runs once the journal is open and
// before the flusher loads it; during once the flusher runs.
func replayWith(t *testing.T, dir string, store *recStore, newer []Event, before, during func()) *countObs {
	t.Helper()
	obs := &countObs{}
	j, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: 8 << 20, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	if before != nil {
		before()
	}
	b := NewBuffer(testRing)
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Millisecond, 5*time.Millisecond)
	f.SetJournal(j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if len(newer) > 0 {
		if err := b.Append(newer); err != nil {
			t.Fatal(err)
		}
	}
	if during != nil {
		during()
	}
	waitFor(t, "the journal and the buffer to be stored", func() bool { return j.Pending() == 0 && b.Len() == 0 })
	cancel()
	<-done
	return obs
}

func attrEvs(prefix string, n, pad int) []Event {
	out := evs(prefix, n, pad)
	for i := range out {
		out[i].Attributes = map[string]any{"k": i}
	}
	return out
}

// A record that does not decode sets aside its own segment only; the
// segments after it replay, and its events are counted as lost.
func TestJournal_UndecodableSegmentKeepsLaterOnes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJRing(t, dir, 8<<20)
	all := attrEvs("e", 30, 100<<10) // about three 1MiB segments
	appendJ(t, j, all)
	_ = j.Close()
	segs := segFiles(t, dir)
	if len(segs) < 2 {
		t.Fatalf("%d segments, want several", len(segs))
	}
	undecodableRecord(t, segs[0], 1)
	store := &recStore{}
	obs := replayWith(t, dir, store, nil, nil, nil)
	if obs.lost == 0 || obs.lost >= int64(len(all)) {
		t.Fatalf("lost %d events, want the first segment's", obs.lost)
	}
	want := messages(all[obs.lost:])
	if got := store.got(); !slices.Equal(got, want) {
		t.Fatalf("stored %v, want every event after the first segment %v", got, want)
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "*.damaged-*")); len(m) != 1 {
		t.Fatalf("set aside %v, want the first segment only", m)
	}
}

// A segment that cannot be opened for a while is kept and retried;
// newer events wait behind it and nothing is lost.
func TestJournal_TemporaryReadErrorRetried(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads files without permission")
	}
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	all := evs("e", 5, 10)
	appendJ(t, j, all)
	_ = j.Close()
	seg := segFiles(t, dir)[0]
	old := maxJournalReadFailures
	maxJournalReadFailures = 1 << 20 // however slow the machine, never give up here
	t.Cleanup(func() { maxJournalReadFailures = old })
	store := &recStore{}
	newer := evs("n", 3, 10)
	obs := replayWith(t, dir, store, newer, func() {
		// OpenJournal has read the segment; now it cannot be opened.
		if err := os.Chmod(seg, 0); err != nil {
			t.Fatal(err)
		}
	}, func() {
		time.Sleep(20 * time.Millisecond) // several retries
		if got := store.got(); len(got) != 0 {
			t.Errorf("stored %v while the journal could not be read", got)
		}
		if err := os.Chmod(seg, 0o644); err != nil {
			t.Fatal(err)
		}
	})
	if obs.lost != 0 {
		t.Fatalf("lost %d events", obs.lost)
	}
	want := append(messages(all), messages(newer)...)
	if got := store.got(); !slices.Equal(got, want) {
		t.Fatalf("stored %v, want %v", got, want)
	}
}

// A segment that keeps failing to open is given up after a few tries, so
// ingest does not wait on it for ever; its events are counted as lost.
func TestJournal_PersistentReadErrorSetAside(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads files without permission")
	}
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	appendJ(t, j, evs("e", 5, 10))
	_ = j.Close()
	seg := segFiles(t, dir)[0]
	store := &recStore{}
	newer := evs("n", 3, 10)
	obs := replayWith(t, dir, store, newer, func() {
		if err := os.Chmod(seg, 0); err != nil {
			t.Fatal(err)
		}
	}, nil)
	if obs.lost != 5 {
		t.Fatalf("lost %d events, want 5", obs.lost)
	}
	if got := store.got(); !slices.Equal(got, messages(newer)) {
		t.Fatalf("stored %v, want only the newer events", got)
	}
}

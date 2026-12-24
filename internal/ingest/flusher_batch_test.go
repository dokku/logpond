package ingest

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// #381: the flusher's drains are capped, so a backlog is stored in
// bounded transactions.

// batchStore stores every batch, records each batch's size and bytes,
// and can be slowed down or made to fail.
type batchStore struct {
	mu      sync.Mutex
	stored  []string
	sizes   []int
	bytes   []int64
	delay   time.Duration
	failing bool
	calls   int
	// during runs at the start of each call, outside the lock.
	during func()
}

func (s *batchStore) flush(ctx context.Context, batch []Event) ([]Event, error) {
	if s.during != nil {
		s.during()
	}
	s.mu.Lock()
	d := s.delay
	s.mu.Unlock()
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return batch, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.failing {
		return batch, fmt.Errorf("disk on fire")
	}
	var n int64
	for _, ev := range batch {
		s.stored = append(s.stored, ev.Message)
		n += EventSize(ev)
	}
	s.sizes = append(s.sizes, len(batch))
	s.bytes = append(s.bytes, n)
	return nil, nil
}

func (s *batchStore) snapshot() (stored []string, sizes []int, bytes []int64, calls int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.stored...), append([]int(nil), s.sizes...), append([]int64(nil), s.bytes...), s.calls
}

func runFlusher(t *testing.T, f *Flusher) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return stop
}

func TestBuffer_DrainBytesCaps(t *testing.T) {
	b := NewBuffer(1 << 30)
	in := evs("e", 10, 100)
	if err := b.Append(in); err != nil {
		t.Fatal(err)
	}
	one := EventSize(in[0])

	// The byte cap stops before the event that would pass it.
	got, more := b.DrainBytes(100, 3*one+one/2)
	if fmt.Sprint(messages(got)) != "[e-0 e-1 e-2]" || !more {
		t.Fatalf("drained %v more=%v, want e-0..e-2 and more", messages(got), more)
	}
	if b.Bytes() != 7*one {
		t.Fatalf("buffer holds %d bytes, want %d", b.Bytes(), 7*one)
	}
	// The count cap.
	got, more = b.DrainBytes(2, 1<<30)
	if fmt.Sprint(messages(got)) != "[e-3 e-4]" || !more {
		t.Fatalf("drained %v more=%v, want e-3 e-4 and more", messages(got), more)
	}
	// An event over the byte cap still drains, alone.
	got, more = b.DrainBytes(100, 1)
	if fmt.Sprint(messages(got)) != "[e-5]" || !more {
		t.Fatalf("drained %v more=%v, want e-5 alone and more", messages(got), more)
	}
	// Taking the rest is not "more", whatever the caps.
	got, more = b.DrainBytes(4, 4*one)
	if len(got) != 4 || more {
		t.Fatalf("drained %d more=%v, want the last 4 and no more", len(got), more)
	}
	if b.Bytes() != 0 || b.Len() != 0 {
		t.Fatalf("buffer not empty: %d events, %d bytes", b.Len(), b.Bytes())
	}
}

// A backlog over the caps is stored in several batches, each within
// both caps, in order and once, with no tick to drive it.
func TestFlusher_BacklogDrainsInCappedBatches(t *testing.T) {
	in := evs("e", 100, 200)
	one := EventSize(in[0])
	b := NewBuffer(1 << 30)
	if err := b.Append(in); err != nil {
		t.Fatal(err)
	}
	store := &batchStore{}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	capBytes := 10*one + 50 // names grow by a few bytes
	f.SetBatch(15, capBytes)
	runFlusher(t, f)
	f.Wake() // stands in for the first tick; nothing is held, so only the self-signal goes on
	b.signal()
	waitFor(t, "the backlog to drain", func() bool { s, _, _, _ := store.snapshot(); return len(s) == 100 })
	stored, sizes, bytes, _ := store.snapshot()
	assertOnce(t, stored, messages(in))
	if strings.Join(stored, ",") != strings.Join(messages(in), ",") {
		t.Fatalf("stored out of order: %v", stored)
	}
	for i := range sizes {
		if sizes[i] > 15 || bytes[i] > capBytes {
			t.Fatalf("batch %d holds %d events, %d bytes; caps 15 and %d", i, sizes[i], bytes[i], capBytes)
		}
	}
	if len(sizes) != 10 {
		t.Fatalf("stored in %d batches, want 10 of 10 events", len(sizes))
	}
}

// Finding 1 of the plan review: a drain that took everything does not
// signal another, however much was appended while it was stored, so a
// healthy one-second commit is not split.
func TestFlusher_NoSplitWithoutBacklog(t *testing.T) {
	b := NewBuffer(1 << 30)
	store := &batchStore{delay: 50 * time.Millisecond}
	var n atomic.Int64
	store.during = func() {
		// A producer appends while each store runs.
		k := n.Add(1)
		_ = b.Append(evs(fmt.Sprintf("p%d", k), 3, 10))
	}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	f.SetBatch(1000, 1<<30)
	runFlusher(t, f)
	if err := b.Append(evs("first", 5, 10)); err != nil {
		t.Fatal(err)
	}
	b.signal()
	waitFor(t, "the first store", func() bool { _, _, _, c := store.snapshot(); return c >= 1 })
	time.Sleep(300 * time.Millisecond)
	if _, _, _, calls := store.snapshot(); calls != 1 {
		t.Fatalf("%d stores, want 1: a drain that took everything signalled another", calls)
	}
	if b.Len() != 3 {
		t.Fatalf("buffer holds %d events, want the 3 appended during the store", b.Len())
	}
}

// A Wake and a stop are served within one batch of a large capped
// backlog, not after it drains.
func TestFlusher_BacklogLeavesTurnsForWakeAndStop(t *testing.T) {
	b := NewBuffer(1 << 30)
	if err := b.Append(evs("e", 400, 10)); err != nil {
		t.Fatal(err)
	}
	store := &batchStore{delay: 20 * time.Millisecond}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	f.SetBatch(10, 1<<30)
	f.SetShutdownBudget(time.Millisecond)
	stop := runFlusher(t, f)
	b.signal()
	waitFor(t, "two batches", func() bool { _, s, _, _ := store.snapshot(); return len(s) >= 2 })
	start := time.Now()
	stop()
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("stop took %v with a backlog; want about one batch", d)
	}
	if _, sizes, _, _ := store.snapshot(); len(sizes) >= 40 {
		t.Fatalf("the whole backlog drained before the stop was served")
	}
}

// A held batch is retried (and a Wake served) between capped batches.
func TestFlusher_WakeServedWithinOneBatch(t *testing.T) {
	b := NewBuffer(1 << 30)
	store := &batchStore{failing: true}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	f.SetBatch(10, 1<<30)
	f.SetRetry(time.Hour, time.Hour)
	runFlusher(t, f)
	if err := b.Append(evs("e", 400, 10)); err != nil {
		t.Fatal(err)
	}
	b.signal()
	waitFor(t, "the first attempt", func() bool { _, _, _, c := store.snapshot(); return c >= 1 })
	store.mu.Lock()
	store.failing = false
	store.delay = 20 * time.Millisecond
	store.mu.Unlock()
	f.Wake()
	waitFor(t, "the held batch", func() bool { s, _, _, _ := store.snapshot(); return len(s) >= 10 })
	stored, _, _, _ := store.snapshot()
	if strings.Join(stored[:10], ",") != strings.Join(messages(evs("e", 10, 10)), ",") {
		t.Fatalf("first stored %v, want the held batch e-0..e-9 first", stored[:10])
	}
	waitFor(t, "the rest", func() bool { s, _, _, _ := store.snapshot(); return len(s) == 400 })
	stored, _, _, _ = store.snapshot()
	assertOnce(t, stored, messages(evs("e", 400, 10)))
}

// A store that always fails makes one attempt per backoff, capped
// backlog or not: no busy loop through the self-signal.
func TestFlusher_NoBusyLoopWhenStoreFails(t *testing.T) {
	b := NewBuffer(1 << 30)
	if err := b.Append(evs("e", 400, 10)); err != nil {
		t.Fatal(err)
	}
	store := &batchStore{failing: true}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	f.SetBatch(10, 1<<30)
	f.SetRetry(50*time.Millisecond, 50*time.Millisecond)
	runFlusher(t, f)
	b.signal()
	time.Sleep(330 * time.Millisecond)
	if _, _, _, calls := store.snapshot(); calls < 3 || calls > 9 {
		t.Fatalf("%d store attempts in 330ms at a 50ms backoff, want about 7", calls)
	}
}

// A capped batch that fails partway is held and retried before the next
// chunk; everything is stored in the accepted order, once.
func TestFlusher_CappedFailureKeepsOrder(t *testing.T) {
	b := NewBuffer(1 << 30)
	in := evs("e", 50, 10)
	if err := b.Append(in); err != nil {
		t.Fatal(err)
	}
	store := &flakyStore{failing: true, storeFirst: 3}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	f.SetBatch(10, 1<<30)
	f.SetRetry(5*time.Millisecond, 5*time.Millisecond)
	runFlusher(t, f)
	b.signal()
	waitFor(t, "the first attempt", func() bool { _, c := store.snapshot(); return c >= 1 })
	store.set(false)
	waitFor(t, "everything", func() bool { s, _ := store.snapshot(); return len(s) == 50 })
	stored, _ := store.snapshot()
	if strings.Join(stored, ",") != strings.Join(messages(in), ",") {
		t.Fatalf("stored %v, want the accepted order", stored)
	}
}

// A capped batch that is all dead-lettered still lets the backlog go on.
func TestFlusher_AllDeadLetteredBatchGoesOn(t *testing.T) {
	store := &poisonStore{}
	f, b, _, dc, _ := isoFlusher(t, store, 1<<30)
	f.interval = time.Hour
	f.SetBatch(4, 1<<30)
	marks := map[int]string{0: "K", 1: "K", 2: "K", 3: "K"}
	in := msgs(20, marks)
	if err := b.Append(in); err != nil {
		t.Fatal(err)
	}
	runFlusher(t, f)
	b.signal()
	waitFor(t, "the rest to be stored", func() bool { s, _ := store.got(); return len(s) == 16 })
	if dc.total() != 4 {
		t.Fatalf("%d set aside, want the 4 known rows", dc.total())
	}
	if b.Len() != 0 {
		t.Fatalf("%d events left behind", b.Len())
	}
	stored, _ := store.got()
	want := without(in, func(ev Event) bool { return strings.HasPrefix(ev.Message, "K") })
	if strings.Join(stored, ",") != strings.Join(want, ",") {
		t.Fatalf("stored %v, want %v", stored, want)
	}
}

// Under a slow store, ingest is refused past the limit, and the buffer
// plus the batch being stored never hold more than the limit and one
// batch (before #381, a drain freed the whole buffer, so up to twice the
// limit).
func TestFlusher_CappedBackpressure(t *testing.T) {
	one := EventSize(evs("x", 1, 100)[0])
	limit := 100 * one
	capBytes := 10 * one
	b := NewBuffer(limit)
	var inFlight atomic.Int64
	var worst atomic.Int64
	store := &batchStore{delay: 20 * time.Millisecond}
	inner := store.flush
	fn := func(ctx context.Context, batch []Event) ([]Event, error) {
		var n int64
		for _, ev := range batch {
			n += EventSize(ev)
		}
		inFlight.Store(n)
		defer inFlight.Store(0)
		return inner(ctx, batch)
	}
	f := NewFlusher(b, time.Hour, 0, fn, nil)
	f.SetBatch(0, capBytes)
	runFlusher(t, f)

	var refused atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := b.Append(evs(fmt.Sprintf("p%d", i), 1, 100)); err == ErrBufferFull {
				refused.Add(1)
				time.Sleep(time.Millisecond)
			}
			if held := b.Bytes() + inFlight.Load(); held > worst.Load() {
				worst.Store(held)
			}
		}
	}()
	time.Sleep(400 * time.Millisecond)
	close(stop)
	wg.Wait()
	if refused.Load() == 0 {
		t.Fatalf("no append refused under a slow store")
	}
	if w := worst.Load(); w > limit+capBytes {
		t.Fatalf("buffer plus in-flight batch reached %d bytes, want at most %d", w, limit+capBytes)
	}
}

// A stop with a backlog the budget cannot store journals the rest in
// order, and the next start replays it, in capped chunks, before newer
// events.
func TestFlusher_CappedStopJournalsRestInOrder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	j := openJ(t, dir)
	b := NewBuffer(testRing)
	in := evs("a", 60, 10)
	if err := b.Append(in); err != nil {
		t.Fatal(err)
	}
	store := &batchStore{delay: 30 * time.Millisecond}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	f.SetBatch(10, 1<<30)
	f.SetJournal(j)
	f.SetShutdownBudget(50 * time.Millisecond)
	stop := runFlusher(t, f)
	b.signal()
	waitFor(t, "a batch", func() bool { _, s, _, _ := store.snapshot(); return len(s) >= 1 })
	stop()
	first, _, _, _ := store.snapshot()
	_ = j.Close()

	// The next start: a journal with chunk caps, and a newer event
	// buffered before the flusher runs.
	j2, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, ChunkEvents: 7})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j2.Close() })
	b2 := NewBuffer(testRing)
	store2 := &batchStore{}
	f2 := NewFlusher(b2, time.Millisecond, 0, store2.flush, nil)
	f2.SetBatch(10, 1<<30)
	f2.SetJournal(j2)
	if err := b2.Append(evs("new", 1, 10)); err != nil {
		t.Fatal(err)
	}
	runFlusher(t, f2)
	waitFor(t, "the replay", func() bool { s, _, _, _ := store2.snapshot(); return len(s) == len(in)-len(first)+1 })
	second, sizes, _, _ := store2.snapshot()
	all := append(append([]string(nil), first...), second...)
	want := append(messages(in), "new-0")
	if strings.Join(all, ",") != strings.Join(want, ",") {
		t.Fatalf("stored %v, want %v", all, want)
	}
	for i, n := range sizes[:len(sizes)-1] {
		if n > 7 {
			t.Fatalf("replay chunk %d held %d events, want at most 7", i, n)
		}
	}
}

func TestJournal_ChunkCaps(t *testing.T) {
	in := evs("j", 50, 100)
	one := EventSize(in[0])

	for _, tc := range []struct {
		name   string
		events int
		bytes  int64
		max    int
	}{
		{"events", 6, 0, 6},
		{"bytes", 0, 4*one + one/2, 4},
		{"both", 6, 4*one + one/2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "ingest-journal")
			j := openJ(t, dir)
			appendJ(t, j, in)
			_ = j.Close()
			jj, err := OpenJournal(JournalOptions{Dir: dir, RingBufferBytes: testRing, ChunkEvents: tc.events, ChunkBytes: tc.bytes})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for {
				chunk, err := jj.loadChunk()
				if err != nil {
					t.Fatal(err)
				}
				if len(chunk) == 0 {
					break
				}
				if len(chunk) > tc.max {
					t.Fatalf("chunk of %d events, want at most %d", len(chunk), tc.max)
				}
				got = append(got, messages(chunk)...)
				storeSome(t, jj, chunk, func(Event) bool { return true })
			}
			_ = jj.Close()
			if strings.Join(got, ",") != strings.Join(messages(in), ",") {
				t.Fatalf("loaded %v, want every event once in order", got)
			}
		})
	}
}

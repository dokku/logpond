package ingest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// flakyStore is a FlushFunc that refuses every event while failing is
// set, except the first storeFirst events of the first batch it sees,
// and records what it stored.
type flakyStore struct {
	mu         sync.Mutex
	failing    bool
	storeFirst int
	stored     []string
	calls      int
}

func (s *flakyStore) flush(_ context.Context, batch []Event) ([]Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if !s.failing {
		for _, ev := range batch {
			s.stored = append(s.stored, ev.Message)
		}
		return nil, nil
	}
	n := min(s.storeFirst, len(batch))
	s.storeFirst = 0
	for _, ev := range batch[:n] {
		s.stored = append(s.stored, ev.Message)
	}
	return batch[n:], errors.New("disk on fire")
}

func (s *flakyStore) set(failing bool) {
	s.mu.Lock()
	s.failing = failing
	s.mu.Unlock()
}

func (s *flakyStore) snapshot() ([]string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.stored...), s.calls
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func named(names ...string) []Event {
	out := make([]Event, len(names))
	for i, n := range names {
		out[i] = Event{Message: n}
	}
	return out
}

// TestFlusher_RetriesFailedBatch guards #165: a batch the store refuses
// is held, charged to the buffer so ingest backs off, retried only for
// the events not stored, and stored exactly once when the store
// recovers.
func TestFlusher_RetriesFailedBatch(t *testing.T) {
	b := NewBuffer(4 * EventSize(Event{Message: "a"}))
	store := &flakyStore{failing: true, storeFirst: 1}
	f := NewFlusher(b, 10*time.Millisecond, 0, store.flush, nil)
	f.SetRetry(5*time.Millisecond, 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()

	if err := b.Append(named("a", "b", "c")); err != nil {
		t.Fatalf("append: %v", err)
	}
	waitFor(t, "a few retries", func() bool { _, calls := store.snapshot(); return calls >= 3 })
	// "a" is stored; "b" and "c" are held and charged against the limit.
	if got := b.Bytes(); got != 2*EventSize(Event{Message: "b"}) {
		t.Errorf("buffer holds %d bytes while two events are held, want %d", got, 2*EventSize(Event{Message: "b"}))
	}
	if err := b.Append(named("d", "e", "f")); !errors.Is(err, ErrBufferFull) {
		t.Errorf("append while events are held: %v, want ErrBufferFull", err)
	}
	if err := b.Append(named("d")); err != nil {
		t.Fatalf("append within the limit: %v", err)
	}

	store.set(false)
	waitFor(t, "everything stored", func() bool { got, _ := store.snapshot(); return len(got) == 4 })
	cancel()
	<-done

	got, _ := store.snapshot()
	want := []string{"a", "b", "c", "d"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("stored %v, want %v in order", got, want)
		}
	}
	if b.Bytes() != 0 {
		t.Errorf("buffer still charges %d bytes", b.Bytes())
	}
}

// TestFlusher_RetryNeverDoublesHeldCharge guards #220: a retry that
// fails again moves the buffer's charge from the old held events to the
// new ones in one step, so readers never see both charged at once.
func TestFlusher_RetryNeverDoublesHeldCharge(t *testing.T) {
	b := NewBuffer(1 << 20)
	store := &flakyStore{failing: true, storeFirst: 1}
	paused, resume := make(chan int, 1), make(chan struct{})
	var calls int
	flush := func(ctx context.Context, batch []Event) ([]Event, error) {
		// Only the flusher goroutine calls this, so calls needs no lock.
		calls++
		if calls == 2 {
			// The first retry: the held events are charged once and
			// nothing else moves the charge until this returns.
			paused <- len(batch)
			<-resume
		}
		return store.flush(ctx, batch)
	}
	f := NewFlusher(b, time.Hour, 0, flush, nil)
	f.SetRetry(100*time.Microsecond, 100*time.Microsecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	var resumeOnce sync.Once
	unpause := func() { resumeOnce.Do(func() { close(resume) }) }
	defer func() { unpause(); cancel(); <-done }()

	if err := b.Append(named("a", "b", "c")); err != nil {
		t.Fatalf("append: %v", err)
	}
	b.signal()
	var held int
	select {
	case held = <-paused:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for the first retry")
	}
	charged := b.Bytes()
	unpause()
	if held != 2 {
		t.Fatalf("retrying %d held events, want 2", held)
	}
	if charged == 0 {
		t.Fatalf("held events are not charged to the buffer")
	}

	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := b.Bytes(); got > charged {
			t.Fatalf("buffer charged %d bytes while %d are held", got, charged)
		}
	}
	if _, n := store.snapshot(); n < 10 {
		t.Fatalf("only %d attempts while sampling, want many retries", n)
	}
}

// TestFlusher_DropsAtShutdownAndReports gives up on events that still
// cannot be stored at shutdown after one try when there is no journal
// (#166), and tells the DropFunc how many.
func TestFlusher_DropsAtShutdownAndReports(t *testing.T) {
	b := NewBuffer(1 << 20)
	store := &flakyStore{failing: true}
	f := NewFlusher(b, time.Hour, 0, store.flush, nil)
	f.SetRetry(time.Millisecond, time.Millisecond)
	var dropped int
	f.OnDrop(func(events []Event, err error) {
		if err == nil {
			t.Errorf("drop without an error")
		}
		dropped += len(events)
	})
	if err := b.Append(named("a", "b")); err != nil {
		t.Fatalf("append: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.Run(ctx)

	if dropped != 2 {
		t.Errorf("dropped %d events, want 2", dropped)
	}
	if _, calls := store.snapshot(); calls != 1 {
		t.Errorf("tried %d times at shutdown, want 1", calls)
	}
	if f.Held() != 0 || b.Bytes() != 0 {
		t.Errorf("after shutdown: %d held, %d bytes charged", f.Held(), b.Bytes())
	}
}

// TestFlusher_ShutdownStoresHeldEvents stores held events at shutdown
// when the store has recovered, and drops nothing.
func TestFlusher_ShutdownStoresHeldEvents(t *testing.T) {
	b := NewBuffer(1 << 20)
	store := &flakyStore{failing: true}
	f := NewFlusher(b, 5*time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Hour, time.Hour)
	f.OnDrop(func(events []Event, _ error) { t.Errorf("dropped %d events", len(events)) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if err := b.Append(named("a")); err != nil {
		t.Fatalf("append: %v", err)
	}
	waitFor(t, "the first attempt", func() bool { _, calls := store.snapshot(); return calls >= 1 })
	store.set(false)
	cancel()
	<-done
	if got, _ := store.snapshot(); len(got) != 1 {
		t.Errorf("stored %v, want [a]", got)
	}
}

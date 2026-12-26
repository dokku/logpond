package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// sizedEvent returns an event whose raw line and message are each n
// bytes, the shape of a large log line whose message dominates.
func sizedEvent(n int) Event {
	body := strings.Repeat("x", n)
	return Event{Message: body, Rest: body}
}

func TestEventSize(t *testing.T) {
	base := EventSize(Event{})
	if base != eventOverheadBytes {
		t.Fatalf("empty event: got %d, want %d", base, eventOverheadBytes)
	}
	ev := Event{Rest: "abcd", Message: "ab", Service: "s", Level: "info", Host: "h", Source: "src"}
	if got, want := EventSize(ev), base+4+2+1+4+1+3; got != want {
		t.Errorf("core fields: got %d, want %d", got, want)
	}
	attrs := Event{Attributes: map[string]any{
		"k":      "vvv",
		"n":      json.Number("12"),
		"b":      true,
		"nested": map[string]any{"a": "bb"},
		"list":   []any{"c", 1.0},
	}}
	want := base + containerOverhead +
		(mapEntryOverhead + 1 + 3) +
		(mapEntryOverhead + 1 + 2) +
		(mapEntryOverhead + 1) +
		(mapEntryOverhead + 6 + containerOverhead + mapEntryOverhead + 1 + 2) +
		(mapEntryOverhead + 4 + containerOverhead + 2*sliceElementOverhead + 1)
	if got := EventSize(attrs); got != want {
		t.Errorf("attributes: got %d, want %d", got, want)
	}
}

func TestBuffer_AppendDrainFIFO(t *testing.T) {
	b := NewBuffer(1 << 20)
	events := []Event{{Message: "a"}, {Message: "b"}, {Message: "c"}}
	if err := b.Append(events); err != nil {
		t.Fatalf("append: %v", err)
	}
	if b.Len() != 3 {
		t.Fatalf("len: got %d", b.Len())
	}
	out := b.Drain(2)
	if len(out) != 2 || out[0].Message != "a" || out[1].Message != "b" {
		t.Errorf("drain order: %+v", out)
	}
	if got, want := b.Bytes(), EventSize(Event{Message: "c"}); got != want {
		t.Errorf("bytes after partial drain: got %d, want %d", got, want)
	}
	out = b.Drain(10)
	if len(out) != 1 || out[0].Message != "c" {
		t.Errorf("drain remainder: %+v", out)
	}
	if b.Len() != 0 || b.Bytes() != 0 {
		t.Errorf("after drain: len %d, bytes %d", b.Len(), b.Bytes())
	}
}

func TestBuffer_SmallEventsFillToLimit(t *testing.T) {
	ev := sizedEvent(100)
	size := EventSize(ev)
	b := NewBuffer(10 * size)
	for i := 0; i < 10; i++ {
		if err := b.Append([]Event{ev}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := b.Append([]Event{ev}); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("11th append: expected ErrBufferFull, got %v", err)
	}
	if b.Len() != 10 || b.Bytes() != 10*size {
		t.Errorf("len %d bytes %d", b.Len(), b.Bytes())
	}
	b.Drain(1)
	if err := b.Append([]Event{ev}); err != nil {
		t.Errorf("append after drain: %v", err)
	}
}

func TestBuffer_LargeEventsBoundedByBytes(t *testing.T) {
	// 50MB limit with 128KB and 256KB events: the old 1KB-per-event
	// heuristic would have allowed 51,200 of them (gigabytes).
	const limit = 50 << 20
	for _, n := range []int{128 << 10, 256 << 10} {
		b := NewBuffer(limit)
		ev := sizedEvent(n)
		accepted := 0
		for {
			if err := b.Append([]Event{ev}); err != nil {
				if !errors.Is(err, ErrBufferFull) {
					t.Fatalf("append: %v", err)
				}
				break
			}
			accepted++
			if accepted > 51200 {
				t.Fatalf("%d-byte events: buffer never filled", n)
			}
		}
		if b.Bytes() > limit {
			t.Errorf("%d-byte events: holds %d bytes, over the %d limit", n, b.Bytes(), limit)
		}
		if want := int(limit / EventSize(ev)); accepted != want {
			t.Errorf("%d-byte events: accepted %d, want %d", n, accepted, want)
		}
	}
}

func TestBuffer_AtomicFullBatchRejection(t *testing.T) {
	size := EventSize(Event{Message: "x"})
	b := NewBuffer(3 * size)
	if err := b.Append([]Event{{Message: "x"}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	err := b.Append([]Event{{Message: "y"}, {Message: "z"}, {Message: "w"}})
	if !errors.Is(err, ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull, got %v", err)
	}
	// Existing event must remain; the rejected batch is not partial.
	if b.Len() != 1 || b.Bytes() != size {
		t.Errorf("expected 1 remaining event of %d bytes, got %d events, %d bytes", size, b.Len(), b.Bytes())
	}
}

func TestBuffer_OversizeBatchAcceptedWhenEmpty(t *testing.T) {
	ev := sizedEvent(4096)
	b := NewBuffer(EventSize(ev))
	batch := []Event{ev, ev, ev}
	if err := b.Append(batch); err != nil {
		t.Fatalf("oversize batch into empty buffer: %v", err)
	}
	if got := b.FillRatio(); got != 1 {
		t.Errorf("fill ratio while over the limit: got %v, want 1", got)
	}
	// While anything is buffered, further batches are rejected.
	if err := b.Append([]Event{{Message: "small"}}); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("append while over the limit: expected ErrBufferFull, got %v", err)
	}
	if err := b.Append(batch); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("second oversize batch: expected ErrBufferFull, got %v", err)
	}
	if out := b.Drain(10); len(out) != 3 {
		t.Fatalf("drain: got %d events", len(out))
	}
	if b.Bytes() != 0 {
		t.Fatalf("bytes after drain: %d", b.Bytes())
	}
	if err := b.Append(batch); err != nil {
		t.Errorf("oversize batch after drain: %v", err)
	}
}

func TestBuffer_DrainClearsVacatedSlots(t *testing.T) {
	b := NewBuffer(1 << 20)
	if err := b.Append([]Event{sizedEvent(10), sizedEvent(10), sizedEvent(10)}); err != nil {
		t.Fatalf("append: %v", err)
	}
	b.Drain(2)
	b.mu.Lock()
	defer b.mu.Unlock()
	tail := b.events[len(b.events):cap(b.events)]
	for i, ev := range tail[:2] {
		if ev.RawLine() != "" || ev.Message != "" {
			t.Errorf("vacated slot %d still references event data", i)
		}
	}
}

func TestBuffer_FillRatio(t *testing.T) {
	size := EventSize(Event{Message: "a"})
	b := NewBuffer(4 * size)
	_ = b.Append([]Event{{Message: "a"}, {Message: "b"}})
	if got := b.FillRatio(); got != 0.5 {
		t.Errorf("fill ratio: got %v", got)
	}
	_ = b.Drain(10)
	if got := b.FillRatio(); got != 0 {
		t.Errorf("fill ratio after drain: got %v", got)
	}
}

func TestBuffer_AppendEmptyIsNoop(t *testing.T) {
	b := NewBuffer(2)
	if err := b.Append(nil); err != nil {
		t.Fatalf("nil append: %v", err)
	}
	if err := b.Append([]Event{}); err != nil {
		t.Fatalf("empty append: %v", err)
	}
	if b.Bytes() != 0 {
		t.Errorf("bytes: %d", b.Bytes())
	}
}

// TestBuffer_ConcurrentAppendDrainStaysUnderLimit runs producers and a
// drainer at once and checks the byte count never passes the limit and
// matches the events left when they stop. Run with -race.
func TestBuffer_ConcurrentAppendDrainStaysUnderLimit(t *testing.T) {
	small, large := sizedEvent(200), sizedEvent(64<<10)
	limit := 8 * EventSize(large)
	b := NewBuffer(limit)

	var (
		wg       sync.WaitGroup
		stop     atomic.Bool
		over     atomic.Int64
		accepted atomic.Int64
		drained  atomic.Int64
	)
	for p := 0; p < 8; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				batch := []Event{small, small, small}
				if (p+i)%3 == 0 {
					batch = []Event{large, small}
				}
				if err := b.Append(batch); err == nil {
					accepted.Add(int64(len(batch)))
				} else if !errors.Is(err, ErrBufferFull) {
					t.Errorf("append: %v", err)
					return
				}
				if used := b.Bytes(); used > limit {
					over.Store(used)
				}
			}
		}(p)
	}
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		for !stop.Load() {
			drained.Add(int64(len(b.Drain(7))))
			time.Sleep(50 * time.Microsecond)
		}
	}()
	wg.Wait()
	stop.Store(true)
	<-drainDone

	if v := over.Load(); v != 0 {
		t.Errorf("buffer held %d bytes, over the %d limit", v, limit)
	}
	rest := b.Drain(1 << 30)
	if got := drained.Load() + int64(len(rest)); got != accepted.Load() {
		t.Errorf("drained %d events, accepted %d", got, accepted.Load())
	}
	if b.Bytes() != 0 || b.FillRatio() != 0 {
		t.Errorf("after full drain: bytes %d, ratio %v", b.Bytes(), b.FillRatio())
	}
}

func TestFlusher_DrainsOnInterval(t *testing.T) {
	b := NewBuffer(1 << 20)
	if err := b.Append([]Event{{Message: "x"}, {Message: "y"}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	var (
		mu   sync.Mutex
		seen [][]Event
	)
	fn := func(_ context.Context, batch []Event) ([]Event, error) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, batch)
		return nil, nil
	}
	f := NewFlusher(b, 20*time.Millisecond, 16, fn, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		f.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		got := len(seen)
		mu.Unlock()
		if got > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 {
		t.Fatalf("flusher never ran")
	}
	total := 0
	for _, batch := range seen {
		total += len(batch)
	}
	if total != 2 {
		t.Errorf("total flushed: %d", total)
	}
}

func TestFlusher_HalfFullTriggersImmediateDrain(t *testing.T) {
	b := NewBuffer(10 * EventSize(Event{}))
	ch := make(chan []Event, 4)
	fn := func(_ context.Context, batch []Event) ([]Event, error) { ch <- batch; return nil, nil }
	f := NewFlusher(b, 10*time.Second, 10, fn, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)

	// Filling to 5 (half of 10) must immediately wake the flusher.
	if err := b.Append(make([]Event, 5)); err != nil {
		t.Fatalf("append: %v", err)
	}
	select {
	case batch := <-ch:
		if len(batch) != 5 {
			t.Errorf("batch: got %d", len(batch))
		}
	case <-time.After(time.Second):
		t.Fatalf("flusher did not wake on half-full signal")
	}
}

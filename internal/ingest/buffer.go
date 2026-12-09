package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// ErrBufferFull is returned by Buffer.Append when the batch does not
// fit in the bytes left under the buffer's limit. The ingest handler
// translates this into HTTP 429.
var ErrBufferFull = errors.New("ingest buffer full")

// Size estimate constants. EventSize charges every event a fixed
// overhead for the Event struct, its string headers and the attributes
// map header, plus the bytes of every string it holds. Attribute map
// entries and slice elements add their own overhead on top of their
// contents. The figures are rounded up from Go's 64-bit layouts so the
// estimate errs on the side of holding less, not more.
const (
	eventOverheadBytes   = 256
	mapEntryOverhead     = 64
	sliceElementOverhead = 16
	containerOverhead    = 48
)

// EventSize estimates the heap bytes an Event holds: the raw line, the
// extracted core fields, and the decoded attributes (which are a second
// copy of most of the raw line's content), plus fixed overheads.
func EventSize(ev Event) int64 {
	n := int64(eventOverheadBytes)
	n += int64(len(ev.Raw) + len(ev.Message) + len(ev.Service) + len(ev.Level) + len(ev.Host) + len(ev.Source))
	if ev.Attributes != nil {
		n += valueSize(ev.Attributes)
	}
	return n
}

func valueSize(v any) int64 {
	switch t := v.(type) {
	case string:
		return int64(len(t))
	case json.Number:
		return int64(len(t))
	case map[string]any:
		n := int64(containerOverhead)
		for k, e := range t {
			n += mapEntryOverhead + int64(len(k)) + valueSize(e)
		}
		return n
	case []any:
		n := int64(containerOverhead)
		for _, e := range t {
			n += sliceElementOverhead + valueSize(e)
		}
		return n
	default:
		// bool, float64, nil and other scalars live in the interface
		// word already counted by the map entry or slice element.
		return 0
	}
}

// Buffer is the in-memory queue of accepted events, bounded by the
// estimated bytes it holds (EventSize) rather than an event count, so a
// stream of large events cannot hold more memory than the configured
// limit. Producers (HTTP handlers) call Append; a single flush goroutine
// drains in batches.
type Buffer struct {
	mu     sync.Mutex
	events []Event
	sizes  []int64 // EventSize of each entry in events
	used   int64   // sum of sizes
	limit  int64
	notify chan struct{}
	fill   atomic.Int64 // mirrors used for the metric gauge
}

// NewBuffer constructs a buffer that holds at most limitBytes of
// estimated event memory. A limit <= 0 is treated as 1 byte, which
// still accepts one batch at a time (see Append).
func NewBuffer(limitBytes int64) *Buffer {
	if limitBytes <= 0 {
		limitBytes = 1
	}
	return &Buffer{
		limit:  limitBytes,
		notify: make(chan struct{}, 1),
	}
}

// Limit returns the configured limit in bytes.
func (b *Buffer) Limit() int64 { return b.limit }

// Len returns the current event count.
func (b *Buffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.events)
}

// Bytes returns the estimated bytes the buffered events hold.
func (b *Buffer) Bytes() int64 { return b.fill.Load() }

// FillRatio returns the estimated bytes held against the limit, in
// [0, 1]. A batch larger than the whole limit, accepted into an empty
// buffer, reads as 1 until it drains. Cheap; safe to read from the
// metrics goroutine.
func (b *Buffer) FillRatio() float64 {
	r := float64(b.fill.Load()) / float64(b.limit)
	if r > 1 {
		return 1
	}
	return r
}

// Append adds events to the buffer. The whole batch lands atomically:
// if its estimated size does not fit in the bytes left under the limit,
// none of it is appended and ErrBufferFull is returned. This matches
// PRD §7.1's "don't accept partial batches" requirement for the ingest
// handler.
//
// A batch larger than the whole limit is accepted when the buffer is
// empty, so a request that can never fit is not rejected with a
// retryable 429 forever; the buffer then holds at most one such batch
// until it drains. See docs/internals/notes/135-ring-buffer-bytes.md.
func (b *Buffer) Append(events []Event) error {
	if len(events) == 0 {
		return nil
	}
	// Size the batch before taking the lock: walking attributes is the
	// only non-trivial cost and needs no shared state.
	sizes := make([]int64, len(events))
	var total int64
	for i := range events {
		sizes[i] = EventSize(events[i])
		total += sizes[i]
	}

	b.mu.Lock()
	if b.used > 0 && b.used+total > b.limit {
		b.mu.Unlock()
		return ErrBufferFull
	}
	b.events = append(b.events, events...)
	b.sizes = append(b.sizes, sizes...)
	b.used += total
	used := b.used
	b.fill.Store(used)
	b.mu.Unlock()

	if used*2 >= b.limit {
		b.signal()
	}
	return nil
}

// Drain pulls up to maxN events off the head of the buffer and releases
// their bytes from the limit.
func (b *Buffer) Drain(maxN int) []Event {
	if maxN <= 0 {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.events) == 0 {
		return nil
	}
	n := maxN
	if n > len(b.events) {
		n = len(b.events)
	}
	out := make([]Event, n)
	copy(out, b.events[:n])
	var drained int64
	for _, s := range b.sizes[:n] {
		drained += s
	}
	old := len(b.events)
	rest := old - n
	if rest > 0 {
		copy(b.events, b.events[n:])
		copy(b.sizes, b.sizes[n:])
	}
	// Zero the vacated tail so the backing array does not keep drained
	// events' strings and attribute maps reachable.
	clear(b.events[rest:old])
	b.events = b.events[:rest]
	b.sizes = b.sizes[:rest]
	b.used -= drained
	b.fill.Store(b.used)
	return out
}

func (b *Buffer) signal() {
	select {
	case b.notify <- struct{}{}:
	default:
	}
}

// FlushFunc is called by the flush goroutine with each drained batch.
// Phase 3 will replace the no-op flush with a DuckDB writer.
type FlushFunc func(ctx context.Context, batch []Event)

// Flusher periodically drains the buffer into a FlushFunc.
type Flusher struct {
	buf      *Buffer
	interval time.Duration
	batch    int
	flush    FlushFunc
	logger   *slog.Logger
}

// NewFlusher returns a Flusher that drains buf every interval (or
// sooner if the buffer crosses half-full) and hands each batch to fn.
// batch caps the events in one drain pass; <= 0 drains everything
// buffered, which the buffer's byte limit already bounds.
func NewFlusher(buf *Buffer, interval time.Duration, batch int, fn FlushFunc, logger *slog.Logger) *Flusher {
	if logger == nil {
		logger = slog.Default()
	}
	if interval <= 0 {
		interval = time.Second
	}
	if batch <= 0 {
		batch = math.MaxInt
	}
	if fn == nil {
		fn = func(ctx context.Context, events []Event) {
			logger.Info("would flush events", "count", len(events))
		}
	}
	return &Flusher{buf: buf, interval: interval, batch: batch, flush: fn, logger: logger}
}

// Run blocks until ctx is cancelled, draining the buffer on each tick
// or half-full signal. Any remaining events at shutdown are flushed
// one last time.
func (f *Flusher) Run(ctx context.Context) {
	t := time.NewTicker(f.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			f.drainAll(context.Background())
			return
		case <-t.C:
			f.drainOnce(ctx)
		case <-f.buf.notify:
			f.drainOnce(ctx)
		}
	}
}

func (f *Flusher) drainOnce(ctx context.Context) {
	batch := f.buf.Drain(f.batch)
	if len(batch) == 0 {
		return
	}
	f.flush(ctx, batch)
}

func (f *Flusher) drainAll(ctx context.Context) {
	for {
		batch := f.buf.Drain(f.batch)
		if len(batch) == 0 {
			return
		}
		f.flush(ctx, batch)
	}
}

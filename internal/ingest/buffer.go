package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// ErrBufferClosed is returned by Buffer.Append once Logpond has begun to
// stop (#166): the flusher has taken its last batch, so nothing appended
// now would be stored or journalled. The ingest handler answers 503.
var ErrBufferClosed = errors.New("ingest buffer closed: shutting down")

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
	closed atomic.Bool  // set under mu by Close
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
	if b.closed.Load() {
		b.mu.Unlock()
		return ErrBufferClosed
	}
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

// Close refuses every later Append with ErrBufferClosed. Taken under
// the same lock as Append, so every batch appended before it is in the
// buffer for the flusher's last drain (#166).
func (b *Buffer) Close() {
	b.mu.Lock()
	b.closed.Store(true)
	b.mu.Unlock()
}

// Closed reports whether Close was called. Cheap and lock-free, for the
// ingest handler to refuse a request before reading its body.
func (b *Buffer) Closed() bool { return b.closed.Load() }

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

// Hold charges bytes against the limit without adding events, for
// events the flusher drained but could not store and holds for a retry
// (#165). The charge can take the buffer past its limit, by at most what
// it held before the drain, so Append refuses new batches with
// ErrBufferFull until Unhold returns the bytes.
func (b *Buffer) Hold(bytes int64) {
	if bytes <= 0 {
		return
	}
	b.mu.Lock()
	b.used += bytes
	b.fill.Store(b.used)
	b.mu.Unlock()
}

// Unhold returns bytes charged by Hold.
func (b *Buffer) Unhold(bytes int64) {
	if bytes <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= bytes
	if b.used < 0 {
		b.used = 0
	}
	b.fill.Store(b.used)
	b.mu.Unlock()
}

func (b *Buffer) signal() {
	select {
	case b.notify <- struct{}{}:
	default:
	}
}

// FlushFunc stores one drained batch. It returns the events it did not
// store, nil when it stored them all, and the error that stopped it. It
// must not have stored any event it returns: the flusher hands them back
// to it on the next attempt.
type FlushFunc func(ctx context.Context, batch []Event) (unstored []Event, err error)

// DropFunc is told about events the flusher gave up storing.
type DropFunc func(events []Event, err error)

const (
	// defaultMinRetry and defaultMaxRetry bound the wait between attempts
	// to store a batch that failed; the wait doubles after each failure.
	defaultMinRetry = 250 * time.Millisecond
	defaultMaxRetry = 30 * time.Second
	// defaultShutdownBudget bounds the stores tried once Logpond stops,
	// before what is left goes to the journal (#166).
	defaultShutdownBudget = 10 * time.Second
)

// Flusher periodically drains the buffer into a FlushFunc.
//
// Events the FlushFunc could not store are held and retried, with a wait
// that doubles from minRetry up to maxRetry, before anything else is
// drained (#165). Their bytes are charged back to the buffer while they
// are held, so ingest sees the buffer fill and answers 429 instead of
// accepting more than it can keep. At shutdown, what is still held or
// buffered after one more try is written to the ingest journal and
// replayed at the next start (#166); only what the journal cannot take
// is logged and passed to the DropFunc.
type Flusher struct {
	buf      *Buffer
	interval time.Duration
	batch    int
	flush    FlushFunc
	logger   *slog.Logger
	onDrop   DropFunc

	minRetry, maxRetry time.Duration

	held      []Event
	heldBytes int64
	heldErr   error
	backoff   time.Duration
	nextRetry time.Time

	// wake makes Run retry held events at once (Wake).
	wake chan struct{}

	// journal keeps what is not stored at shutdown (#166); nil drops it.
	journal        *Journal
	shutdownBudget time.Duration
	// journalWait is set while the journal's next chunk could not be
	// read: nothing is held, but the buffer waits for the journal, and
	// the load is retried at nextRetry with journalBackoff.
	journalWait    bool
	journalBackoff time.Duration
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
		fn = func(ctx context.Context, events []Event) ([]Event, error) {
			logger.Info("would flush events", "count", len(events))
			return nil, nil
		}
	}
	return &Flusher{
		buf: buf, interval: interval, batch: batch, flush: fn, logger: logger,
		minRetry: defaultMinRetry, maxRetry: defaultMaxRetry,
		wake:           make(chan struct{}, 1),
		shutdownBudget: defaultShutdownBudget,
	}
}

// Wake makes Run retry held events now instead of at the end of their
// backoff, for when the cause of the failure has gone, such as free
// disk space coming back (#144). It never blocks.
func (f *Flusher) Wake() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// OnDrop sets the function told about events given up at shutdown.
func (f *Flusher) OnDrop(fn DropFunc) { f.onDrop = fn }

// SetRetry sets the shortest and longest wait between attempts to store
// held events (250ms and 30s by default).
func (f *Flusher) SetRetry(minWait, maxWait time.Duration) {
	f.minRetry, f.maxRetry = minWait, maxWait
}

// Held returns how many events wait for a retry. Only safe to call from
// the goroutine running the flusher, or once Run has returned.
func (f *Flusher) Held() int { return len(f.held) }

// Run blocks until ctx is cancelled, draining the buffer on each tick
// or half-full signal and retrying held events when their wait is up.
// At shutdown the held and buffered events are stored one last time.
func (f *Flusher) Run(ctx context.Context) {
	t := time.NewTicker(f.interval)
	defer t.Stop()
	for {
		var retry <-chan time.Time
		var timer *time.Timer
		if len(f.held) > 0 || f.journalWait {
			timer = time.NewTimer(time.Until(f.nextRetry))
			retry = timer.C
		}
		select {
		case <-ctx.Done():
			stopTimer(timer)
			f.shutdown()
			return
		case <-retry:
			if f.journalWait {
				f.loadChunk()
			} else if f.store(ctx, f.held) {
				f.drainOnce(ctx)
			}
		case <-f.wake:
			if f.journalWait {
				f.loadChunk()
			} else if len(f.held) > 0 {
				f.backoff = 0
				if f.store(ctx, f.held) {
					f.drainOnce(ctx)
				}
			}
		case <-t.C:
			if len(f.held) == 0 {
				f.drainOnce(ctx)
			}
		case <-f.buf.notify:
			if len(f.held) == 0 {
				f.drainOnce(ctx)
			}
		}
		stopTimer(timer)
	}
}

func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

func (f *Flusher) drainOnce(ctx context.Context) {
	// Held events, journal chunks included, go before anything buffered.
	if len(f.held) > 0 || f.journalWait {
		return
	}
	batch := f.buf.Drain(f.batch)
	if len(batch) == 0 {
		return
	}
	f.store(ctx, batch)
}

// store hands batch to the FlushFunc and reports whether every event was
// stored. Events that were not are held for a retry in place of whatever
// was held before; batch is either the held events or a fresh drain,
// which only happens when nothing is held.
//
// A batch of journalled events (#166) is bracketed by the journal's
// INTENT and STORED records, and once it is stored the next chunk of the
// journal is held in its place, so the buffer is not drained until the
// journal is empty.
func (f *Flusher) store(ctx context.Context, batch []Event) bool {
	retrying := len(f.held) > 0
	replay := f.journal != nil && len(batch) > 0 && batch[0].journalSeq != 0
	var unstored []Event
	var err error
	if replay {
		var attempt uint64
		attempt, err = f.journal.intent(batch)
		if err != nil {
			unstored, err = batch, fmt.Errorf("recording the journal replay attempt: %w", err)
		} else {
			unstored, err = f.flush(ctx, batch)
			f.journal.markStored(attempt, batch, unstored)
		}
	} else {
		unstored, err = f.flush(ctx, batch)
	}
	if len(unstored) == 0 {
		if replay {
			f.loadChunk()
		} else if retrying {
			f.logger.Info("stored held events after retrying", "count", len(batch))
			f.release()
		}
		return true
	}
	if err == nil {
		err = errors.New("events were not stored")
	}
	f.hold(unstored, err)
	if f.backoff == 0 {
		f.backoff = f.minRetry
	} else {
		f.backoff = min(2*f.backoff, f.maxRetry)
	}
	f.nextRetry = time.Now().Add(f.backoff)
	f.logger.Warn("storing events failed; holding them for a retry",
		"count", len(unstored), "retry_in", f.backoff, "err", err)
	return false
}

// hold makes events the held events, moving the buffer's charge by the
// difference in one call, so the buffer never counts the old and new
// held events at once (#220).
func (f *Flusher) hold(events []Event, err error) {
	var bytes int64
	for i := range events {
		bytes += EventSize(events[i])
	}
	if d := bytes - f.heldBytes; d > 0 {
		f.buf.Hold(d)
	} else {
		f.buf.Unhold(-d)
	}
	f.held, f.heldBytes, f.heldErr = events, bytes, err
}

// release forgets the held events and returns their bytes to the buffer.
func (f *Flusher) release() {
	f.buf.Unhold(f.heldBytes)
	f.held, f.heldBytes, f.heldErr, f.backoff = nil, 0, nil, 0
}

// shutdown runs when Run's context ends (#166). It closes the buffer, so
// nothing is accepted that this last pass would miss, then stores what
// it can within shutdownBudget: the held events once, and, while that
// works, further journal chunks or buffered batches. The first failure
// or the deadline ends that. Everything left is written to the journal,
// or dropped and counted when there is none or it cannot take them.
func (f *Flusher) shutdown() {
	f.buf.Close()
	ctx, cancel := context.WithTimeout(context.Background(), f.shutdownBudget)
	defer cancel()
	for ctx.Err() == nil {
		if f.journalWait {
			// One more try at the journal; buffered events go after it.
			if f.loadChunk(); f.journalWait {
				break
			}
			continue
		}
		if len(f.held) > 0 {
			if !f.store(ctx, f.held) {
				break
			}
			continue
		}
		batch := f.buf.Drain(f.batch)
		if len(batch) == 0 {
			break
		}
		if !f.store(ctx, batch) {
			break
		}
	}
	f.journalRest()
}

// journalRest writes the held events that are not journalled yet and
// everything still buffered to the journal. Journalled events still held
// are on disk already.
func (f *Flusher) journalRest() {
	var rest []Event
	if len(f.held) > 0 && f.held[0].journalSeq == 0 {
		rest = append(rest, f.held...)
	}
	cause := f.heldErr
	f.release()
	rest = append(rest, f.buf.Drain(math.MaxInt)...)
	if len(rest) == 0 {
		return
	}
	if cause == nil {
		cause = errors.New("logpond stopped before they were stored")
	}
	if f.journal == nil {
		f.drop(rest, cause)
		return
	}
	start := time.Now()
	dropped, err := f.journal.Append(rest)
	if n := len(rest) - len(dropped); n > 0 {
		f.logger.Warn("wrote accepted events that could not be stored to the ingest journal",
			"count", n, "bytes", f.journal.Bytes(), "path", f.journal.Dir(),
			"duration", time.Since(start), "cause", cause)
	}
	if len(dropped) > 0 {
		if err == nil {
			err = cause
		}
		f.drop(dropped, err)
	}
}

func (f *Flusher) drop(events []Event, err error) {
	f.logger.Error("dropping accepted events that could not be stored",
		"count", len(events), "err", err)
	if f.onDrop != nil {
		f.onDrop(events, err)
	}
}

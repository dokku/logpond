package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/segments"
	dto "github.com/prometheus/client_model/go"
)

// failingFlusher refuses every batch while failing is set, as a segment
// that cannot take more rows does (#165), and otherwise writes through.
type failingFlusher struct {
	mgr     *segments.Manager
	failing atomic.Bool
}

func (f *failingFlusher) Flush(ctx context.Context, events []ingest.Event) error {
	if f.failing.Load() {
		return &segments.FlushError{Unstored: events, Err: errors.New("segment refused the batch")}
	}
	return f.mgr.Flush(ctx, events)
}

func restartEvents(start, n int, clock time.Time) []ingest.Event {
	out := make([]ingest.Event, n)
	body := strings.Repeat("m", 128<<10)
	for i := range out {
		uid := fmt.Sprintf("u%04d", start+i)
		out[i] = ingest.Event{
			Timestamp: clock.Add(time.Duration(start+i) * time.Millisecond), Service: "api", Level: "info",
			Message: body, Source: "default", Attributes: map[string]any{"uid": uid},
			Rest: fmt.Sprintf(`{"uid":%q,"message":%q}`, uid, body),
		}
	}
	return out
}

// TestRestart_HeldEventsStoredAfterRestart guards #166 end to end with
// real segments: events held because the segment refused them, and
// events still buffered, are journalled at a stop and stored once after
// the restart, with every accepted event in the segment exactly once.
func TestRestart_HeldEventsStoredAfterRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clock := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	newMgr := func(logger *slog.Logger) *segments.Manager {
		mgr, err := segments.New(segments.Options{
			DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "256MB",
			Catalog: cat, Now: func() time.Time { return clock }, Logger: logger,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		return mgr
	}
	const (
		heldMsg     = "storing events failed; holding them for a retry"
		replayedMsg = "stored every journalled event; removed the ingest journal"
	)

	// First run: 10 stored, then the segment refuses 10 (held) and 5
	// more wait in the buffer behind them; then Logpond stops. Each step
	// waits on what the flusher does (live tail gets only stored events,
	// and holding a batch is logged), not on the buffer's counters: the
	// buffer is empty as soon as a batch is drained, before it is stored,
	// so refusing from then on could hold the first batch instead (#250).
	sig := newLogSignal(heldMsg)
	logger := slog.New(sig)
	jopts := ingest.JournalOptions{Dir: filepath.Join(dir, "ingest-journal"), RingBufferBytes: 64 << 20, Logger: logger}
	mgr := newMgr(logger)
	m := metrics.New(metrics.Options{})
	buf := ingest.NewBuffer(64 << 20)
	ff := &failingFlusher{mgr: mgr}
	j, err := ingest.OpenJournal(jopts)
	if err != nil {
		t.Fatal(err)
	}
	fanout := ingest.NewFanout()
	stored := fanout.Subscribe(64)
	fl := newIngestFlusher(buf, ff, fanout, m, logger, limits.FlushBatch{})
	fl.SetRetry(time.Hour, time.Hour)
	fl.SetJournal(j)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	if err := buf.Append(restartEvents(0, 10, clock)); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		waitFor(t, "the first batch stored", stored.Events)
	}
	stored.Cancel()
	ff.failing.Store(true)
	if err := buf.Append(restartEvents(10, 10, clock)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the batch held", sig.ch(heldMsg))
	if buf.Len() != 0 {
		t.Fatalf("%d events still buffered after the batch was held, want 0", buf.Len())
	}
	if err := buf.Append(restartEvents(20, 5, clock)); err != nil {
		t.Fatal(err)
	}
	stop()
	<-done
	if j.Pending() != 15 {
		t.Fatalf("journalled %d events at the stop, want 15", j.Pending())
	}
	_ = j.Close()
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}

	// Second run: the journal is replayed into the real segment.
	sig = newLogSignal(replayedMsg)
	logger = slog.New(sig)
	jopts.Logger = logger
	mgr = newMgr(logger)
	t.Cleanup(func() { _ = mgr.Close() })
	m2 := metrics.New(metrics.Options{})
	jopts.Observer = metrics.JournalObserver{M: m2}
	j, err = ingest.OpenJournal(jopts)
	if err != nil {
		t.Fatal(err)
	}
	buf = ingest.NewBuffer(64 << 20)
	fl = newIngestFlusher(buf, mgr, ingest.NewFanout(), m2, logger, limits.FlushBatch{})
	fl.SetJournal(j)
	runCtx, stop = context.WithCancel(ctx)
	done = make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	waitFor(t, "the journal replayed", sig.ch(replayedMsg))
	if j.Pending() != 0 {
		t.Fatalf("%d journalled events still pending after the replay, want 0", j.Pending())
	}
	stop()
	<-done

	rows, ok, err := mgr.QueryActive(ctx, mgr.SegmentID(clock),
		"SELECT count(*), count(DISTINCT json_extract_string(attributes, '$.uid')) FROM events")
	if err != nil || !ok {
		t.Fatalf("query: ok=%v err=%v", ok, err)
	}
	defer rows.Close()
	var n, distinct int64
	if !rows.Next() {
		t.Fatal("no row")
	}
	if err := rows.Scan(&n, &distinct); err != nil {
		t.Fatal(err)
	}
	if n != 25 || distinct != 25 {
		t.Fatalf("segment holds %d rows, %d distinct, want every one of the 25 accepted once", n, distinct)
	}
	if got := counterVal(t, m2.IngestJournalReplayedEventsTotal); got != 15 {
		t.Fatalf("replayed counter %v, want 15", got)
	}
	if got := counterVal(t, m.IngestEventsDroppedTotal); got != 0 {
		t.Fatalf("dropped %v events", got)
	}
}

// logSignal is a slog handler that discards every record and closes a
// channel the first time a record with one of its messages is logged, so
// a test can wait for what Logpond already logs instead of polling.
type logSignal struct {
	mu   sync.Mutex
	want map[string]chan struct{}
}

func newLogSignal(msgs ...string) *logSignal {
	h := &logSignal{want: map[string]chan struct{}{}}
	for _, msg := range msgs {
		h.want[msg] = make(chan struct{})
	}
	return h
}

// ch is closed once msg has been logged.
func (h *logSignal) ch(msg string) <-chan struct{} { return h.want[msg] }

func (h *logSignal) Enabled(context.Context, slog.Level) bool { return true }

func (h *logSignal) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ch, ok := h.want[r.Message]; ok {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	return nil
}

func (h *logSignal) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *logSignal) WithGroup(string) slog.Handler      { return h }

// waitFor waits for a receive from ch. The bound only turns a hang into a
// failure; the wait ends as soon as the signal comes.
func waitFor[T any](t *testing.T, what string, ch <-chan T) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Minute):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func counterVal(t *testing.T, c interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

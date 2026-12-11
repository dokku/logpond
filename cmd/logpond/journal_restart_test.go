package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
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
			Raw: fmt.Sprintf(`{"uid":%q,"message":%q}`, uid, body),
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
	logger := slog.New(slog.DiscardHandler)
	clock := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	newMgr := func() *segments.Manager {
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
	jopts := ingest.JournalOptions{Dir: filepath.Join(dir, "ingest-journal"), RingBufferBytes: 64 << 20, Logger: logger}

	// First run: 10 stored, then the segment refuses 10 (held) and 5
	// more wait in the buffer behind them; then Logpond stops.
	mgr := newMgr()
	m := metrics.New(metrics.Options{})
	buf := ingest.NewBuffer(64 << 20)
	ff := &failingFlusher{mgr: mgr}
	j, err := ingest.OpenJournal(jopts)
	if err != nil {
		t.Fatal(err)
	}
	fl := newIngestFlusher(buf, ff, ingest.NewFanout(), m, logger)
	fl.SetRetry(time.Hour, time.Hour)
	fl.SetJournal(j)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	if err := buf.Append(restartEvents(0, 10, clock)); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the first batch stored", func() bool { return buf.Bytes() == 0 })
	ff.failing.Store(true)
	if err := buf.Append(restartEvents(10, 10, clock)); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the batch held", func() bool { return buf.Bytes() > 0 && buf.Len() == 0 })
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
	mgr = newMgr()
	t.Cleanup(func() { _ = mgr.Close() })
	m2 := metrics.New(metrics.Options{})
	jopts.Observer = metrics.JournalObserver{M: m2}
	j, err = ingest.OpenJournal(jopts)
	if err != nil {
		t.Fatal(err)
	}
	buf = ingest.NewBuffer(64 << 20)
	fl = newIngestFlusher(buf, mgr, ingest.NewFanout(), m2, logger)
	fl.SetJournal(j)
	runCtx, stop = context.WithCancel(ctx)
	done = make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	waitUntil(t, "the journal replayed", func() bool { return j.Pending() == 0 })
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

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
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

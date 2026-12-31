package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
)

// sizeRecorder is a segmentFlusher that records the size of each batch
// it hands to the real segment manager, and counts the events of the
// batches whose Flush has stored them.
type sizeRecorder struct {
	next   segmentFlusher
	mu     sync.Mutex
	sizes  []int
	stored int
}

func (s *sizeRecorder) Flush(ctx context.Context, events []ingest.Event) error {
	s.mu.Lock()
	s.sizes = append(s.sizes, len(events))
	s.mu.Unlock()
	if err := s.next.Flush(ctx, events); err != nil {
		return err
	}
	s.mu.Lock()
	s.stored += len(events)
	s.mu.Unlock()
	return nil
}

func (s *sizeRecorder) snapshot() (sizes []int, stored int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.sizes...), s.stored
}

// TestIngest_BacklogStoredInCappedBatches guards #381 end to end: a
// backlog over the flush batch cap reaches the segment manager in
// capped batches, each event stored once.
func TestIngest_BacklogStoredInCappedBatches(t *testing.T) {
	h := newUTF8Harness(t)
	logger := slog.New(slog.DiscardHandler)
	mgr := h.manager(logger)
	t.Cleanup(func() { _ = mgr.Close() })
	rec := &sizeRecorder{next: mgr}

	const n, capEvents = 5000, 700
	in := make([]ingest.Event, n)
	for i := range in {
		in[i] = ingest.Event{
			Timestamp: h.clock.Add(time.Duration(i) * time.Microsecond), Level: "info", Source: "default",
			Message: fmt.Sprintf("e%d", i), Rest: fmt.Sprintf(`{"msg":"e%d"}`, i),
		}
	}
	buf := ingest.NewBuffer(64 << 20)
	if err := buf.Append(in); err != nil {
		t.Fatal(err)
	}
	fl := newIngestFlusher(buf, rec, ingest.NewFanout(), metrics.New(metrics.Options{}), logger, limits.FlushBatch{Events: capEvents})
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { fl.Run(ctx); close(done) }()
	defer func() { stop(); <-done }()

	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, stored := rec.snapshot()
		if stored >= n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %d of %d events stored", stored, n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	sizes, _ := rec.snapshot()
	for i, s := range sizes {
		if s > capEvents {
			t.Fatalf("batch %d held %d events, cap %d", i, s, capEvents)
		}
	}
	rows, ok, err := mgr.QueryActive(context.Background(), mgr.SegmentID(h.clock), "SELECT count(*), count(DISTINCT message) FROM events")
	if err != nil || !ok {
		t.Fatalf("query: ok=%v err=%v", ok, err)
	}
	defer rows.Close()
	var total, distinct int
	for rows.Next() {
		if err := rows.Scan(&total, &distinct); err != nil {
			t.Fatal(err)
		}
	}
	if total != n || distinct != n {
		t.Fatalf("stored %d rows, %d distinct; want %d once each", total, distinct, n)
	}
}

// #381: the flush batch's explicit-open-limit floor charges each event
// limits' own copy of ingest.EventSize's fixed overhead; this keeps the
// two in step.
func TestFlushBatch_OverheadMatchesEventSize(t *testing.T) {
	overhead := ingest.EventSize(ingest.Event{})
	const size = 32 * 1024
	r := limits.Derive(limits.Load{EventSize: size, Rate: 1000}, limits.Overrides{OpenLimit: "128MB"}, limits.GoMem{}, limits.Host{}, limits.PRD86)
	want := int64(r.RowGroupRows+1) * (2*size + overhead)
	if got := limits.FlushBatchFor(r).Bytes; got != want {
		t.Fatalf("flush batch bytes %d, want %d from EventSize's %d-byte overhead", got, want, overhead)
	}
}

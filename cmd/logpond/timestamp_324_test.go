package main

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
)

// TestRestart_UnstorableTimestampJournalRecovers reproduces a data dir
// stuck by #324 before the fix and checks that it recovers on upgrade
// with no manual step: an event whose nanosecond timestamp was read as
// milliseconds (year 54,364,771, as Extract made it before) is refused
// by the segment, held, and journalled at the stop. At the next start
// the journal replays, the event takes the replay's time marked as a
// fallback, the whole batch is stored, and ingest goes on.
func TestRestart_UnstorableTimestampJournalRecovers(t *testing.T) {
	h := newUTF8Harness(t)
	const (
		heldMsg     = "storing events failed; holding them for a retry"
		replayedMsg = "stored every journalled event; removed the ingest journal"
	)
	ctx := context.Background()

	sig := newLogSignal(heldMsg)
	logger := slog.New(sig)
	mgr := h.manager(logger)
	j, err := ingest.OpenJournal(h.journalOptions(logger))
	if err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(64 << 20)
	fl := newIngestFlusher(buf, mgr, ingest.NewFanout(), metrics.New(metrics.Options{}), logger)
	fl.SetRetry(time.Hour, time.Hour)
	fl.SetJournal(j)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	old := []ingest.Event{
		{Timestamp: h.clock, Level: "info", Source: "default", Message: "good", Raw: `{"msg":"good"}`},
		{
			Timestamp: time.UnixMilli(1715524321000000000).UTC(), Level: "info", Source: "default", Message: "ns",
			Raw: `{"msg":"ns","ts":1715524321000000000}`,
		},
	}
	if err := buf.Append(old); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the batch held", sig.ch(heldMsg))
	stop()
	<-done
	if j.Pending() != 2 {
		t.Fatalf("journalled %d events at the stop, want 2", j.Pending())
	}
	_ = j.Close()
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}

	sig = newLogSignal(replayedMsg)
	logger = slog.New(sig)
	mgr = h.manager(logger)
	t.Cleanup(func() { _ = mgr.Close() })
	j, err = ingest.OpenJournal(h.journalOptions(logger))
	if err != nil {
		t.Fatal(err)
	}
	buf = ingest.NewBuffer(64 << 20)
	fanout := ingest.NewFanout()
	tail := fanout.Subscribe(64)
	fl = newIngestFlusher(buf, mgr, fanout, metrics.New(metrics.Options{}), logger)
	fl.SetJournal(j)
	runCtx, stop = context.WithCancel(ctx)
	done = make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	waitFor(t, "the journal replayed", sig.ch(replayedMsg))
	after := ingest.Event{Timestamp: h.clock, Level: "info", Source: "default", Message: "after", Raw: `{"msg":"after"}`}
	if err := buf.Append([]ingest.Event{after}); err != nil {
		t.Fatal(err)
	}
	var replayed *ingest.Event
	for range 3 {
		select {
		case ev := <-tail.Events:
			if ev.Message == "ns" {
				replayed = &ev
			}
		case <-time.After(2 * time.Minute):
			t.Fatal("timed out waiting for every event stored")
		}
	}
	stop()
	<-done
	if replayed == nil {
		t.Fatal("the out-of-range event was not stored")
	}
	if !ingest.Storable(replayed.Timestamp) || replayed.Attributes["logpond_timestamp_fallback"] != true ||
		replayed.Attributes[ingest.TimestampOutOfRangeAttribute] != true {
		t.Fatalf("replayed event: timestamp %v, attributes %v", replayed.Timestamp, replayed.Attributes)
	}
}

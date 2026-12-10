package ingest

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// #144: Wake retries held events at once, instead of after their
// backoff, and stores them once.
func TestFlusher_WakeRetriesHeldEventsAtOnce(t *testing.T) {
	b := NewBuffer(1 << 20)
	store := &flakyStore{failing: true}
	f := NewFlusher(b, 10*time.Millisecond, 0, store.flush, nil)
	f.SetRetry(time.Hour, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	if err := b.Append(named("a", "b")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first attempt", func() bool { _, calls := store.snapshot(); return calls >= 1 })
	store.set(false)
	f.Wake()
	waitFor(t, "the woken retry", func() bool { stored, _ := store.snapshot(); return len(stored) == 2 })
	f.Wake()
	time.Sleep(20 * time.Millisecond)
	if stored, _ := store.snapshot(); fmt.Sprint(stored) != "[a b]" {
		t.Fatalf("stored %v, want each event once", stored)
	}
}

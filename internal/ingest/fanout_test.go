package ingest

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFanout_DeliversToSubscribers(t *testing.T) {
	f := NewFanout()
	a := f.Subscribe(8)
	b := f.Subscribe(8)
	defer a.Cancel()
	defer b.Cancel()

	f.Publish([]Event{{Service: "x"}, {Service: "y"}})

	for _, sub := range []*Subscription{a, b} {
		for i, want := range []string{"x", "y"} {
			select {
			case ev := <-sub.Events:
				if ev.Service != want {
					t.Fatalf("event %d: got service %q, want %q", i, ev.Service, want)
				}
			case <-time.After(time.Second):
				t.Fatalf("subscriber timed out waiting for event %d", i)
			}
		}
	}
}

func TestFanout_DropsWhenQueueFull(t *testing.T) {
	f := NewFanout()
	sub := f.Subscribe(2)
	defer sub.Cancel()

	f.Publish([]Event{{Service: "a"}, {Service: "b"}, {Service: "c"}, {Service: "d"}})

	if got := sub.Dropped(); got != 2 {
		t.Fatalf("Dropped=%d, want 2", got)
	}
	// Drain so the test doesn't leak.
	for len(sub.Events) > 0 {
		<-sub.Events
	}
}

func TestFanout_CancelStopsDelivery(t *testing.T) {
	f := NewFanout()
	sub := f.Subscribe(4)

	sub.Cancel()

	if got := f.SubscriberCount(); got != 0 {
		t.Fatalf("after cancel: SubscriberCount=%d, want 0", got)
	}
	// Publishing after cancel must not panic or deliver.
	f.Publish([]Event{{Service: "ignored"}})
	select {
	case <-sub.Done():
	default:
		t.Fatalf("Done channel not closed after Cancel")
	}
}

func TestFanout_ConcurrentPublishersAndSubscribers(t *testing.T) {
	f := NewFanout()
	const subscribers = 4
	subs := make([]*Subscription, subscribers)
	for i := range subs {
		subs[i] = f.Subscribe(1024)
		defer subs[i].Cancel()
	}

	var received [subscribers]atomic.Int64
	var wg sync.WaitGroup
	for i, s := range subs {
		wg.Add(1)
		go func(idx int, sub *Subscription) {
			defer wg.Done()
			deadline := time.NewTimer(2 * time.Second)
			defer deadline.Stop()
			for {
				select {
				case <-sub.Events:
					received[idx].Add(1)
				case <-deadline.C:
					return
				}
			}
		}(i, s)
	}

	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				f.Publish([]Event{{Service: "s"}})
			}
		}()
	}
	wg.Wait()

	for i := range received {
		if got := received[i].Load(); got == 0 {
			t.Fatalf("subscriber %d received nothing", i)
		}
	}
}

// A byte-bounded queue drops what would take it over its bytes, keeps
// at least one event however large, and takes released bytes back
// (#142).
func TestFanout_ByteBound(t *testing.T) {
	f := NewFanout()
	big := Event{Rest: strings.Repeat("x", 10_000)}
	size := EventSize(big)
	sub := f.SubscribeBounded(100, 2*size+size/2)
	f.Publish([]Event{big, big, big, big})
	if got := len(sub.Events); got != 2 {
		t.Fatalf("%d events queued, want 2", got)
	}
	if got := sub.Dropped(); got != 2 {
		t.Fatalf("dropped %d, want 2", got)
	}
	<-sub.Events
	if got := sub.Release(); got != size {
		t.Fatalf("Release = %d, want %d", got, size)
	}
	<-sub.Events
	sub.Release()
	huge := Event{Rest: strings.Repeat("x", 100_000)}
	f.Publish([]Event{huge})
	if got := len(sub.Events); got != 1 {
		t.Fatalf("an event larger than the bound was not queued into an empty queue")
	}
}

// An owner that takes events without releasing them never blocks
// Publish: once the size queue is full the fan-out drops instead
// (#142 review R1).
func TestFanout_UnreleasedSizesDoNotBlockPublish(t *testing.T) {
	f := NewFanout()
	sub := f.SubscribeBounded(2, 1<<30)
	ev := Event{Rest: "x"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10; i++ {
			f.Publish([]Event{ev})
			if len(sub.Events) > 0 {
				<-sub.Events
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Publish blocked on the size queue")
	}
	if sub.Dropped() == 0 {
		t.Error("no drops once the size queue was full")
	}
	if sub := f.Subscribe(4); sub.sizes != nil {
		t.Error("a subscription without a byte bound has a size queue")
	}
}

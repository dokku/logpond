package ingest

import (
	"sync"
	"sync/atomic"
)

// Fanout broadcasts ingested events to N live subscribers. It is the
// pub-sub seam between the ingest path and the WebSocket live-tail
// server (PRD §7.6). Each subscriber has its own bounded send queue;
// publish drops events for any queue that is full so a slow client
// can't slow the ingest path or the other subscribers.
type Fanout struct {
	mu          sync.RWMutex
	subscribers map[*Subscription]struct{}
}

// Subscription is a live-tail consumer's view onto the fan-out. The
// owner reads Events; Closed signals that Cancel was called and no
// further events will be delivered. Dropped counts the events the
// fan-out skipped because the queue was full, by events or by bytes.
//
// A subscription with a byte bound counts the EventSize of what it
// holds: its owner calls Release for each event it takes off Events,
// in order, and gets back the size Publish computed.
type Subscription struct {
	Events   chan Event
	sizes    chan int64 // the EventSize of each queued event, in order
	mu       sync.Mutex
	closed   bool
	closedCh chan struct{}
	parent   *Fanout
	dropped  atomic.Uint64
	maxBytes int64
	queued   atomic.Int64
}

// NewFanout returns an empty fan-out. The zero value is also usable.
func NewFanout() *Fanout {
	return &Fanout{subscribers: make(map[*Subscription]struct{})}
}

// Subscribe registers a new subscriber with the given send-queue
// capacity. Capacity below 1 is clamped to 1.
func (f *Fanout) Subscribe(capacity int) *Subscription {
	return f.SubscribeBounded(capacity, 0)
}

// SubscribeBounded is Subscribe with the queue also bounded by maxBytes
// of EventSize (0 for no byte bound), so a client that falls behind on
// large events holds a bounded amount of memory (#142).
func (f *Fanout) SubscribeBounded(capacity int, maxBytes int64) *Subscription {
	if capacity < 1 {
		capacity = 1
	}
	sub := &Subscription{
		Events:   make(chan Event, capacity),
		closedCh: make(chan struct{}),
		parent:   f,
		maxBytes: maxBytes,
	}
	if maxBytes > 0 {
		// One more slot than Events: the owner has taken an event and
		// not yet released it while Events has room again.
		sub.sizes = make(chan int64, capacity+1)
	}
	f.mu.Lock()
	if f.subscribers == nil {
		f.subscribers = make(map[*Subscription]struct{})
	}
	f.subscribers[sub] = struct{}{}
	f.mu.Unlock()
	return sub
}

// Publish broadcasts events to every active subscriber. Subscribers
// whose queue is full record a drop and skip the event; they do not
// block the publisher. Safe for concurrent callers.
func (f *Fanout) Publish(events []Event) {
	if len(events) == 0 {
		return
	}
	f.mu.RLock()
	subs := make([]*Subscription, 0, len(f.subscribers))
	for s := range f.subscribers {
		subs = append(subs, s)
	}
	f.mu.RUnlock()

	var sizes []int64
	for _, s := range subs {
		if s.maxBytes > 0 && sizes == nil {
			sizes = make([]int64, len(events))
			for i, ev := range events {
				sizes[i] = EventSize(ev)
			}
		}
		for i, ev := range events {
			var size int64
			if sizes != nil {
				size = sizes[i]
			}
			s.publish(ev, size)
		}
	}
}

// SubscriberCount returns the number of live subscribers.
func (f *Fanout) SubscriberCount() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.subscribers)
}

func (f *Fanout) remove(sub *Subscription) {
	f.mu.Lock()
	delete(f.subscribers, sub)
	f.mu.Unlock()
}

func (s *Subscription) publish(ev Event, size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if s.maxBytes > 0 && s.queued.Load()+size > s.maxBytes && len(s.Events) > 0 {
		s.dropped.Add(1)
		return
	}
	// A full size queue, from an owner that has not released what it
	// took, also drops, so publish never blocks under s.mu.
	if len(s.Events) == cap(s.Events) || (s.maxBytes > 0 && len(s.sizes) == cap(s.sizes)) {
		s.dropped.Add(1)
		return
	}
	// The size goes first, so the owner that takes the event finds its
	// size queued; s.mu keeps the two queues in step.
	if s.maxBytes > 0 {
		s.sizes <- size
		s.queued.Add(size)
	}
	s.Events <- ev
}

// Release gives back the bytes of the event just taken off Events, on a
// subscription with a byte bound, and returns its EventSize; on one
// without a byte bound it returns 0.
func (s *Subscription) Release() int64 {
	if s.maxBytes <= 0 {
		return 0
	}
	size := <-s.sizes
	s.queued.Add(-size)
	return size
}

// Dropped returns how many events the fan-out skipped for this
// subscriber because its queue was full.
func (s *Subscription) Dropped() uint64 { return s.dropped.Load() }

// Cancel deregisters the subscription from its fan-out and closes the
// Events channel. Safe to call multiple times.
func (s *Subscription) Cancel() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	close(s.closedCh)
	close(s.Events)
	s.mu.Unlock()
	if s.parent != nil {
		s.parent.remove(s)
	}
}

// Done returns a channel closed when the subscription is cancelled.
func (s *Subscription) Done() <-chan struct{} { return s.closedCh }

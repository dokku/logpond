// Package segmentlock is a per-segment keyed lock shared by every path
// that downloads a segment into rehydrated/ or removes a segment's local
// file (#156): the rehydrate jobs hold it across their whole
// read-download-mark flow, and manual evict, the TTL evictor and
// retention try it before removing a file.
//
// It is a leaf package with no Logpond imports, so any package can use
// it without an import cycle. The lock is package-level, so every server
// in the process shares it.
package segmentlock

import (
	"context"
	"sync"
)

type entry struct {
	ch   chan struct{} // holds one token while the lock is held
	refs int           // holders plus waiters
}

var (
	mu      sync.Mutex
	entries = map[string]*entry{}
)

func acquireEntry(id string) *entry {
	mu.Lock()
	defer mu.Unlock()
	e := entries[id]
	if e == nil {
		e = &entry{ch: make(chan struct{}, 1)}
		entries[id] = e
	}
	e.refs++
	return e
}

func releaseEntry(id string, e *entry) {
	mu.Lock()
	defer mu.Unlock()
	e.refs--
	if e.refs == 0 {
		delete(entries, id)
	}
}

// Lock waits for the segment's lock and returns its unlock function, or
// ctx's error if ctx ends first. Never call it while holding a catalog
// transaction or connection: the catalog has a single connection, and a
// holder may need it before it unlocks.
func Lock(ctx context.Context, id string) (unlock func(), err error) {
	e := acquireEntry(id)
	select {
	case e.ch <- struct{}{}:
		return unlocker(id, e), nil
	case <-ctx.Done():
		releaseEntry(id, e)
		return nil, ctx.Err()
	}
}

// TryLock takes the segment's lock if it is free. ok is false, and
// unlock nil, when someone else holds it.
func TryLock(id string) (unlock func(), ok bool) {
	e := acquireEntry(id)
	select {
	case e.ch <- struct{}{}:
		return unlocker(id, e), true
	default:
		releaseEntry(id, e)
		return nil, false
	}
}

func unlocker(id string, e *entry) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			<-e.ch
			releaseEntry(id, e)
		})
	}
}

// held reports how many IDs have an entry, for tests.
func held() int {
	mu.Lock()
	defer mu.Unlock()
	return len(entries)
}

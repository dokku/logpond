package auth

import (
	"context"
	"sync"
)

// streamRegistry holds a cancel func for every live-tail request in
// progress, so sign-out, disable, delete, password reset, token revoke
// and session eviction close the user's open streams. It holds one entry
// per request, bounded by the WebSocket servers' client limits, and an
// entry is removed when its handler returns.
type streamRegistry struct {
	mu      sync.Mutex
	next    uint64
	entries map[uint64]streamEntry
}

type streamEntry struct {
	userID, sessionHash, tokenID string
	cancel                       context.CancelFunc
}

func newStreamRegistry() *streamRegistry {
	return &streamRegistry{entries: map[uint64]streamEntry{}}
}

func (s *streamRegistry) add(e streamEntry) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	s.entries[s.next] = e
	return s.next
}

func (s *streamRegistry) remove(id uint64) {
	s.mu.Lock()
	delete(s.entries, id)
	s.mu.Unlock()
}

func (s *streamRegistry) cancelWhere(match func(streamEntry) bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.entries {
		if match(e) {
			e.cancel()
			n++
		}
	}
	return n
}

// CancelUser closes every stream of a user.
func (s *streamRegistry) cancelUser(userID string) int {
	return s.cancelWhere(func(e streamEntry) bool { return e.userID == userID })
}

func (s *streamRegistry) cancelSessions(hashes []string) int {
	if len(hashes) == 0 {
		return 0
	}
	set := make(map[string]bool, len(hashes))
	for _, h := range hashes {
		set[h] = true
	}
	return s.cancelWhere(func(e streamEntry) bool { return e.sessionHash != "" && set[e.sessionHash] })
}

func (s *streamRegistry) cancelTokens(ids []string) int {
	if len(ids) == 0 {
		return 0
	}
	set := make(map[string]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return s.cancelWhere(func(e streamEntry) bool { return e.tokenID != "" && set[e.tokenID] })
}

func (s *streamRegistry) size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

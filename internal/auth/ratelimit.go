package auth

import (
	"strings"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/config"
)

// Sign-in rate limits (section 12 of the #157 plan).
const (
	limitWindow      = 15 * time.Minute
	pairMaxFailures  = 5
	pairFirstBlock   = time.Minute
	pairMaxBlock     = 15 * time.Minute
	ipMaxFailures    = 30
	ipBlock          = 15 * time.Minute
	limiterMapCap    = 10000
	limiterPruneTick = time.Minute
	maxLimitUsername = 128
)

type limitEntry struct {
	windowStart  time.Time
	failures     int
	strikes      int
	blockedUntil time.Time
	lastSeen     time.Time
}

// limitMap is one bounded map of limiter entries.
type limitMap struct {
	m map[string]*limitEntry
}

func (lm *limitMap) get(key string, now time.Time, create bool) (*limitEntry, bool) {
	if e, ok := lm.m[key]; ok {
		return e, true
	}
	if !create {
		return nil, true
	}
	if len(lm.m) >= limiterMapCap && !lm.evictOne(now) {
		// Every entry is blocked: refuse the new key (fail closed).
		return nil, false
	}
	e := &limitEntry{lastSeen: now}
	lm.m[key] = e
	return e, true
}

// evictOne drops the least recently seen unblocked entry.
func (lm *limitMap) evictOne(now time.Time) bool {
	var oldestKey string
	var oldest time.Time
	for k, e := range lm.m {
		if now.Before(e.blockedUntil) {
			continue
		}
		if oldestKey == "" || e.lastSeen.Before(oldest) {
			oldestKey, oldest = k, e.lastSeen
		}
	}
	if oldestKey == "" {
		return false
	}
	delete(lm.m, oldestKey)
	return true
}

func (lm *limitMap) prune(now time.Time) {
	for k, e := range lm.m {
		if now.After(e.blockedUntil) && now.Sub(e.windowStart) > limitWindow {
			delete(lm.m, k)
		}
	}
}

// Limiter kinds: sign-in and the current-password check.
const (
	limitSignIn  = "signin"
	limitCurrent = "current"
)

type limiter struct {
	mu        sync.Mutex
	pair      limitMap
	ip        limitMap
	current   limitMap
	ipRule    bool
	lastPrune time.Time
}

func newLimiter(ipRule bool) *limiter {
	return &limiter{
		pair:    limitMap{m: map[string]*limitEntry{}},
		ip:      limitMap{m: map[string]*limitEntry{}},
		current: limitMap{m: map[string]*limitEntry{}},
		ipRule:  ipRule,
	}
}

// LimitUsername is the username part of a limiter key: the lowercased
// name when it is a valid username of at most 128 bytes, else one fixed
// bucket.
func LimitUsername(name string) string {
	if len(name) > maxLimitUsername || !config.ValidUsername(name) {
		return "<invalid>"
	}
	return strings.ToLower(name)
}

func (l *limiter) pairMap(kind string) *limitMap {
	if kind == limitCurrent {
		return &l.current
	}
	return &l.pair
}

func (l *limiter) maybePrune(now time.Time) {
	if now.Sub(l.lastPrune) < limiterPruneTick {
		return
	}
	l.lastPrune = now
	l.pair.prune(now)
	l.ip.prune(now)
	l.current.prune(now)
}

// blocked returns how long the attempt is refused for, or 0.
func (l *limiter) blocked(kind, clientKey, user string, now time.Time) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.maybePrune(now)
	var wait time.Duration
	if e, ok := l.pairMap(kind).m[clientKey+"\x00"+user]; ok && now.Before(e.blockedUntil) {
		wait = e.blockedUntil.Sub(now)
	}
	if l.ipRule && kind == limitSignIn {
		if e, ok := l.ip.m[clientKey]; ok && now.Before(e.blockedUntil) {
			wait = max(wait, e.blockedUntil.Sub(now))
		}
	}
	return wait
}

func bump(e *limitEntry, now time.Time) {
	if now.Sub(e.windowStart) > limitWindow {
		e.windowStart, e.failures = now, 0
	}
	e.failures++
	e.lastSeen = now
}

// fail records a failed attempt. It returns false when a map is full of
// blocked entries and the attempt's key could not be stored; the caller
// then refuses the attempt (fail closed).
func (l *limiter) fail(kind, clientKey, user string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	ok := true
	if e, stored := l.pairMap(kind).get(clientKey+"\x00"+user, now, true); !stored {
		ok = false
	} else {
		bump(e, now)
		if e.failures >= pairMaxFailures {
			block := pairFirstBlock << e.strikes
			if block > pairMaxBlock || block <= 0 {
				block = pairMaxBlock
			}
			e.blockedUntil = now.Add(block)
			e.strikes++
			e.failures = 0
			e.windowStart = now
		}
	}
	if l.ipRule && kind == limitSignIn {
		if e, stored := l.ip.get(clientKey, now, true); !stored {
			ok = false
		} else {
			bump(e, now)
			if e.failures >= ipMaxFailures {
				e.blockedUntil = now.Add(ipBlock)
				e.failures = 0
				e.windowStart = now
			}
		}
	}
	return ok
}

// full reports whether a new key could not be stored right now.
func (l *limiter) full(kind, clientKey, user string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	check := func(lm *limitMap, key string) bool {
		if _, ok := lm.m[key]; ok || len(lm.m) < limiterMapCap {
			return false
		}
		for _, e := range lm.m {
			if !now.Before(e.blockedUntil) {
				return false
			}
		}
		return true
	}
	if check(l.pairMap(kind), clientKey+"\x00"+user) {
		return true
	}
	return l.ipRule && kind == limitSignIn && check(&l.ip, clientKey)
}

// success clears the pair.
func (l *limiter) success(kind, clientKey, user string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.pairMap(kind).m, clientKey+"\x00"+user)
}

// sizes returns the map sizes (tests).
func (l *limiter) sizes() (int, int, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.pair.m), len(l.ip.m), len(l.current.m)
}

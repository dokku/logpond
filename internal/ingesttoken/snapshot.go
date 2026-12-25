package ingesttoken

import (
	"sync/atomic"

	"github.com/dokku/logpond/internal/ingest"
)

// Usage is one token's last use on one source. Ingest touches it
// without a lock; the registry's writer flushes the dirty ones.
type Usage struct {
	last  atomic.Int64 // unix seconds; 0 = never
	dirty atomic.Bool

	// Set by the registry under its lock. id is the catalog row of a
	// UI token; config marks a config or env token, written to
	// ingest_token_usage by (source, fp).
	source string
	fp     string
	id     string
	config bool
}

// Touch records a use at nowUnix. It writes at most once per second per
// token, so concurrent ingest goroutines mostly only read the shared
// cache line. Two goroutines can race so that last steps back by a
// second until the next request; last used is shown to the minute, so
// that is accepted rather than paying for a CompareAndSwap loop.
func (u *Usage) Touch(nowUnix int64) {
	if nowUnix > u.last.Load() {
		u.last.Store(nowUnix)
		u.dirty.Store(true)
	}
}

// SourceAuth is one source's ingest auth: whether a token is required,
// and the hashes of the tokens that are accepted.
type SourceAuth struct {
	Required bool
	tokens   map[[32]byte]*Usage
}

// Match reports whether bearer is one of the source's tokens, and
// returns its usage. A nil SourceAuth, or one without tokens, matches
// nothing without hashing.
func (a *SourceAuth) Match(bearer string) (*Usage, bool) {
	if a == nil || len(a.tokens) == 0 || bearer == "" {
		return nil, false
	}
	u, ok := a.tokens[Hash(bearer)]
	return u, ok
}

// Snapshot is every configured source's ingest auth. It is never
// changed after it is published.
type Snapshot struct {
	sources map[string]*SourceAuth
}

// Source returns the source's auth, or nil (open, no tokens).
func (s *Snapshot) Source(name string) *SourceAuth {
	if s == nil {
		return nil
	}
	return s.sources[name]
}

// Published is one config's sources: the extractors and the ingest
// auth, swapped together so a request reads both from the same config
// (#197).
type Published struct {
	Extractors map[string]*ingest.Extractor
	Auth       *Snapshot
}

// StaticPublished builds a config-only Published from a source -> token
// list map, with no catalog behind it. Tests use it, and so does the
// API server when it is built without a registry.
func StaticPublished(extractors map[string]*ingest.Extractor, tokens map[string][]string) *Published {
	snap := &Snapshot{sources: map[string]*SourceAuth{}}
	for name, list := range tokens {
		if len(list) == 0 {
			continue
		}
		sa := &SourceAuth{Required: true, tokens: map[[32]byte]*Usage{}}
		for _, t := range list {
			h := Hash(t)
			sa.tokens[h] = &Usage{source: name, fp: fingerprintOf(h), config: true}
		}
		snap.sources[name] = sa
	}
	return &Published{Extractors: extractors, Auth: snap}
}

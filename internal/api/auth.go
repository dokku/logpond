// Per-source bearer-token authentication for the ingest endpoint. See
// PRD §7.1.5. Sources with an empty token list bypass the check; sources
// with at least one token require `Authorization: Bearer <token>` to
// match one of the configured tokens via constant-time compare.

package api

import (
	"crypto/subtle"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/auth"

	"github.com/prometheus/client_golang/prometheus"
)

// tokenMap is the per-source list of accepted bearer tokens. A nil or
// empty slice for a source means "auth not required."
type tokenMap map[string][]string

// authChecker checks a request against its source's token list and
// rate-limits the failure warnings. The token lists live in the
// server's source snapshot (#197), so a request's extractor and its
// tokens always come from the same config.
type authChecker struct {
	logger  *slog.Logger
	counter *prometheus.CounterVec

	mu          sync.Mutex
	lastWarn    map[string]time.Time // source -> last warning time
	warnEvery   time.Duration        // typically 1 minute
	tokenPrefix int                  // fingerprint length, default 6
}

// newAuthChecker builds a checker. counter may be nil during unit
// tests; the rate-limiter still works.
func newAuthChecker(logger *slog.Logger, counter *prometheus.CounterVec) *authChecker {
	if logger == nil {
		logger = slog.Default()
	}
	a := &authChecker{
		logger:      logger,
		counter:     counter,
		lastWarn:    make(map[string]time.Time),
		warnEvery:   time.Minute,
		tokenPrefix: 6,
	}
	return a
}

// check returns true when the request is allowed to proceed. tokens is
// the source's token list; an empty list means the source is open
// (PRD §7.1.5). On failure
// it writes the 401 response, sets `WWW-Authenticate: Bearer`, increments
// the auth-failures counter, and emits a rate-limited warning log
// (one per minute per source) carrying the source name and a 6-character
// token fingerprint.
func (a *authChecker) check(w http.ResponseWriter, r *http.Request, source string, tokens []string) bool {
	if len(tokens) == 0 {
		return true
	}

	offered, ok := extractBearer(r.Header.Get("Authorization"))
	if ok && matchesAny(offered, tokens) {
		return true
	}

	w.Header().Set("WWW-Authenticate", "Bearer")
	writeError(w, http.StatusUnauthorized, "unauthorized",
		"Authentication required for source '"+source+"'.", nil)

	if a.counter != nil {
		a.counter.WithLabelValues(source).Inc()
	}
	a.logFailure(source, offered)
	return false
}

// extractBearer pulls the token out of an `Authorization: Bearer <tok>`
// header; see auth.ParseBearer, which the sign-in middleware shares.
func extractBearer(header string) (string, bool) { return auth.ParseBearer(header) }

// matchesAny returns true when offered constant-time-equals any of the
// configured tokens. We compare against every entry to avoid leaking the
// list length through timing.
func matchesAny(offered string, tokens []string) bool {
	off := []byte(offered)
	hit := 0
	for _, t := range tokens {
		if subtle.ConstantTimeCompare(off, []byte(t)) == 1 {
			hit = 1
		}
	}
	return hit == 1
}

// logFailure emits at most one warning per source per warnEvery window.
// fingerprint is the first tokenPrefix characters of the offered token,
// or "(none)" when no bearer was supplied.
func (a *authChecker) logFailure(source, offered string) {
	a.mu.Lock()
	last, ok := a.lastWarn[source]
	now := time.Now()
	if ok && now.Sub(last) < a.warnEvery {
		a.mu.Unlock()
		return
	}
	a.lastWarn[source] = now
	a.mu.Unlock()

	fp := "(none)"
	if offered != "" {
		n := a.tokenPrefix
		if n > len(offered) {
			n = len(offered)
		}
		fp = offered[:n]
	}
	a.logger.Warn("ingest auth rejected", "source", source, "token_fingerprint", fp)
}

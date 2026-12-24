// Per-source bearer-token authentication for the ingest endpoint. See
// PRD §7.1.5. A source requires `Authorization: Bearer <token>` when its
// config has tokens or its Require a token switch is on (#160). The
// offered token is hashed and looked up among the source's config and
// UI tokens, as API tokens are.

package api

import (
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/ingesttoken"

	"github.com/prometheus/client_golang/prometheus"
)

// authChecker checks a request against its source's tokens and
// rate-limits the failure warnings. The tokens live in the server's
// source snapshot (#197), so a request's extractor and its tokens
// always come from the same config.
type authChecker struct {
	logger  *slog.Logger
	counter *prometheus.CounterVec

	mu        sync.Mutex
	lastWarn  map[string]time.Time // source -> last warning time
	warnEvery time.Duration        // typically 1 minute
	now       func() time.Time
}

// newAuthChecker builds a checker. counter may be nil during unit
// tests; the rate-limiter still works.
func newAuthChecker(logger *slog.Logger, counter *prometheus.CounterVec) *authChecker {
	if logger == nil {
		logger = slog.Default()
	}
	a := &authChecker{
		logger:    logger,
		counter:   counter,
		lastWarn:  make(map[string]time.Time),
		warnEvery: time.Minute,
		now:       time.Now,
	}
	return a
}

// check returns true when the request is allowed to proceed. sa is the
// source's auth from the snapshot; nil means open with no tokens. A
// bearer that matches one of the source's tokens is touched for last
// used, whether or not the source requires a token. On failure it
// writes the 401 response, sets `WWW-Authenticate: Bearer`, increments
// the auth-failures counter, and emits a rate-limited warning log (one
// per minute per source) with the source name and the offered token's
// 8-hex sha256 fingerprint, as the Sources tab shows it.
func (a *authChecker) check(w http.ResponseWriter, r *http.Request, source string, sa *ingesttoken.SourceAuth) bool {
	offered, ok := extractBearer(r.Header.Get("Authorization"))
	if ok {
		if u, hit := sa.Match(offered); hit {
			u.Touch(a.now().Unix())
			return true
		}
	}
	if sa == nil || !sa.Required {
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

// logFailure emits at most one warning per source per warnEvery window.
// The fingerprint is the first 8 hex characters of the offered token's
// sha256 (#160), or "(none)" when no bearer was supplied.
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
		fp = "#" + ingesttoken.Fingerprint(offered)
	}
	a.logger.Warn("ingest auth rejected", "source", source, "token_fingerprint", fp)
}

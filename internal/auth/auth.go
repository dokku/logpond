// Package auth is Logpond's sign-in for the UI and API (issue #157):
// users and roles, sessions, API tokens, trusted reverse-proxy headers,
// the route policy and the access middleware. Auth is off unless
// auth.enabled is set; see docs/authentication.md.
package auth

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

// Principal is who a request acts as.
type Principal struct {
	User catalog.User
	// Role is the effective role: the stored role, or admin through the
	// proxy admin group.
	Role   string
	Method string // session | token | proxy | none
	// Token fields, for bearer principals.
	TokenID   string
	TokenName string
	ReadOnly  bool
	// Session fields, for session principals.
	SessionHash       string
	SessionLastSeen   time.Time
	AbsoluteExpiresAt time.Time
	// GroupAdmin is set when the proxy admin group granted admin.
	GroupAdmin bool
	// Anonymous is set when auth is off.
	Anonymous bool
}

// IsAdmin reports whether the principal has the admin role.
func (p *Principal) IsAdmin() bool { return p != nil && p.Role == catalog.RoleAdmin }

// Browser reports whether the principal signed in through a browser
// (a session cookie or a trusted proxy header), not a bearer token.
func (p *Principal) Browser() bool {
	return p != nil && (p.Method == audit.MethodSession || p.Method == audit.MethodProxy)
}

// Actor returns the audit actor for the principal.
func (p *Principal) Actor(r *http.Request) audit.Actor {
	if p == nil || p.Anonymous {
		return audit.Anonymous(ClientIP(r), ClientKey(r))
	}
	kind := audit.KindPerson
	if p.User.Kind == catalog.UserKindService {
		kind = audit.KindService
	}
	return audit.Actor{UserID: p.User.ID, Name: p.User.Username, Kind: kind, Method: p.Method,
		TokenName: p.TokenName, ClientIP: ClientIP(r), Key: ClientKey(r)}
}

type principalKey struct{}

// WithPrincipal returns ctx carrying p.
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// FromContext returns the request's principal, or nil.
func FromContext(ctx context.Context) *Principal {
	p, _ := ctx.Value(principalKey{}).(*Principal)
	return p
}

// AnonymousAdmin is the principal when auth is off: everything is
// allowed, as before sign-in existed.
func AnonymousAdmin() *Principal {
	return &Principal{Role: catalog.RoleAdmin, Method: audit.MethodNone, Anonymous: true}
}

// Options configures a Service.
type Options struct {
	Config  config.Auth
	Catalog *catalog.Catalog
	Audit   *audit.Recorder
	Logger  *slog.Logger
	// Failures counts sign-in and token failures by kind
	// (logpond_auth_failures_total). Nil means not counted.
	Failures *prometheus.CounterVec
	// Now is the clock (tests).
	Now func() time.Time
}

// Service holds auth state: config, the signing secret, the hasher, the
// limiter and the live-stream registry.
type Service struct {
	cfg      config.Auth
	cat      *catalog.Catalog
	audit    *audit.Recorder
	logger   *slog.Logger
	failures *prometheus.CounterVec
	now      func() time.Time

	secret  []byte
	trusted []netip.Prefix
	idle    time.Duration
	maxLife time.Duration

	hasher  *hasher
	limiter *limiter
	streams *streamRegistry
	cop     *http.CrossOriginProtection
	warn    *warnTimer

	forbidden http.HandlerFunc
}

// New builds a Service. With auth.enabled off it still answers
// Enabled() and the trusted-proxy helpers, and enforces nothing.
func New(ctx context.Context, opts Options) (*Service, error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	s := &Service{
		cfg:      opts.Config,
		cat:      opts.Catalog,
		audit:    opts.Audit,
		logger:   opts.Logger,
		failures: opts.Failures,
		now:      opts.Now,
		trusted:  opts.Config.Proxy.TrustedPrefixes(),
		idle:     opts.Config.IdleTimeoutDuration(),
		maxLife:  opts.Config.MaxLifetimeDuration(),
		hasher:   newHasher(),
		streams:  newStreamRegistry(),
		cop:      newCrossOrigin(),
		warn:     &warnTimer{},
	}
	// With trusted_proxies explicitly empty every client may share the
	// proxy's address, so the per-IP block could lock everyone out.
	ipRule := !(opts.Config.Proxy.TrustedProxiesExplicit && len(opts.Config.Proxy.TrustedProxies) == 0)
	s.limiter = newLimiter(ipRule)
	if !opts.Config.Enabled {
		return s, nil
	}
	if opts.Catalog == nil {
		return nil, errors.New("auth: catalog required when auth is enabled")
	}
	if opts.Config.Session.Secret != "" {
		s.secret = []byte(opts.Config.Session.Secret)
	} else {
		sec, err := opts.Catalog.SessionSecret(ctx, func() ([]byte, error) {
			b := make([]byte, 32)
			_, err := rand.Read(b)
			return b, err
		})
		if err != nil {
			return nil, fmt.Errorf("auth: loading session secret: %w", err)
		}
		s.secret = sec
	}
	return s, nil
}

func newCrossOrigin() *http.CrossOriginProtection {
	cop := http.NewCrossOriginProtection()
	cop.AddInsecureBypassPattern("/ingest/")
	return cop
}

// defaultCrossOrigin is the check for a nil Service.
var defaultCrossOrigin = newCrossOrigin()

// checkOrigin refuses a browser's cross-origin request that can change
// something, by Sec-Fetch-Site or else Origin. A client that sends
// neither (curl, a script, `logpond seal`) passes. A nil Service checks.
func (s *Service) checkOrigin(r *http.Request) error {
	if s == nil || s.cop == nil {
		return defaultCrossOrigin.Check(r)
	}
	return s.cop.Check(r)
}

// Enabled reports whether sign-in is on. A nil Service is off.
func (s *Service) Enabled() bool { return s != nil && s.cfg.Enabled }

// Config returns the auth config.
func (s *Service) Config() config.Auth { return s.cfg }

// Catalog returns the catalog.
func (s *Service) Catalog() *catalog.Catalog { return s.cat }

// ProxyEnabled reports whether proxy-header sign-in is configured.
func (s *Service) ProxyEnabled() bool { return s.Enabled() && s.cfg.Proxy.UserHeader != "" }

// SetForbiddenRenderer sets the page shown for a 403 on a page request
// (the UI's forbidden page).
func (s *Service) SetForbiddenRenderer(h http.HandlerFunc) {
	if s != nil {
		s.forbidden = h
	}
}

func (s *Service) countFailure(kind string) {
	if s.failures != nil {
		s.failures.WithLabelValues(kind).Inc()
	}
}

// Run deletes expired sessions hourly until ctx is done.
func (s *Service) Run(ctx context.Context) {
	if !s.Enabled() {
		return
	}
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		if n, err := s.cat.DeleteExpiredSessions(ctx, s.now()); err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("auth: deleting expired sessions failed", "err", err)
			}
		} else if n > 0 {
			s.logger.Info("auth: deleted expired sessions", "count", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// secureCookie decides the cookie's Secure flag for a request.
func (s *Service) secureCookie(r *http.Request) bool {
	switch s.cfg.Session.SecureCookie {
	case "always":
		return true
	case "never":
		return false
	}
	return RequestHTTPS(r)
}

// Cookie names: the __Host- prefix needs Secure, so plain HTTP uses the
// bare name. Only the name matching the request's Secure decision is
// read.
const (
	cookieSecure = "__Host-logpond_session"
	cookiePlain  = "logpond_session"
)

func (s *Service) cookieName(r *http.Request) string {
	if s.secureCookie(r) {
		return cookieSecure
	}
	return cookiePlain
}

func (s *Service) setCookie(w http.ResponseWriter, r *http.Request, id string, absolute time.Time) {
	maxAge := s.idle
	if until := absolute.Sub(s.now()); until < maxAge {
		maxAge = until
	}
	http.SetCookie(w, &http.Cookie{
		Name:     s.cookieName(r),
		Value:    signSession(s.secret, id),
		Path:     "/",
		MaxAge:   max(int(maxAge.Seconds()), 1),
		HttpOnly: true,
		Secure:   s.secureCookie(r),
		SameSite: http.SameSiteLaxMode,
	})
}

func (s *Service) clearCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{Name: s.cookieName(r), Value: "", Path: "/", MaxAge: -1, HttpOnly: true,
		Secure: s.secureCookie(r), SameSite: http.SameSiteLaxMode})
}

// startSession creates a session for u and sets its cookie. absolute
// keeps an existing absolute expiry on rotation (zero for a new
// sign-in).
func (s *Service) startSession(ctx context.Context, w http.ResponseWriter, r *http.Request, u catalog.User, absolute time.Time) error {
	id, err := newSessionID()
	if err != nil {
		return err
	}
	now := s.now().UTC()
	if absolute.IsZero() {
		absolute = now.Add(s.maxLife)
	}
	expires := now.Add(s.idle)
	if expires.After(absolute) {
		expires = absolute
	}
	evicted, err := s.cat.CreateSession(ctx, catalog.Session{IDHash: HashToken(id), UserID: u.ID, CreatedAt: now,
		LastSeenAt: now, ExpiresAt: expires, AbsoluteExpiresAt: absolute})
	if err != nil {
		return err
	}
	s.streams.cancelSessions(evicted)
	_ = s.cat.TouchUserSeen(ctx, u.ID, now, nil)
	s.setCookie(w, r, id, absolute)
	return nil
}

func newID() string { return uuid.NewString() }

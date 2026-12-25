package auth

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/go-chi/chi/v5"
)

// RouteFinder resolves a request to its chi route pattern (a *chi.Mux).
type RouteFinder interface {
	Find(rctx *chi.Context, method, path string) string
}

// AccessOptions configures the access middleware. Service and Audit are
// independent: a nil (or disabled) Service enforces nothing, and a nil
// Audit records nothing.
type AccessOptions struct {
	Service *Service
	Audit   *audit.Recorder
	Router  RouteFinder
	Logger  *slog.Logger
}

type routeKey struct{}

// RouteInfo is the resolved route pattern and its policy.
type RouteInfo struct {
	Pattern string
	Rule    Rule
}

// RouteFrom returns the route the access middleware resolved.
func RouteFrom(ctx context.Context) (RouteInfo, bool) {
	ri, ok := ctx.Value(routeKey{}).(RouteInfo)
	return ri, ok
}

// Paths the must-change restriction lets through.
func mustChangeAllowed(method, pattern string) bool {
	switch method + " " + pattern {
	case "GET /account/password", "POST /account/password", "POST /logout", "GET /api/account", "POST /api/account/password":
		return true
	}
	return pattern == "/static/*"
}

// Access is the one middleware that resolves the route, applies the
// policy and records write requests in the audit log. Install it after
// RealIP and Recoverer, with CapturePeer before RealIP.
func Access(opts AccessOptions) func(http.Handler) http.Handler {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	s := opts.Service
	rec := opts.Audit
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path := r.URL.RawPath
			if path == "" {
				path = r.URL.Path
			}
			pattern := ""
			if opts.Router != nil {
				pattern = opts.Router.Find(chi.NewRouteContext(), r.Method, path)
			}
			on := s.Enabled()
			if pattern == "" {
				if !on && s.refuseAnonymous(w, r, Rule{}) {
					return
				}
				// No route: chi answers 404/405. With auth on, only a
				// signed-in caller learns which paths exist.
				if on {
					if p, _ := s.resolve(r); p == nil {
						s.unauthorized(w, r)
						return
					}
				}
				next.ServeHTTP(w, r)
				return
			}
			rule := Classify(r.Method, pattern)
			ctx := context.WithValue(r.Context(), routeKey{}, RouteInfo{Pattern: pattern, Rule: rule})

			var pending *audit.Pending
			var cw *captureWriter
			if rec != nil && rule.Access == AccessWrite {
				ctx, pending = audit.Begin(ctx, r.Method+" "+pattern, audit.Anonymous(ClientIP(r), ClientKey(r)))
				cw = &captureWriter{ResponseWriter: w, status: http.StatusOK}
				w = cw
				defer func() {
					rec.Finish(ctx, pending, cw.status, cw.code())
				}()
			}
			r = r.WithContext(ctx)

			if !on && s.refuseAnonymous(w, r, rule) {
				return
			}

			if rule.Open() {
				if on && !safeMethod(r.Method) && rule.Num == "3" {
					if err := s.checkOrigin(r); err != nil {
						action := "auth.sign_in"
						if pattern == "/logout" {
							action = "auth.sign_out"
						}
						if pattern != "/static/*" {
							rec.Record(ctx, audit.Event{Action: action, Outcome: audit.OutcomeFailure, Request: r.Method + " " + pattern,
								Pattern: r.Method + " " + pattern, Status: http.StatusForbidden, Code: "cross_origin",
								Details: map[string]any{"reason": "cross_origin"}})
						}
						s.reject(w, r, http.StatusForbidden, "cross_origin", "cross-origin request refused")
						return
					}
				}
				next.ServeHTTP(w, r)
				return
			}

			if !on {
				p := AnonymousAdmin()
				ctx := WithPrincipal(r.Context(), p)
				ctx = audit.WithActor(ctx, p.Actor(r))
				r = r.WithContext(ctx)
				next.ServeHTTP(w, r)
				return
			}

			p, d := s.resolve(r)
			if d != nil {
				ev := audit.Event{Action: d.action, Outcome: audit.OutcomeFailure, Request: r.Method + " " + pattern,
					Pattern: r.Method + " " + pattern, Status: d.status, Code: d.code,
					Target: audit.Target{Type: targetTypeFor(d.action), Name: d.target}, Details: map[string]any{"reason": d.reason}}
				if pending != nil {
					// Folded into the request's own failure row.
					audit.Annotate(r.Context(), d.action, ev.Target, ev.Details)
				} else {
					rec.Record(r.Context(), ev)
				}
				s.reject(w, r, d.status, d.code, d.message)
				return
			}
			if p == nil {
				s.unauthorized(w, r)
				return
			}
			ctx = WithPrincipal(r.Context(), p)
			ctx = audit.WithActor(ctx, p.Actor(r))
			r = r.WithContext(ctx)

			if rule.Level == LevelMetrics && p.Method != audit.MethodToken {
				s.unauthorized(w, r)
				return
			}
			if p.Method == audit.MethodSession && p.User.MustChangePassword && !mustChangeAllowed(r.Method, pattern) {
				s.mustChange(w, r)
				return
			}
			if rule.Level == LevelAdmin && !p.IsAdmin() {
				s.reject(w, r, http.StatusForbidden, "forbidden", "you need the admin role")
				return
			}
			if p.ReadOnly && rule.Access != AccessRead {
				s.reject(w, r, http.StatusForbidden, "forbidden", "this API token is read-only")
				return
			}
			if rule.BrowserOnly && !p.Browser() {
				s.reject(w, r, http.StatusForbidden, "session_required", "this action needs a browser sign-in, not an API token")
				return
			}
			if !safeMethod(r.Method) {
				if err := s.checkOrigin(r); err != nil {
					s.reject(w, r, http.StatusForbidden, "cross_origin", crossOriginMsg)
					return
				}
			}
			upgrade := isWebSocket(r)
			if safeMethod(r.Method) && !upgrade && crossSite(r, rule) {
				s.refuseCrossSite(w, r)
				return
			}
			if upgrade && p.Browser() && !sameOrigin(r) {
				s.reject(w, r, http.StatusForbidden, "cross_origin", "cross-origin WebSocket refused")
				return
			}
			if p.Method == audit.MethodSession {
				s.slide(w, r, p)
			}
			if upgrade {
				ctx, done := s.trackStream(r.Context(), p)
				defer done()
				r = r.WithContext(ctx)
			}
			next.ServeHTTP(w, r)
		})
	}
}

func targetTypeFor(action string) string {
	if action == "auth.token" {
		return "token"
	}
	return "user"
}

func isWebSocket(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}

// sameOrigin is the WebSocket origin check for cookie and proxy
// principals: Sec-Fetch-Site same-origin, or an Origin whose host is
// the request's Host.
func sameOrigin(r *http.Request) bool {
	if sfs := r.Header.Get("Sec-Fetch-Site"); sfs != "" {
		return sfs == "same-origin"
	}
	o := r.Header.Get("Origin")
	if o == "" {
		return true
	}
	u, err := url.Parse(o)
	return err == nil && strings.EqualFold(u.Host, r.Host)
}

// streamRecheck is how often a session stream re-checks its session.
var streamRecheck = 5 * time.Minute

// trackStream registers a live-tail request so revocations can close
// it. A session stream also ends at the session's absolute lifetime and
// when a periodic re-check finds the session gone or idle-expired.
func (s *Service) trackStream(ctx context.Context, p *Principal) (context.Context, func()) {
	var cancel context.CancelFunc
	if p.Method == audit.MethodSession {
		ctx, cancel = context.WithDeadline(ctx, p.AbsoluteExpiresAt)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	id := s.streams.add(streamEntry{userID: p.User.ID, sessionHash: p.SessionHash, tokenID: p.TokenID, cancel: cancel})
	stop := make(chan struct{})
	if p.Method == audit.MethodSession {
		go func() {
			t := time.NewTicker(streamRecheck)
			defer t.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				case <-t.C:
					ok, err := s.cat.SessionExists(context.WithoutCancel(ctx), p.SessionHash, s.now())
					if err == nil && !ok {
						cancel()
						return
					}
				}
			}
		}()
	}
	return ctx, func() {
		close(stop)
		s.streams.remove(id)
		cancel()
	}
}

// StreamCount returns the number of tracked live-tail requests.
func (s *Service) StreamCount() int { return s.streams.size() }

// Request kinds for responses.
func isAPI(r *http.Request) bool {
	return strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/metrics"
}

func isHTMX(r *http.Request) bool { return r.Header.Get("HX-Request") == "true" }

type errorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// WriteError writes the uniform JSON error envelope.
func WriteError(w http.ResponseWriter, status int, code, msg string) {
	var e errorEnvelope
	e.Error.Code, e.Error.Message = code, msg
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e)
}

// unauthorized answers a request with no principal: 401 for the API,
// an HX-Redirect for htmx, and a redirect to the sign-in page for pages.
func (s *Service) unauthorized(w http.ResponseWriter, r *http.Request) {
	setCode(w, "unauthorized")
	switch {
	case isAPI(r):
		w.Header().Set("WWW-Authenticate", "Bearer")
		WriteError(w, http.StatusUnauthorized, "unauthorized", "sign in or send an API token")
	case isHTMX(r):
		next := "/"
		if u, err := url.Parse(r.Header.Get("HX-Current-URL")); err == nil {
			next = SafeNext(u.RequestURI())
		}
		w.Header().Set("HX-Redirect", "/login?next="+url.QueryEscape(next))
		w.WriteHeader(http.StatusUnauthorized)
	default:
		http.Redirect(w, r, "/login?next="+url.QueryEscape(SafeNext(r.URL.RequestURI())), http.StatusSeeOther)
	}
}

func (s *Service) mustChange(w http.ResponseWriter, r *http.Request) {
	setCode(w, "password_change_required")
	switch {
	case isAPI(r):
		WriteError(w, http.StatusForbidden, "password_change_required", "choose a new password first")
	case isHTMX(r):
		w.Header().Set("HX-Redirect", "/account/password")
		w.WriteHeader(http.StatusForbidden)
	default:
		http.Redirect(w, r, "/account/password", http.StatusSeeOther)
	}
}

func (s *Service) reject(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	setCode(w, code)
	if isAPI(r) {
		if status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", "Bearer")
		}
		WriteError(w, status, code, msg)
		return
	}
	if status == http.StatusUnauthorized {
		s.unauthorized(w, r)
		return
	}
	if isHTMX(r) || s == nil || s.forbidden == nil || r.Method != http.MethodGet {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(msg + "\n"))
		return
	}
	w.WriteHeader(status)
	s.forbidden(w, r)
}

// SafeNext returns next when it is a local path, else "/". It must
// start with one "/", hold no control character or backslash, parse
// with no scheme or host, and be at most 2KB.
func SafeNext(next string) string {
	if next == "" || len(next) > 2048 || !strings.HasPrefix(next, "/") || strings.HasPrefix(next, "//") {
		return "/"
	}
	for _, c := range next {
		if c < 0x20 || c == 0x7f || c == '\\' {
			return "/"
		}
	}
	u, err := url.Parse(next)
	if err != nil || u.Scheme != "" || u.Host != "" {
		return "/"
	}
	return next
}

// captureWriter records the status and the start of an error body, for
// the audit row. It implements Unwrap so http.ResponseController
// reaches the real writer.
type captureWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	body        []byte
	setCode     string
}

func (c *captureWriter) WriteHeader(code int) {
	if !c.wroteHeader {
		c.status = code
		c.wroteHeader = true
	}
	c.ResponseWriter.WriteHeader(code)
}

func (c *captureWriter) Write(b []byte) (int, error) {
	if !c.wroteHeader {
		c.WriteHeader(http.StatusOK)
	}
	if c.status >= 400 && len(c.body) < 1024 {
		n := min(1024-len(c.body), len(b))
		c.body = append(c.body, b[:n]...)
	}
	return c.ResponseWriter.Write(b)
}

func (c *captureWriter) Unwrap() http.ResponseWriter { return c.ResponseWriter }

func (c *captureWriter) Flush() {
	if f, ok := c.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (c *captureWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := c.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, errors.New("hijack not supported")
}

// code returns the failure's error code: one set by the middleware, or
// error.code from a JSON error envelope.
func (c *captureWriter) code() string {
	if c.status < 400 {
		return ""
	}
	if c.setCode != "" {
		return c.setCode
	}
	var e errorEnvelope
	if err := json.Unmarshal(c.body, &e); err == nil {
		return e.Error.Code
	}
	// A truncated body: look for the code field directly.
	if i := strings.Index(string(c.body), `"code":"`); i >= 0 {
		rest := string(c.body[i+8:])
		if j := strings.IndexByte(rest, '"'); j >= 0 {
			return rest[:j]
		}
	}
	return ""
}

// setCode tells a capturing writer the code of a middleware-generated
// failure (HTML responses carry no envelope).
func setCode(w http.ResponseWriter, code string) {
	for {
		if c, ok := w.(*captureWriter); ok {
			c.setCode = code
			return
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return
		}
		w = u.Unwrap()
	}
}

// SetCode lets handlers name the code of an HTML failure response, so
// the audit row carries it.
func SetCode(w http.ResponseWriter, code string) { setCode(w, code) }

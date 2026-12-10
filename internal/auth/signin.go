package auth

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
)

// MaxFormBody caps the sign-in and password form bodies and
// POST /api/account/password.
const MaxFormBody = 8 << 10

// RateLimitedError is returned when an attempt is refused by the
// limiter or the hashing slot is busy.
type RateLimitedError struct{ Wait time.Duration }

func (e RateLimitedError) Error() string { return "too many attempts" }

// Minutes is the wait rounded up to whole minutes (at least 1).
func (e RateLimitedError) Minutes() int {
	return max(int(math.Ceil(e.Wait.Minutes())), 1)
}

// ErrBadCredentials is the one sign-in failure users see, whatever the
// reason (unknown, wrong password, disabled, service or proxy account).
var ErrBadCredentials = errors.New("that username and password don't match")

func (s *Service) signInFailed(ctx context.Context, r *http.Request, name, reason string) {
	s.countFailure("password")
	a := audit.Anonymous(ClientIP(r), ClientKey(r))
	s.audit.Record(ctx, audit.Event{Actor: &a, Action: "auth.sign_in", Outcome: audit.OutcomeFailure,
		Request: "POST /login", Pattern: "POST /login", Status: http.StatusUnauthorized, Code: "bad_credentials",
		Target: audit.Target{Type: "user", Name: cutName(name)}, Details: map[string]any{"reason": reason}})
	if s.warn.allow("sign_in_failed", time.Minute, s.now()) {
		s.logger.Warn("auth: sign-in failed", "reason", reason)
	}
}

func (s *Service) rateLimited(ctx context.Context, r *http.Request, name string, wait time.Duration) error {
	s.countFailure("rate_limited")
	return RateLimitedError{Wait: wait}
}

// SignIn checks a username and password and, on success, starts a
// session and sets its cookie.
func (s *Service) SignIn(w http.ResponseWriter, r *http.Request, name, password string) (catalog.User, error) {
	ctx := r.Context()
	now := s.now()
	key := ClientKey(r)
	lname := LimitUsername(name)
	if wait := s.limiter.blocked(limitSignIn, key, lname, now); wait > 0 {
		return catalog.User{}, s.rateLimited(ctx, r, name, wait)
	}
	if s.limiter.full(limitSignIn, key, lname, now) {
		return catalog.User{}, s.rateLimited(ctx, r, name, time.Minute)
	}
	var u catalog.User
	var lookupErr error = catalog.ErrUserNotFound
	if lname != "<invalid>" && len(password) <= config.MaxPasswordBytes {
		u, lookupErr = s.cat.GetUserByName(ctx, name)
	}
	hash := ""
	if lookupErr == nil && u.Kind == catalog.UserKindPerson && u.Source == catalog.UserSourceBuiltin {
		hash = u.PasswordHash
	}
	ok, err := s.hasher.Verify(ctx, hash, password)
	if errors.Is(err, ErrBusy) {
		return catalog.User{}, s.rateLimited(ctx, r, name, time.Minute)
	}
	if err != nil {
		return catalog.User{}, err
	}
	reason := ""
	switch {
	case lookupErr != nil:
		reason = "unknown_user"
	case u.Kind == catalog.UserKindService:
		reason = "service_account"
	case hash == "":
		reason = "no_password"
	case !ok:
		reason = "bad_password"
	case u.Disabled:
		reason = "disabled"
	}
	if reason != "" {
		blockedBefore := s.limiter.blocked(limitSignIn, key, lname, now) > 0
		if !s.limiter.fail(limitSignIn, key, lname, now) {
			s.signInFailed(ctx, r, name, reason)
			return catalog.User{}, s.rateLimited(ctx, r, name, time.Minute)
		}
		s.signInFailed(ctx, r, name, reason)
		if !blockedBefore && s.limiter.blocked(limitSignIn, key, lname, now) > 0 {
			a := audit.Anonymous(ClientIP(r), ClientKey(r))
			s.audit.Record(ctx, audit.Event{Actor: &a, Action: "auth.sign_in_blocked", Outcome: audit.OutcomeFailure,
				Request: "POST /login", Pattern: "POST /login", Status: http.StatusTooManyRequests, Code: "rate_limited",
				Target: audit.Target{Type: "user", Name: cutName(name)}})
		}
		return catalog.User{}, ErrBadCredentials
	}
	s.limiter.success(limitSignIn, key, lname)
	if err := s.startSession(ctx, w, r, u, time.Time{}); err != nil {
		return catalog.User{}, err
	}
	a := audit.Actor{UserID: u.ID, Name: u.Username, Kind: audit.KindPerson, Method: audit.MethodSession, ClientIP: ClientIP(r), Key: key}
	s.audit.Record(ctx, audit.Event{Actor: &a, Action: "auth.sign_in", Request: "POST /login",
		Target: audit.Target{Type: "user", ID: u.ID, Name: u.Username}})
	s.logger.Info("auth: signed in", "user", u.Username)
	return u, nil
}

// SignOut ends the request's session, if any, and clears the cookie.
func (s *Service) SignOut(w http.ResponseWriter, r *http.Request) {
	if !s.Enabled() {
		return
	}
	if id, ok := s.sessionID(r); ok {
		h := HashToken(id)
		_, u, err := s.cat.LookupSession(r.Context(), h)
		_ = s.cat.DeleteSession(r.Context(), h)
		s.streams.cancelSessions([]string{h})
		if err == nil {
			a := audit.Actor{UserID: u.ID, Name: u.Username, Kind: audit.KindPerson, Method: audit.MethodSession, ClientIP: ClientIP(r), Key: ClientKey(r)}
			s.audit.Record(r.Context(), audit.Event{Actor: &a, Action: "auth.sign_out", Request: "POST /logout",
				Target: audit.Target{Type: "user", ID: u.ID, Name: u.Username}})
		}
	}
	s.clearCookie(w, r)
}

// PasswordError is a new password that breaks a rule.
type PasswordError struct{ Msg string }

func (e PasswordError) Error() string { return e.Msg }

// ErrWrongCurrentPassword: the current password didn't match.
var ErrWrongCurrentPassword = errors.New("the current password is not right")

// ChangeOwnPassword sets the signed-in user's password. For a voluntary
// change current must match (rate-limited per client and user); a
// forced change needs no current password. The new password must pass
// the rule and differ from the current one. The session is rotated,
// keeping its absolute expiry, and other sessions are signed out.
func (s *Service) ChangeOwnPassword(w http.ResponseWriter, r *http.Request, p *Principal, current, next string) error {
	ctx := r.Context()
	if p == nil || p.Method != audit.MethodSession {
		return errors.New("a session is required")
	}
	u, err := s.cat.GetUser(ctx, p.User.ID)
	if err != nil {
		return err
	}
	if msg := config.PasswordProblem(next); msg != "" {
		return PasswordError{Msg: "The new password " + msg + "."}
	}
	now := s.now()
	key, lname := ClientKey(r), LimitUsername(u.Username)
	if !u.MustChangePassword {
		if wait := s.limiter.blocked(limitCurrent, key, lname, now); wait > 0 {
			s.countFailure("rate_limited")
			return RateLimitedError{Wait: wait}
		}
		// Fail closed, as sign-in does, when the limiter is full of
		// blocked entries and this key could not be counted.
		if s.limiter.full(limitCurrent, key, lname, now) {
			s.countFailure("rate_limited")
			return RateLimitedError{Wait: time.Minute}
		}
		ok, err := s.hasher.Verify(ctx, u.PasswordHash, current)
		if errors.Is(err, ErrBusy) {
			return RateLimitedError{Wait: time.Minute}
		}
		if err != nil {
			return err
		}
		if !ok {
			s.countFailure("password")
			if !s.limiter.fail(limitCurrent, key, lname, now) {
				return RateLimitedError{Wait: time.Minute}
			}
			return ErrWrongCurrentPassword
		}
		s.limiter.success(limitCurrent, key, lname)
	}
	same, err := s.hasher.Verify(ctx, u.PasswordHash, next)
	if errors.Is(err, ErrBusy) {
		return RateLimitedError{Wait: time.Minute}
	}
	if err != nil {
		return err
	}
	if same {
		if u.MustChangePassword {
			return PasswordError{Msg: "Choose a password other than the temporary one."}
		}
		return PasswordError{Msg: "Choose a password other than your current one."}
	}
	hash, err := s.hasher.Hash(ctx, next)
	if errors.Is(err, ErrBusy) {
		return RateLimitedError{Wait: time.Minute}
	}
	if err != nil {
		return err
	}
	hashes, err := s.cat.SetUserPassword(ctx, u.ID, hash, false, "")
	if err != nil {
		return err
	}
	s.streams.cancelSessions(hashes)
	audit.Annotate(ctx, "auth.password_change", audit.Target{Type: "user", ID: u.ID, Name: u.Username},
		map[string]any{"forced": u.MustChangePassword})
	return s.startSession(ctx, w, r, u, p.AbsoluteExpiresAt)
}

// Bootstrap creates or recovers the bootstrap admin (section 6).
func (s *Service) Bootstrap(ctx context.Context) error {
	if !s.Enabled() {
		return nil
	}
	n, err := s.cat.CountEnabledAdmins(ctx)
	if err != nil {
		return err
	}
	name, pw, ok := s.cfg.BootstrapCredentials()
	if n > 0 {
		if ok {
			s.logger.Info("auth: bootstrap_admin ignored because an enabled admin exists; you can remove it", "user", name)
		}
		return nil
	}
	if !ok {
		if s.cfg.Proxy.AdminGroup == "" {
			s.logger.Error("auth: sign-in is on but there is no enabled admin; set auth.bootstrap_admin (LOGPOND_AUTH_BOOTSTRAP_ADMIN=name:password) and restart, or configure auth.proxy.admin_group")
		}
		return nil
	}
	hash, err := s.hasher.Hash(ctx, pw)
	if err != nil {
		return err
	}
	res, err := s.cat.BootstrapAdmin(ctx, newID(), name, hash)
	if errors.Is(err, catalog.ErrServiceAccountName) {
		s.logger.Error("auth: bootstrap_admin names a service account; choose another name", "user", name)
		return nil
	}
	if err != nil {
		return fmt.Errorf("auth: bootstrap: %w", err)
	}
	s.streams.cancelUser(res.User.ID)
	details := map[string]any{"created": res.Created, "recovered": res.Recovered}
	if res.RevokedTokens > 0 {
		details["revoked_tokens"] = res.RevokedTokens
	}
	s.audit.Record(ctx, audit.Event{Actor: &audit.System, Action: "auth.bootstrap",
		Target: audit.Target{Type: "user", ID: res.User.ID, Name: res.User.Username}, Details: details})
	switch {
	case res.Created:
		s.logger.Info("auth: bootstrap admin created", "user", name)
	default:
		s.logger.Warn("auth: bootstrap admin recovered: enabled, promoted and given the bootstrap password", "user", name,
			"converted_from_proxy", res.Converted, "revoked_tokens", res.RevokedTokens)
	}
	return nil
}

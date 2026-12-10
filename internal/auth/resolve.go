package auth

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
)

// Proxy groups header limits.
const (
	maxGroupsHeader  = 8 << 10
	maxGroupsEntries = 256
)

// denial is a refused principal: the response status and code, and the
// audit action and reason for the failure row.
type denial struct {
	status  int
	code    string
	message string
	action  string // auth.token | auth.proxy
	reason  string
	target  string
}

// resolve finds the request's principal: an lp_ bearer token, then the
// trusted proxy user header, then the session cookie. It returns nil
// and no denial when there is none.
func (s *Service) resolve(r *http.Request) (*Principal, *denial) {
	ctx := r.Context()
	now := s.now()
	if tok := ExtractBearer(r); IsTokenShaped(tok) {
		t, u, err := s.cat.LookupAPIToken(ctx, HashToken(tok))
		if err != nil {
			s.countFailure("token")
			reason := "unknown_token"
			if !errors.Is(err, catalog.ErrUserNotFound) {
				reason = "lookup_failed"
			}
			return nil, &denial{status: http.StatusUnauthorized, code: "unauthorized", message: "invalid API token",
				action: "auth.token", reason: reason, target: tok[:len(TokenPrefix)+tokenShownLen]}
		}
		if u.Disabled {
			s.countFailure("token")
			return nil, &denial{status: http.StatusForbidden, code: "forbidden", message: "account disabled",
				action: "auth.token", reason: "disabled", target: t.Prefix}
		}
		if !t.LastUsedAt.Valid || now.Sub(t.LastUsedAt.Time) >= time.Minute {
			_ = s.cat.TouchAPIToken(ctx, t.ID, u.ID, now)
		}
		return &Principal{User: u, Role: u.Role, Method: audit.MethodToken, TokenID: t.ID, TokenName: t.Name, ReadOnly: t.ReadOnly}, nil
	}
	if s.cfg.Proxy.UserHeader != "" {
		if vals := r.Header.Values(s.cfg.Proxy.UserHeader); len(vals) > 0 {
			if PeerTrusted(r) {
				return s.resolveProxy(r, vals)
			}
			if s.warn.allow("proxy_untrusted", time.Minute, now) {
				s.logger.Warn("auth: ignoring the proxy user header from a peer that is not in auth.proxy.trusted_proxies", "peer", peerFrom(r).raw.String())
			}
		}
	}
	return s.resolveSession(r)
}

func (s *Service) resolveProxy(r *http.Request, vals []string) (*Principal, *denial) {
	ctx := r.Context()
	now := s.now()
	refuse := func(reason, name, msg string) (*Principal, *denial) {
		s.countFailure("proxy")
		if s.warn.allow("proxy_"+reason, time.Minute, now) {
			s.logger.Warn("auth: refused a proxy user assertion", "reason", reason)
		}
		return nil, &denial{status: http.StatusForbidden, code: "forbidden", message: msg, action: "auth.proxy", reason: reason, target: name}
	}
	if len(vals) > 1 {
		return refuse("duplicate_header", "", "the proxy user header arrived more than once")
	}
	var groups []string
	if gh := s.cfg.Proxy.GroupsHeader; gh != "" {
		gvals := r.Header.Values(gh)
		if len(gvals) > 1 {
			return refuse("duplicate_header", "", "the proxy groups header arrived more than once")
		}
		if len(gvals) == 1 {
			if len(gvals[0]) > maxGroupsHeader {
				return refuse("groups_too_large", "", "the proxy groups header is too large")
			}
			for _, g := range strings.Split(gvals[0], ",") {
				if g = strings.TrimSpace(g); g != "" {
					groups = append(groups, g)
					if len(groups) == maxGroupsEntries {
						break
					}
				}
			}
		}
	}
	name := strings.TrimSpace(vals[0])
	if !config.ValidUsername(name) {
		return refuse("invalid_name", cutName(name), "the proxy user header is not a valid username")
	}
	u, created, err := s.cat.EnsureProxyUser(ctx, newID(), name)
	if err != nil {
		return refuse("lookup_failed", name, "could not load the proxy user")
	}
	if created {
		s.logger.Info("auth: created proxy user", "user", name)
		a := audit.Actor{UserID: u.ID, Name: u.Username, Kind: audit.KindPerson, Method: audit.MethodProxy, ClientIP: ClientIP(r), Key: ClientKey(r)}
		s.audit.Record(ctx, audit.Event{Actor: &a, Action: "user.proxy_create",
			Target: audit.Target{Type: "user", ID: u.ID, Name: u.Username}, Details: map[string]any{"after": map[string]any{"role": u.Role, "source": u.Source}}})
	}
	if u.Kind == catalog.UserKindService {
		return refuse("service_account", name, "service accounts can't sign in through the proxy")
	}
	if u.Disabled {
		return refuse("disabled", name, "account disabled")
	}
	p := &Principal{User: u, Role: u.Role, Method: audit.MethodProxy}
	groupAdmin := false
	if ag := s.cfg.Proxy.AdminGroup; ag != "" {
		for _, g := range groups {
			if g == ag {
				groupAdmin = true
				break
			}
		}
	}
	if groupAdmin {
		p.Role, p.GroupAdmin = catalog.RoleAdmin, true
	}
	if !u.LastSeenAt.Valid || now.Sub(u.LastSeenAt.Time) >= time.Minute || u.ProxyGroupAdmin != groupAdmin {
		_ = s.cat.TouchUserSeen(ctx, u.ID, now, &groupAdmin)
	}
	return p, nil
}

func cutName(s string) string {
	if len(s) > 128 {
		return s[:128]
	}
	return s
}

func (s *Service) sessionID(r *http.Request) (string, bool) {
	c, err := r.Cookie(s.cookieName(r))
	if err != nil {
		return "", false
	}
	return verifySession(s.secret, c.Value)
}

func (s *Service) resolveSession(r *http.Request) (*Principal, *denial) {
	id, ok := s.sessionID(r)
	if !ok {
		return nil, nil
	}
	now := s.now()
	sess, u, err := s.cat.LookupSession(r.Context(), HashToken(id))
	if err != nil || !now.Before(sess.ExpiresAt) || !now.Before(sess.AbsoluteExpiresAt) || u.Disabled {
		return nil, nil
	}
	return &Principal{User: u, Role: u.Role, Method: audit.MethodSession, SessionHash: sess.IDHash,
		SessionLastSeen: sess.LastSeenAt, AbsoluteExpiresAt: sess.AbsoluteExpiresAt}, nil
}

// slide extends a session's idle expiry, writing at most once a minute.
// The cookie is re-issued with the write.
func (s *Service) slide(w http.ResponseWriter, r *http.Request, p *Principal) {
	now := s.now()
	if now.Sub(p.SessionLastSeen) < time.Minute {
		return
	}
	expires := now.Add(s.idle)
	if expires.After(p.AbsoluteExpiresAt) {
		expires = p.AbsoluteExpiresAt
	}
	if err := s.cat.TouchSession(r.Context(), p.SessionHash, p.User.ID, now, expires); err != nil {
		return
	}
	if id, ok := s.sessionID(r); ok {
		s.setCookie(w, r, id, p.AbsoluteExpiresAt)
	}
}

// Lookup returns the request's principal without enforcing anything
// (GET /login uses it to send a signed-in visitor on).
func (s *Service) Lookup(r *http.Request) *Principal {
	if !s.Enabled() {
		return nil
	}
	p, _ := s.resolve(r)
	return p
}

package auth

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"
)

// warnTimer rate-limits warnings with one "last logged" time per
// warning kind. Kinds are fixed strings, so the map never grows with
// client input.
type warnTimer struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (w *warnTimer) allow(kind string, every time.Duration, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.last == nil {
		w.last = map[string]time.Time{}
	}
	if t, ok := w.last[kind]; ok && now.Sub(t) < every {
		return false
	}
	w.last[kind] = now
	return true
}

// PeerOptions configures CapturePeer.
type PeerOptions struct {
	// Trusted are the trusted_proxies prefixes.
	Trusted []netip.Prefix
	// Explicit is true when the operator set trusted_proxies.
	Explicit bool
	Logger   *slog.Logger
}

type peerKey struct{}

// peerInfo is what CapturePeer learned about the connection, before
// middleware.RealIP rewrites RemoteAddr.
type peerInfo struct {
	raw      netip.Addr
	trusted  bool
	clientIP netip.Addr
	https    bool
}

// CapturePeer must run before middleware.RealIP. It records the raw TCP
// peer and works out the client address and scheme from the forwarding
// headers, which are honored only from trusted_proxies.
func CapturePeer(opts PeerOptions) func(http.Handler) http.Handler {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	warn := &warnTimer{}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			info := computePeer(r, opts.Trusted)
			if !info.trusted && r.Header.Get("X-Forwarded-For") != "" {
				explicitEmpty := opts.Explicit && len(opts.Trusted) == 0
				public := info.raw.IsValid() && !info.raw.IsPrivate() && !info.raw.IsLoopback()
				if (explicitEmpty || public) && warn.allow("xff_untrusted", time.Hour, time.Now()) {
					opts.Logger.Warn("auth: ignoring X-Forwarded-For from a peer that is not in auth.proxy.trusted_proxies; if this is your proxy, set trusted_proxies to its address",
						"peer", info.raw.String())
				}
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), peerKey{}, info)))
		})
	}
}

func peerFrom(r *http.Request) peerInfo {
	if p, ok := r.Context().Value(peerKey{}).(peerInfo); ok {
		return p
	}
	raw := parseRemote(r.RemoteAddr)
	return peerInfo{raw: raw, clientIP: raw, https: r.TLS != nil}
}

func parseRemote(remote string) netip.Addr {
	if ap, err := netip.ParseAddrPort(remote); err == nil {
		return ap.Addr().Unmap()
	}
	host := remote
	if h, _, err := net.SplitHostPort(remote); err == nil {
		host = h
	}
	a, err := netip.ParseAddr(strings.Trim(host, "[]"))
	if err != nil {
		return netip.Addr{}
	}
	return a.WithZone("").Unmap()
}

func inTrusted(a netip.Addr, trusted []netip.Prefix) bool {
	if !a.IsValid() {
		return false
	}
	for _, p := range trusted {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// parseHop parses one X-Forwarded-For entry: an address with an
// optional port. An address with an IPv6 zone does not parse.
func parseHop(h string) (netip.Addr, bool) {
	if ap, err := netip.ParseAddrPort(h); err == nil {
		a := ap.Addr()
		if a.Zone() != "" {
			return netip.Addr{}, false
		}
		return a.Unmap(), true
	}
	a, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(h, "["), "]"))
	if err != nil || a.Zone() != "" {
		return netip.Addr{}, false
	}
	return a.Unmap(), true
}

// headerList joins every line of a header in order and splits it on
// commas, trimming each entry.
func headerList(r *http.Request, name string) []string {
	var out []string
	for _, line := range r.Header.Values(name) {
		for _, e := range strings.Split(line, ",") {
			out = append(out, strings.TrimSpace(e))
		}
	}
	return out
}

func computePeer(r *http.Request, trusted []netip.Prefix) peerInfo {
	info := peerInfo{raw: parseRemote(r.RemoteAddr), https: r.TLS != nil}
	info.clientIP = info.raw
	info.trusted = inTrusted(info.raw, trusted)
	if !info.trusted {
		return info
	}
	hops := headerList(r, "X-Forwarded-For")
	chosen := -1
	last := info.raw
	for i := len(hops) - 1; i >= 0; i-- {
		h := hops[i]
		if h == "" {
			continue
		}
		a, ok := parseHop(h)
		if !ok {
			break
		}
		last, chosen = a, i
		if !inTrusted(a, trusted) {
			break
		}
	}
	info.clientIP = last
	if !info.https {
		protos := headerList(r, "X-Forwarded-Proto")
		var p string
		switch {
		case len(protos) == 0:
		case len(protos) == len(hops) && chosen >= 0:
			p = protos[chosen]
		default:
			p = protos[0]
		}
		info.https = strings.EqualFold(p, "https")
	}
	return info
}

// ClientIP returns the client's address: the raw peer, or from a
// trusted peer the rightmost X-Forwarded-For hop that isn't a trusted
// proxy. It is the one source for the rate limiter and the audit log.
func ClientIP(r *http.Request) string {
	a := peerFrom(r).clientIP
	if !a.IsValid() {
		return ""
	}
	return a.String()
}

// ClientKey is ClientIP for IPv4 and its /64 for IPv6, since an IPv6
// host normally controls a whole /64.
func ClientKey(r *http.Request) string {
	a := peerFrom(r).clientIP
	if !a.IsValid() {
		return ""
	}
	if a.Is6() {
		return netip.PrefixFrom(a, 64).Masked().String()
	}
	return a.String()
}

// PeerTrusted reports whether the raw TCP peer is in trusted_proxies.
func PeerTrusted(r *http.Request) bool { return peerFrom(r).trusted }

// RequestHTTPS reports whether the client reached us over HTTPS: TLS on
// this connection, or X-Forwarded-Proto: https from a trusted peer.
func RequestHTTPS(r *http.Request) bool { return peerFrom(r).https }

// PeerOptions returns the CapturePeer options for this service's
// trusted_proxies. A nil Service trusts no forwarding headers.
func (s *Service) PeerOptions(logger *slog.Logger) PeerOptions {
	if s == nil {
		return PeerOptions{Logger: logger}
	}
	return PeerOptions{Trusted: s.trusted, Explicit: s.cfg.Proxy.TrustedProxiesExplicit, Logger: logger}
}

package auth

import (
	"html/template"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/audit"
)

// Checks for requests that carry no sign-in (#412). With sign-in off
// there is no cookie or token for another website to lack, so the only
// things that tell its requests apart are the headers its visitor's
// browser adds and the host name it used. With sign-in on, Access checks
// the principal and the origin itself, and uses only RefuseIngest and the
// checks on Rule.OwnPages and Rule.Page.

// Codes of the two refusals.
const (
	codeCrossOrigin    = "cross_origin"
	codeHostNotAllowed = "host_not_allowed"
)

const (
	hostSetting    = "auth.allowed_hosts"
	hostSettingEnv = "LOGPOND_AUTH_ALLOWED_HOSTS"
)

// refusalLogEvery is how often each kind of refusal is logged.
const refusalLogEvery = time.Minute

// maxShownHost bounds a host or origin in a response, a log line or an
// audit entry. A DNS name has at most 253 characters.
const maxShownHost = 255

// hostList is a parsed auth.allowed_hosts.
type hostList struct {
	any      bool
	names    map[string]bool
	suffixes []string // ".example.com" for *.example.com
}

// newHostList also allows listen, the server's own listen_address: when
// that is a host name, `logpond seal` connects to it. The operator chose
// the name and the server already depends on where it points, so it is as
// safe as a listed one.
func newHostList(entries []string, listen string) hostList {
	l := hostList{names: map[string]bool{"localhost": true}}
	if listen != "" {
		l.names[hostName(listen)] = true
	}
	for _, e := range entries {
		e = strings.TrimSpace(e)
		switch {
		case e == "*":
			l.any = true
		case strings.HasPrefix(e, "*."):
			l.suffixes = append(l.suffixes, hostName(e[1:]))
		default:
			l.names[hostName(e)] = true
		}
	}
	return l
}

// allows reports whether name, from hostName, may be served. An IP
// address always may: a page on another site can't point an address at
// Logpond the way it can point its own host name.
func (l hostList) allows(name string) bool {
	if l.any || l.names[name] {
		return true
	}
	if _, err := netip.ParseAddr(name); err == nil {
		return true
	}
	for _, s := range l.suffixes {
		sub, ok := strings.CutSuffix(name, s)
		if ok && !slices.Contains(strings.Split(sub, "."), "") {
			return true
		}
	}
	return false
}

// hostName is the host of a Host or X-Forwarded-Host value without its
// port, the brackets of an IPv6 address or one trailing dot, in lower
// case. A bracketed value followed by anything but a port is kept whole,
// so it matches nothing.
func hostName(h string) string {
	if strings.HasPrefix(h, "[") {
		addr, rest, ok := strings.Cut(h[1:], "]")
		if port, hasPort := strings.CutPrefix(rest, ":"); ok && (rest == "" || hasPort && strings.Trim(port, "0123456789") == "") {
			h = addr
		}
	} else if i := strings.IndexByte(h, ':'); i >= 0 && strings.Count(h, ":") == 1 {
		h = h[:i]
	}
	return strings.TrimSuffix(strings.ToLower(h), ".")
}

// refusedHost returns the host name that keeps r from being served, or
// ok. It is the request's Host, and also every X-Forwarded-Host entry
// from a trusted proxy, so a proxy that rewrites Host doesn't hide the
// name the browser used. The header can only refuse a request, never
// allow one: a page whose name points at Logpond can send it, from an
// address on a private network that is trusted by default. A request with
// no Host at all is not a browser's.
func (s *Service) refusedHost(r *http.Request) (host string, ok bool) {
	if s == nil || s.hosts.any {
		return "", true
	}
	if h := hostName(r.Host); r.Host != "" && !s.hosts.allows(h) {
		return h, false
	}
	if PeerTrusted(r) {
		for _, f := range headerList(r, "X-Forwarded-Host") {
			if h := hostName(f); f != "" && !s.hosts.allows(h) {
				return h, false
			}
		}
	}
	return "", true
}

// crossSite reports whether another site made a browser send r. Only
// requests that can change something count, a WebSocket, whose messages
// the other site could read, a read whose rule has OwnPages, and a page
// loaded as something other than a page. Clients that send neither
// Sec-Fetch-Site nor Origin (curl, scripts, log shippers) pass.
func crossSite(r *http.Request, rule Rule) bool {
	if safeMethod(r.Method) && !isWebSocket(r) && !rule.OwnPages {
		return rule.Page && embedded(r)
	}
	switch r.Header.Get("Sec-Fetch-Site") {
	case "same-origin", "none":
		return false
	case "":
		// Browsers leave it out for a plain HTTP address other than
		// localhost.
	default:
		return true
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return true // "null" too
	}
	if sameHost(u, r.Host) {
		return false
	}
	// A proxy that rewrites Host may say what the browser asked for.
	// Another site can't set the header: that needs a CORS preflight,
	// which Logpond doesn't answer.
	if PeerTrusted(r) {
		for _, f := range headerList(r, "X-Forwarded-Host") {
			if sameHost(u, f) {
				return false
			}
		}
	}
	return true
}

// embedded reports whether another site loads r as part of a page of its
// own. Links, bookmarks, new tabs and a prefetch by speculation rules
// navigate to a document. <link rel="prefetch"> doesn't, and is refused:
// a page can repeat it as it can an image, and the browser then loads the
// page when its link is followed. A frame navigates too, but Logpond in
// another site's frame isn't shown. Old browsers and plain HTTP to
// anything but localhost send none of these headers, and pass.
func embedded(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "", "same-origin", "none":
		return false
	}
	switch r.Header.Get("Sec-Fetch-Mode") {
	case "":
		return false
	case "navigate":
	default:
		return true
	}
	switch r.Header.Get("Sec-Fetch-Dest") {
	case "", "empty", "document":
		return false
	}
	return true
}

// sameHost reports whether host, with an optional port, is the origin's.
// A port that is the default for the origin's scheme counts as none,
// since some proxies add it to Host.
func sameHost(origin *url.URL, host string) bool {
	port := map[string]string{"http": ":80", "https": ":443"}[origin.Scheme]
	trim := func(h string) string {
		if port == "" {
			return h
		}
		return strings.TrimSuffix(h, port)
	}
	return host != "" && strings.EqualFold(trim(origin.Host), trim(host))
}

// refuseAnonymous applies both checks to a request with sign-in off, and
// reports whether it answered the request.
func (s *Service) refuseAnonymous(w http.ResponseWriter, r *http.Request, rule Rule) bool {
	if rule.AnyHost {
		return false
	}
	if host, ok := s.refusedHost(r); !ok {
		s.refuseHost(w, r, host)
		return true
	}
	if crossSite(r, rule) {
		s.refuseCrossSite(w, r)
		return true
	}
	return false
}

// RefuseIngest refuses ingest that a browser sent from another website,
// and returns the error code, or "" when the request may go on. The
// caller skips it for a source that requires a token. With sign-in off a
// browser's request also needs an allowed host; a log shipper's doesn't,
// so it can keep using a name that isn't listed. A browser always sends
// Origin with a POST.
func (s *Service) RefuseIngest(w http.ResponseWriter, r *http.Request) string {
	if crossSite(r, Rule{}) {
		s.refuseIngestCrossSite(w, r)
		return codeCrossOrigin
	}
	browser := r.Header.Get("Origin") != "" || r.Header.Get("Sec-Fetch-Site") != ""
	if browser && !s.Enabled() {
		if host, ok := s.refusedHost(r); !ok {
			s.refuseHost(w, r, host)
			return codeHostNotAllowed
		}
	}
	return ""
}

func (s *Service) refuseCrossSite(w http.ResponseWriter, r *http.Request) {
	origin := shown(r.Header.Get("Origin"))
	audit.Annotate(r.Context(), "", audit.Target{}, map[string]any{"reason": codeCrossOrigin, "origin": origin})
	if s != nil && s.warn.allow(codeCrossOrigin, refusalLogEvery, s.now()) {
		s.logger.Warn("auth: refused a request a browser sent from another site; if it came from Logpond's own pages, have the reverse proxy pass the Host header unchanged, port included",
			"origin", origin, "host", shown(r.Host), "method", r.Method, "path", shown(r.URL.Path), "client", ClientIP(r))
	}
	msg := crossOriginMsg
	if safeMethod(r.Method) && !isWebSocket(r) {
		msg = "cross-origin request refused; open this from Logpond's own pages, paste the address into the address bar, or try again if you just signed in"
	}
	writeRefusal(w, r, codeCrossOrigin, msg, "")
}

// crossOriginMsg goes to a write or a live tail. Logpond's own pages can
// only cause one behind a proxy, so it says what the proxy must do. The
// UI shows it (157-auth.js matches how it and refuseHost's text start).
const crossOriginMsg = "cross-origin request refused; if you use Logpond through a reverse proxy, have it pass the Host header unchanged, port included (in nginx: proxy_set_header Host $http_host;)"

const ingestDocsURL = "https://github.com/dokku/logpond/blob/main/docs/authentication.md#ingest-from-a-browser"

// refuseIngestCrossSite is for a web app that sends its logs from the
// browser: what helps there is a token, not the proxy.
func (s *Service) refuseIngestCrossSite(w http.ResponseWriter, r *http.Request) {
	if s != nil && s.warn.allow("ingest_"+codeCrossOrigin, refusalLogEvery, s.now()) {
		s.logger.Warn("auth: refused ingest a browser sent from another website; to accept logs from a web app, require a token on the source and send it",
			"origin", shown(r.Header.Get("Origin")), "path", shown(r.URL.Path), "client", ClientIP(r), "docs", ingestDocsURL)
	}
	writeRefusal(w, r, codeCrossOrigin, "ingest from a page on another website is refused unless the source requires a token; require one on the source and send it: "+ingestDocsURL, "")
}

func (s *Service) refuseHost(w http.ResponseWriter, r *http.Request, host string) {
	host = shown(host)
	audit.Annotate(r.Context(), "", audit.Target{}, map[string]any{"reason": codeHostNotAllowed, "host": host})
	if s.warn.allow(codeHostNotAllowed, refusalLogEvery, s.now()) {
		s.logger.Warn("auth: refused a request for a host name that is not in "+hostSetting+"; if you use this name for Logpond, add it to "+hostSetting+" ("+hostSettingEnv+") or turn on sign-in",
			"host", host, "method", r.Method, "path", shown(r.URL.Path), "client", ClientIP(r))
	}
	writeRefusal(w, r, codeHostNotAllowed, `this Logpond does not answer to the host name "`+host+`" while sign-in is off; if you use this name for it, add the name to `+
		hostSetting+" ("+hostSettingEnv+") and restart, or turn on sign-in", host)
}

// shown makes a value the client chose fit to show: valid UTF-8 of
// bounded length. The place it is shown in escapes it.
func shown(v string) string {
	if len(v) > maxShownHost {
		v = v[:maxShownHost]
	}
	return strings.ToValidUTF8(v, "")
}

// hostPage doesn't use the UI's layout: that reads data for its header,
// and its styles are refused for this host too.
var hostPage = template.Must(template.New("host").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>Host name not allowed - Logpond</title>
<style>body{font-family:system-ui,sans-serif;line-height:1.5;max-width:40rem;margin:4rem auto;padding:0 1rem}code{overflow-wrap:anywhere}</style>
</head>
<body>
<h1>Host name not allowed</h1>
<p>This Logpond does not answer to the host name <code>{{.Host}}</code>.</p>
<p>While sign-in is off, Logpond answers only to <code>localhost</code>, IP addresses and the host names in its settings. If you use this name for Logpond, add it to <code>{{.Setting}}</code> (environment variable <code>{{.Env}}</code>) and restart Logpond, or turn on sign-in.</p>
<p><a href="{{.Docs}}">Read about allowed host names</a></p>
</body>
</html>
`))

const hostDocsURL = "https://github.com/dokku/logpond/blob/main/docs/authentication.md#with-sign-in-off"

// writeRefusal answers 403: JSON for the API and ingest, a page for a
// browser opening one (host is then the refused name), else text.
func writeRefusal(w http.ResponseWriter, r *http.Request, code, msg, host string) {
	setCode(w, code)
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	switch {
	case isAPI(r) || strings.HasPrefix(r.URL.Path, "/ingest/"):
		WriteError(w, http.StatusForbidden, code, msg)
	case host != "" && r.Method == http.MethodGet && !isHTMX(r) && !isWebSocket(r):
		h.Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusForbidden)
		_ = hostPage.Execute(w, map[string]string{"Host": host, "Setting": hostSetting, "Env": hostSettingEnv, "Docs": hostDocsURL})
	default:
		h.Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(msg + "\n"))
	}
}

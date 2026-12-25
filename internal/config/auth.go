package config

import (
	"fmt"
	"net/netip"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// Auth configures sign-in for the UI and API (issue #157). Every key is
// read once at startup; a reload that changes one is refused.
type Auth struct {
	Enabled                   bool   `yaml:"enabled" reloadable:"false" secret:"false"`
	BootstrapAdmin            string `yaml:"bootstrap_admin" reloadable:"false" secret:"password"`
	HideUnauthenticatedBanner bool   `yaml:"hide_unauthenticated_banner" reloadable:"false" secret:"false"`
	// AllowedHosts are the host names Logpond answers to with sign-in
	// off, besides localhost and IP addresses (#412): a name,
	// *.example.com for every subdomain, or * for any name.
	AllowedHosts []string    `yaml:"allowed_hosts" reloadable:"false" secret:"false"`
	Session      AuthSession `yaml:"session"`
	Proxy        AuthProxy   `yaml:"proxy"`
}

// AuthSession configures the built-in sign-in session cookie.
type AuthSession struct {
	IdleTimeout  string `yaml:"idle_timeout" reloadable:"false" secret:"false"`
	MaxLifetime  string `yaml:"max_lifetime" reloadable:"false" secret:"false"`
	SecureCookie string `yaml:"secure_cookie" reloadable:"false" secret:"false"`
	Secret       string `yaml:"secret" reloadable:"false" secret:"true"`
}

// AuthProxy configures trusted reverse proxies: which peers may set
// X-Forwarded-For / X-Forwarded-Proto, and the optional user header.
type AuthProxy struct {
	UserHeader     string   `yaml:"user_header" reloadable:"false" secret:"false"`
	GroupsHeader   string   `yaml:"groups_header" reloadable:"false" secret:"false"`
	AdminGroup     string   `yaml:"admin_group" reloadable:"false" secret:"false"`
	TrustedProxies []string `yaml:"trusted_proxies" reloadable:"false" secret:"false"`

	// TrustedProxiesExplicit records whether the operator set
	// trusted_proxies (file or env). The built-in private-network
	// default is not enough for proxy-header auth.
	TrustedProxiesExplicit bool `yaml:"-"`
}

// DefaultTrustedProxies is the trusted_proxies value when the operator
// sets none: loopback and private networks, which covers Dokku's nginx.
var DefaultTrustedProxies = []string{
	"127.0.0.0/8", "::1/128", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7",
}

// Password limits shared by the auth package and config validation.
const (
	MinPasswordLength = 12
	MaxPasswordBytes  = 1024
)

var usernameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@+-]{0,127}$`)

// ValidUsername reports whether s is an acceptable username (also the
// rule for names asserted by a trusted proxy, so emails work).
func ValidUsername(s string) bool { return usernameRE.MatchString(s) }

// PasswordProblem returns "" when pw passes the length rules, else a
// short reason.
func PasswordProblem(pw string) string {
	if utf8.RuneCountInString(pw) < MinPasswordLength {
		return fmt.Sprintf("must be at least %d characters", MinPasswordLength)
	}
	if len(pw) > MaxPasswordBytes {
		return fmt.Sprintf("must be at most %d bytes", MaxPasswordBytes)
	}
	return ""
}

func defaultAuth() Auth {
	return Auth{
		Session: AuthSession{IdleTimeout: "7d", MaxLifetime: "30d", SecureCookie: "auto"},
	}
}

// finishTrustedProxies fills in the default list when the operator set
// none, and records whether the list was set explicitly.
func (a *Auth) finishTrustedProxies() {
	if a.Proxy.TrustedProxies == nil {
		a.Proxy.TrustedProxies = append([]string(nil), DefaultTrustedProxies...)
		a.Proxy.TrustedProxiesExplicit = false
		return
	}
	a.Proxy.TrustedProxiesExplicit = true
}

// TrustedPrefixes parses trusted_proxies. A nil list (a Config built
// with Defaults() and never loaded) means the default list. Entries that
// don't parse are skipped; Validate reports them.
func (p AuthProxy) TrustedPrefixes() []netip.Prefix {
	list := p.TrustedProxies
	if list == nil {
		list = DefaultTrustedProxies
	}
	out := make([]netip.Prefix, 0, len(list))
	for _, s := range list {
		if pf, ok := parseTrusted(s); ok {
			out = append(out, pf)
		}
	}
	return out
}

func parseTrusted(s string) (netip.Prefix, bool) {
	s = strings.TrimSpace(s)
	if strings.Contains(s, "/") {
		pf, err := netip.ParsePrefix(s)
		if err != nil {
			return netip.Prefix{}, false
		}
		addr := pf.Addr().Unmap()
		bits := pf.Bits()
		if pf.Addr().Is4In6() {
			bits -= 96
			if bits < 0 {
				return netip.Prefix{}, false
			}
		}
		return netip.PrefixFrom(addr, bits).Masked(), true
	}
	addr, err := netip.ParseAddr(s)
	if err != nil || addr.Zone() != "" {
		return netip.Prefix{}, false
	}
	addr = addr.Unmap()
	return netip.PrefixFrom(addr, addr.BitLen()), true
}

// IdleTimeoutDuration returns the parsed session idle timeout.
func (a Auth) IdleTimeoutDuration() time.Duration {
	d, _ := ParseDuration(a.Session.IdleTimeout)
	if d <= 0 {
		d = 7 * 24 * time.Hour
	}
	return d
}

// MaxLifetimeDuration returns the parsed absolute session lifetime.
func (a Auth) MaxLifetimeDuration() time.Duration {
	d, _ := ParseDuration(a.Session.MaxLifetime)
	if d <= 0 {
		d = 30 * 24 * time.Hour
	}
	return d
}

// BootstrapCredentials splits bootstrap_admin at the first colon.
func (a Auth) BootstrapCredentials() (name, password string, ok bool) {
	if a.BootstrapAdmin == "" {
		return "", "", false
	}
	i := strings.IndexByte(a.BootstrapAdmin, ':')
	if i <= 0 {
		return "", "", false
	}
	return a.BootstrapAdmin[:i], a.BootstrapAdmin[i+1:], true
}

// WideTrustedEntries lists trusted_proxies entries wider than a single
// address, for the startup warning when proxy-header auth is on.
func (p AuthProxy) WideTrustedEntries() []string {
	var out []string
	for _, s := range p.TrustedProxies {
		pf, ok := parseTrusted(s)
		if ok && pf.Bits() < pf.Addr().BitLen() {
			out = append(out, s)
		}
	}
	return out
}

// allowedHostRE is a host name, or * in place of its first label.
// Underscores are not valid in DNS but Docker and Compose use them.
var allowedHostRE = regexp.MustCompile(`^(\*\.)?[A-Za-z0-9_]([A-Za-z0-9_-]{0,62})(\.[A-Za-z0-9_]([A-Za-z0-9_-]{0,62}))*\.?$`)

func validAllowedHost(s string) bool {
	s = strings.TrimSpace(s)
	if s == "*" {
		return true
	}
	if _, err := netip.ParseAddr(s); err == nil {
		return true
	}
	return len(s) <= 253 && allowedHostRE.MatchString(s)
}

func (a Auth) validate() []string {
	var errs []string
	for i, h := range a.AllowedHosts {
		if !validAllowedHost(h) {
			errs = append(errs, fmt.Sprintf("auth.allowed_hosts[%d]: %q is not a host name; use a name such as logs.example.com, *.example.com for its subdomains, or * for any name, with no scheme, port or path", i, RedactURL(h)))
		}
	}
	if a.BootstrapAdmin != "" {
		name, pw, ok := a.BootstrapCredentials()
		switch {
		case !ok:
			errs = append(errs, "auth.bootstrap_admin: must be name:password")
		case !ValidUsername(name):
			errs = append(errs, fmt.Sprintf("auth.bootstrap_admin: invalid username %q", name))
		default:
			if p := PasswordProblem(pw); p != "" {
				errs = append(errs, "auth.bootstrap_admin: password "+p)
			}
		}
	}
	for _, f := range []struct{ name, value string }{
		{"auth.session.idle_timeout", a.Session.IdleTimeout},
		{"auth.session.max_lifetime", a.Session.MaxLifetime},
	} {
		d, err := ParseDuration(f.value)
		if err != nil || f.value == "" {
			errs = append(errs, fmt.Sprintf("%s: invalid duration %q", f.name, f.value))
		} else if d < 5*time.Minute {
			errs = append(errs, fmt.Sprintf("%s: must be at least 5m; got %s", f.name, f.value))
		}
	}
	switch a.Session.SecureCookie {
	case "auto", "always", "never":
	default:
		errs = append(errs, fmt.Sprintf("auth.session.secure_cookie: must be auto|always|never; got %q", a.Session.SecureCookie))
	}
	if a.Session.Secret != "" && len(a.Session.Secret) < 32 {
		errs = append(errs, "auth.session.secret: must be at least 32 bytes")
	}
	for i, s := range a.Proxy.TrustedProxies {
		if _, ok := parseTrusted(s); !ok {
			errs = append(errs, fmt.Sprintf("auth.proxy.trusted_proxies[%d]: %q is not an IP or CIDR", i, s))
		}
	}
	if a.Proxy.UserHeader != "" && (!a.Proxy.TrustedProxiesExplicit || len(a.Proxy.TrustedProxies) == 0) {
		errs = append(errs, "auth.proxy.user_header: requires auth.proxy.trusted_proxies to be set explicitly to the proxy's address")
	}
	if a.Proxy.AdminGroup != "" && a.Proxy.GroupsHeader == "" {
		errs = append(errs, "auth.proxy.admin_group: requires auth.proxy.groups_header")
	}
	return errs
}

// parseCommaList splits an env value on commas, trimming entries and
// dropping empty ones. An empty value gives an empty, non-nil list.
func parseCommaList(v string) []string {
	out := []string{}
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

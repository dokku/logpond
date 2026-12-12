package config

import (
	"strings"
	"testing"
)

func TestAuth157_DefaultsAndEnv(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", "")
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if c.Auth.Enabled || c.Auth.Session.IdleTimeout != "7d" || c.Auth.Session.MaxLifetime != "30d" ||
		c.Auth.Session.SecureCookie != "auto" || c.Audit.Retention != "90d" {
		t.Fatalf("defaults = %+v %+v", c.Auth, c.Audit)
	}
	if c.Auth.Proxy.TrustedProxiesExplicit || len(c.Auth.Proxy.TrustedProxies) == 0 {
		t.Fatalf("trusted proxies default = %+v", c.Auth.Proxy)
	}

	t.Setenv("LOGPOND_AUTH_ENABLED", "true")
	t.Setenv("LOGPOND_AUTH_BOOTSTRAP_ADMIN", "root:a long enough password")
	t.Setenv("LOGPOND_AUTH_PROXY_USER_HEADER", "X-Forwarded-User")
	t.Setenv("LOGPOND_AUTH_PROXY_TRUSTED_PROXIES", " 172.17.0.5 , 10.0.0.0/8,")
	t.Setenv("LOGPOND_AUDIT_RETENTION", "30d")
	c, err = Load("")
	if err != nil {
		t.Fatal(err)
	}
	if !c.Auth.Enabled || c.Audit.Retention != "30d" || c.Auth.Proxy.UserHeader != "X-Forwarded-User" {
		t.Fatalf("env = %+v", c.Auth)
	}
	if got := strings.Join(c.Auth.Proxy.TrustedProxies, "|"); got != "172.17.0.5|10.0.0.0/8" || !c.Auth.Proxy.TrustedProxiesExplicit {
		t.Fatalf("trusted proxies = %q explicit=%v", got, c.Auth.Proxy.TrustedProxiesExplicit)
	}
	if wide := c.Auth.Proxy.WideTrustedEntries(); len(wide) != 1 || wide[0] != "10.0.0.0/8" {
		t.Errorf("wide entries = %v", wide)
	}
	r, err := c.Redacted()
	if err != nil {
		t.Fatal(err)
	}
	if r.Auth.BootstrapAdmin != "root:***" {
		t.Errorf("redacted bootstrap = %q", r.Auth.BootstrapAdmin)
	}
	if c.Auth.BootstrapAdmin != "root:a long enough password" {
		t.Errorf("Redacted changed the original: %q", c.Auth.BootstrapAdmin)
	}
}

func TestAuth157_Validation(t *testing.T) {
	cases := map[string]func(*Auth){
		"must be name:password":               func(a *Auth) { a.BootstrapAdmin = "nocolon" },
		"invalid username":                    func(a *Auth) { a.BootstrapAdmin = "bad name:a long enough password" },
		"auth.bootstrap_admin: password":      func(a *Auth) { a.BootstrapAdmin = "root:short" },
		"must be at least 5m":                 func(a *Auth) { a.Session.IdleTimeout = "1m" },
		"must be auto|always|never":           func(a *Auth) { a.Session.SecureCookie = "false" },
		"at least 32 bytes":                   func(a *Auth) { a.Session.Secret = "short" },
		"is not an IP or CIDR":                func(a *Auth) { a.Proxy.TrustedProxies = []string{"nope"} },
		"requires auth.proxy.trusted_proxies": func(a *Auth) { a.Proxy.UserHeader = "X-User" },
		"requires auth.proxy.groups_header":   func(a *Auth) { a.Proxy.AdminGroup = "ops" },
	}
	for want, mutate := range cases {
		a := defaultAuth()
		mutate(&a)
		errs := strings.Join(a.validate(), "\n")
		if !strings.Contains(errs, want) {
			t.Errorf("want %q in %q", want, errs)
		}
	}
	if errs := defaultAuth().validate(); len(errs) != 0 {
		t.Errorf("defaults invalid: %v", errs)
	}
}

func TestAuth157_ReloadRefusesAuthKeys(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", "")
	a, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Load("")
	b.Auth.BootstrapAdmin = "root:a long enough password"
	b.Audit.Retention = "10d"
	viol := strings.Join(a.Reloadable(b), ",")
	if !strings.Contains(viol, "auth.bootstrap_admin") || strings.Contains(viol, "audit.retention") {
		t.Fatalf("reload violations = %q", viol)
	}
}

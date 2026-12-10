package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/config"
)

// TestWarnAuth_EmptyTrustedProxiesWithAutoCookie warns that the cookie
// will not be Secure behind a TLS-terminating proxy (#157).
func TestWarnAuth_EmptyTrustedProxiesWithAutoCookie(t *testing.T) {
	const marker = "session cookie will not be Secure"
	cases := []struct {
		name     string
		explicit bool
		trusted  []string
		cookie   string
		want     bool
	}{
		{"explicitly empty", true, nil, "auto", true},
		{"default list", false, []string{"127.0.0.1/32"}, "auto", false},
		{"set", true, []string{"10.0.0.1/32"}, "auto", false},
		{"cookie always", true, nil, "always", false},
	}
	for _, c := range cases {
		cfg := config.Defaults()
		cfg.Auth.Enabled = true
		cfg.Auth.Session.SecureCookie = c.cookie
		cfg.Auth.Proxy.TrustedProxiesExplicit = c.explicit
		cfg.Auth.Proxy.TrustedProxies = c.trusted
		var buf bytes.Buffer
		warnAuth(cfg, slog.New(slog.NewTextHandler(&buf, nil)))
		if got := strings.Contains(buf.String(), marker); got != c.want {
			t.Errorf("%s: warned=%v, want %v; log=%s", c.name, got, c.want, buf.String())
		}
	}
}

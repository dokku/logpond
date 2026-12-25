package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAllowedHosts412_Load(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(file, []byte("auth:\n  allowed_hosts: [logs.example.com, \"*.internal\"]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(file)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(c.Auth.AllowedHosts, "|"); got != "logs.example.com|*.internal" {
		t.Errorf("from the file = %q", got)
	}
	// It is not a secret, so GET /api/admin/config shows it.
	red, err := c.Redacted()
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(red.Auth.AllowedHosts, "|"); got != "logs.example.com|*.internal" {
		t.Errorf("redacted = %q", got)
	}
	t.Setenv("LOGPOND_AUTH_ALLOWED_HOSTS", " a.example , logpond.web,")
	if c, err = Load(file); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(c.Auth.AllowedHosts, "|"); got != "a.example|logpond.web" {
		t.Errorf("from the env var = %q", got)
	}
}

func TestAllowedHosts412_Validate(t *testing.T) {
	for _, h := range []string{"*", "logs", "logs.example.com", "Logs.Example.COM.", "*.example.com", "log_pond.web", "xn--bcher-kva.example", "10.0.0.5", "::1"} {
		c := Defaults()
		c.Auth.AllowedHosts = []string{h}
		if err := c.Validate(); err != nil {
			t.Errorf("%q: %v", h, err)
		}
	}
	for _, h := range []string{"", "https://logs.example.com", "logs.example.com:8080", "logs.example.com/", "*example.com", "a.*.com", "*.", "**", "bücher.example", "a b", ".example.com", "-x"} {
		c := Defaults()
		c.Auth.AllowedHosts = []string{"ok", h}
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "auth.allowed_hosts[1]") {
			t.Errorf("%q: err = %v", h, err)
		}
	}
	c := Defaults()
	c.Auth.AllowedHosts = []string{"https://me:hunter2@logs.example.com"}
	if err := c.Validate(); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("a password in the value: %v", err)
	}
}

func TestAllowedHosts412_NotReloadable(t *testing.T) {
	a, b := Defaults(), Defaults()
	b.Auth.AllowedHosts = []string{"logs.example.com"}
	if viol := a.Reloadable(b); !strings.Contains(strings.Join(viol, " "), "auth.allowed_hosts") {
		t.Errorf("violations = %v", viol)
	}
}

package config

import (
	"strings"
	"testing"
)

// #262: alerts.base_url is refused when it holds credentials, or the
// shapes a password takes when part of it is read as the host, and every
// error refusing it hides them, by the rule GET /api/admin/config uses.

const errBaseURL = `alerts.base_url: must be an http or https URL with a host, and no user name or password, query string, fragment or "@" in its path; got `

func TestValidate_BaseURLRefusedRedacted(t *testing.T) {
	// Every secret part in these values starts with "base-", which the
	// field name ("alerts.base_url") does not hold.
	for _, tc := range []struct{ in, want string }{
		{"base-user:base-pass-1@logs:8080", errBaseURL + `"***@logs:8080"`},
		{"ftp://base-user:base-pass-2@logs", errBaseURL + `"ftp://***@logs"`},
		{"https://base-user:base pass-3@logs", errBaseURL + `"https://***@logs"`},
		{"https://base-user:base-pass-4@", errBaseURL + `"https://***@"`},
		{"https://base-user:base%zzpass-5@logs", errBaseURL + `"https://***@logs"`},
		{"://base-user:base-pass-6@logs", errBaseURL + `"***@logs"`},
		{"https://base-user:base-p/ss-7@logs", errBaseURL + `"https://***@logs"`},
		{"https://base-user:base-p#ss-8@logs", errBaseURL + `"https://***@logs"`},
		{"https://base-user:base-p?ss-9@logs", errBaseURL + `"https://***@logs"`},
		{"https://base-user:base-pass-10@logs.example", errBaseURL + `"https://***@logs.example"`},
		{"https://base-user-11@logs.example", errBaseURL + `"https://***@logs.example"`},
		{"https://base-tok/en-12@logs.example", errBaseURL + `"https://***@logs.example"`},
		{"https://base-tok?en-13@logs.example", errBaseURL + `"https://***@logs.example"`},
		{"https://base-tok#en-14@logs.example", errBaseURL + `"https://***@logs.example"`},
		{"https://base-user:123/base-15@logs.example", errBaseURL + `"https://***@logs.example"`},
		{"https://logs.example/?token=base-tok-16", errBaseURL + `"https://logs.example/?token=***"`},
		{"https://logs.example/#base-frag-17", errBaseURL + `"https://logs.example/#***"`},
		{"https://logs.example/?", errBaseURL + `"https://logs.example/?"`},
		// Without credentials the value is shown as written.
		{"logs.example", errBaseURL + `"logs.example"`},
		{"http://:9", errBaseURL + `"http://:9"`},
		{"https://:8080", errBaseURL + `"https://:8080"`},
		{"https://@logs.example", errBaseURL + `"https://***@logs.example"`},
		{"https://base-user:@logs.example", errBaseURL + `"https://***@logs.example"`},
	} {
		c := Defaults()
		c.Alerts.BaseURL = tc.in
		err := c.Validate()
		if err == nil {
			t.Errorf("%q: accepted", tc.in)
			continue
		}
		msg := err.Error()
		if !strings.Contains(msg, tc.want) {
			t.Errorf("%q: error %q, want it to hold %q", tc.in, msg, tc.want)
		}
		if strings.Contains(msg, "base-") || strings.Contains(msg, "parse") {
			t.Errorf("%q: error %q shows the raw value", tc.in, msg)
		}
	}

	for _, in := range []string{
		"https://logs.example",
		"HTTPS://logs.example",
		"http://logs.example:8080/",
		"https://logs.example/logpond",
		"https://logs.example/%40x",
		"https://[::1]:8080",
	} {
		c := Defaults()
		c.Alerts.BaseURL = in
		if err := c.Validate(); err != nil {
			t.Errorf("%q: %v", in, err)
		}
	}
}

func TestLoad_BaseURLRefusedRedacted(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", "")
	for in, shown := range map[string]string{
		"base-user:env-pass@logs:8080":            errBaseURL + `"***@logs:8080"`,
		"https://base-user:env-pass@logs.example": errBaseURL + `"https://***@logs.example"`,
	} {
		t.Setenv("LOGPOND_ALERTS_BASE_URL", in)
		_, err := Load("")
		if err == nil {
			t.Fatalf("%q loaded", in)
		}
		if msg := err.Error(); !strings.Contains(msg, shown) || strings.Contains(msg, "env-pass") || strings.Contains(msg, "base-user") {
			t.Fatalf("%q: error = %q", in, msg)
		}
	}
}

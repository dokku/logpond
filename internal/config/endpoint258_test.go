package config

import (
	"strings"
	"testing"
)

// #258: with archive.backend: s3, archive.s3.endpoint must be one the S3
// client can use without repeating its credentials in an error, and the
// error refusing it hides them.

func s3Config(endpoint string) *Config {
	c := Defaults()
	c.Archive.Backend = "s3"
	c.Archive.S3.Bucket = "logs"
	c.Archive.S3.Endpoint = endpoint
	c.Retention.MaxAge = "30d"
	return c
}

func TestValidate_S3EndpointNeedsScheme(t *testing.T) {
	refused := map[string][]string{
		"user:pass@minio:9000":                {"pass"},
		"minio:9000":                          nil,
		"ftp://minio:9000":                    nil,
		"https://":                            nil,
		"https:///x":                          nil,
		"http://:9":                           nil,
		"https://user:pa?ss@minio:9000":       {"pa?ss", "ss@"},
		"https://user:pa ss@minio:9000":       {"pa ss", "ss@"},
		"https://user:pass@minio:9000/p?x=1":  {"pass"},
		"https://minio:9000/?":                nil,
		"https://minio:9000?":                 nil,
		"https://tok?en@minio:9000":           {"tok", "en@"},
		"https://user:123/ab@minio:9000":      {"123", "ab@"},
		"https://tok/en@minio:9000":           {"tok", "en@"},
		"https://tok#en@minio:9000":           {"tok", "en@"},
		" https://user:pass@minio:9000":       {"pass"},
		"https://minio:9000/a@b":              nil,
		"https://user:pass@minio:9000/#frag":  {"pass"},
		"https://user:pass@minio:9000/x?a=@b": {"pass"},
	}
	for in, secrets := range refused {
		err := s3Config(in).Validate()
		if err == nil {
			t.Errorf("%q: accepted", in)
			continue
		}
		msg := err.Error()
		if !strings.Contains(msg, "archive.s3.endpoint: must be an http or https URL") {
			t.Errorf("%q: error %q does not name archive.s3.endpoint", in, msg)
		}
		if strings.Contains(msg, "parse") {
			t.Errorf("%q: error %q has url.Parse's text", in, msg)
		}
		if strings.Contains(in, "@") && strings.Contains(msg, strings.TrimSpace(in)) {
			t.Errorf("%q: error %q shows the raw value", in, msg)
		}
		for _, s := range secrets {
			if strings.Contains(msg, s) {
				t.Errorf("%q: error %q shows %q", in, msg, s)
			}
		}
	}

	for _, in := range []string{
		"",
		"https://minio:9000",
		"http://minio:9000",
		"HTTPS://minio:9000",
		"https://minio:9000/",
		"https://minio:9000/path",
		"https://[::1]:9000",
		"https://user:pass@minio:9000",
		"https://user:p@ss@minio:9000",
		"https://user:p%40ss@minio:9000",
		"https://minio:9000/%40x",
		"https://s3.us-east-1.amazonaws.com",
	} {
		if err := s3Config(in).Validate(); err != nil {
			t.Errorf("%q: %v", in, err)
		}
	}

	// The endpoint is only used by the s3 backend.
	c := s3Config("user:pass@minio:9000")
	c.Archive.Backend = "none"
	if err := c.Validate(); err != nil {
		t.Errorf("backend none: %v", err)
	}
}

func TestLoad_S3EndpointNeedsScheme(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", "")
	t.Setenv("LOGPOND_ARCHIVE_BACKEND", "s3")
	t.Setenv("LOGPOND_ARCHIVE_S3_BUCKET", "logs")
	t.Setenv("LOGPOND_RETENTION_MAX_AGE", "30d")
	t.Setenv("LOGPOND_ARCHIVE_S3_ENDPOINT", "minio-user:env-pass@minio:9000")
	_, err := Load("")
	if err == nil {
		t.Fatal("scheme-less endpoint loaded")
	}
	if msg := err.Error(); !strings.Contains(msg, `got "***@minio:9000"`) || strings.Contains(msg, "env-pass") || strings.Contains(msg, "minio-user") {
		t.Fatalf("error = %q", msg)
	}
}

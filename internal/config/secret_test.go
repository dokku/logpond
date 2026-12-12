package config

import (
	"bytes"
	"encoding/json"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// withSecrets sets every secret Config holds to a distinctive value
// and returns those values.
func withSecrets(c *Config) []string {
	c.Archive.S3.AccessKeyID = "AKIA-SECRET-ID-1"
	c.Archive.S3.SecretAccessKey = "s3-secret-key-2"
	c.Archive.S3.Endpoint = "https://minio-user:endpoint-pass-3@minio.example:9000"
	c.Archive.Script.Env = map[string]string{"RESTIC_PASSWORD": "restic-pass-4", "EMPTY": ""}
	c.Auth.BootstrapAdmin = "root:bootstrap-pass-5-long-enough"
	c.Auth.Session.Secret = "session-secret-6-0123456789abcdefghijkl"
	c.Alerts.BaseURL = "https://alert-user:baseurl-pass-7@logs.example/?X-Token=query-secret-10"
	c.Sources = []Source{{Name: "default", IngestTokens: []string{"lpk-token-8", "lpk-token-9"}, Extract: map[string][]string{"service": {"app"}}}}
	return []string{"AKIA-SECRET-ID-1", "s3-secret-key-2", "endpoint-pass-3", "minio-user", "restic-pass-4",
		"bootstrap-pass-5", "session-secret-6", "baseurl-pass-7", "alert-user", "lpk-token-8", "lpk-token-9",
		"query-secret-10"}
}

func TestEffective_RedactsSecrets(t *testing.T) {
	c := Defaults()
	secrets := withSecrets(c)
	c.DataDir = "/data-dir-shown"
	c.Archive.S3.Bucket = "bucket-shown"
	eff, err := c.Effective()
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(eff)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range secrets {
		if bytes.Contains(b, []byte(s)) {
			t.Errorf("effective config shows %q: %s", s, b)
		}
	}
	for _, s := range []string{"/data-dir-shown", "bucket-shown", `"root:***"`, `"https://***@minio.example:9000"`,
		`"https://***@logs.example/?X-Token=***"`, `"ingest_tokens":["***","***"]`, `"RESTIC_PASSWORD":"***"`, `"EMPTY":""`,
		`"service":["app"]`, `"secret_access_key":"***"`} {
		if !bytes.Contains(b, []byte(s)) {
			t.Errorf("effective config lacks %s: %s", s, b)
		}
	}
	if c.Archive.S3.SecretAccessKey != "s3-secret-key-2" || c.Sources[0].IngestTokens[0] != "lpk-token-8" {
		t.Error("Effective changed the original")
	}
}

// TestEffective_EnvSecrets loads every secret through the environment,
// the way Dokku sets them, and scans both outputs' bytes (#202).
func TestEffective_EnvSecrets(t *testing.T) {
	t.Setenv("LOGPOND_SOURCES_JSON", `[{"name":"web","ingest_tokens":["json-token-1"],"extract":{}}]`)
	t.Setenv("LOGPOND_INGEST_TOKEN__web", "env-token-2")
	t.Setenv("LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_PASSWORD", "script-env-3")
	t.Setenv("LOGPOND_AUTH_SESSION_SECRET", "env-session-secret-4-0123456789abcdef")
	t.Setenv("LOGPOND_ARCHIVE_S3_SECRET_ACCESS_KEY", "env-s3-key-5")
	t.Setenv("LOGPOND_ARCHIVE_S3_ACCESS_KEY_ID", "env-s3-id-6")
	t.Setenv("LOGPOND_ARCHIVE_S3_ENDPOINT", "minio-user-7:env-endpoint-8@minio:9000")
	t.Setenv("LOGPOND_AUTH_BOOTSTRAP_ADMIN", "admin:env-bootstrap-9-long-enough")
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	eff, err := c.Effective()
	if err != nil {
		t.Fatal(err)
	}
	effJSON, _ := json.Marshal(eff)
	redacted, err := c.Redacted()
	if err != nil {
		t.Fatal(err)
	}
	logJSON, _ := json.Marshal(redacted)
	for _, s := range []string{"json-token-1", "env-token-2", "script-env-3", "env-session-secret-4", "env-s3-key-5",
		"env-s3-id-6", "minio-user-7", "env-endpoint-8", "env-bootstrap-9"} {
		if bytes.Contains(effJSON, []byte(s)) {
			t.Errorf("effective config shows %q", s)
		}
		if bytes.Contains(logJSON, []byte(s)) {
			t.Errorf("Redacted shows %q", s)
		}
	}
	if !bytes.Contains(effJSON, []byte(`"endpoint":"***@minio:9000"`)) {
		t.Errorf("scheme-less endpoint: %s", effJSON)
	}
}

func TestRedactURL(t *testing.T) {
	for in, want := range map[string]string{
		"":                                 "",
		"https://minio:9000":               "https://minio:9000",
		"https://user:pass@host":           "https://***@host",
		"https://user:pass@host:9000/path": "https://***@host:9000/path",
		"user:pass@minio:9000":             "***@minio:9000",
		"user:p@ss@minio:9000":             "***@minio:9000",
		"http://u:p/w@h/x":                 "http://***@h/x",
		"https://host/path?x=y":            "https://host/path?x=***",
		"https://host/a@b":                 "https://***@b",
		"https://user:pa?ss@host":          "https://***@host",
		"user:pa#ss@minio:9000":            "***@minio:9000",
		"user:pass@host/x?u=http://y":      "***@host/x?u=***",
		"https://host/?email=a@b":          "https://***@b",
		"HTTPS://user:pass@host":           "HTTPS://***@host",
		"s3+https://user:pass@host":        "s3+https://***@host",
		"https://user:pass@[::1]:9000":     "https://***@[::1]:9000",
		"user:p/a://ss@host":               "***@host",
		"://user:pass@host":                "***@host",
		// #262: query values and the fragment are hidden too.
		"https://host/p?token=abc&x=1":                "https://host/p?token=***&x=***",
		"https://host/p?token=abc&x=":                 "https://host/p?token=***&x=",
		"https://host/p?tok3n":                        "https://host/p?***",
		"https://host/p?a=1&&b":                       "https://host/p?a=***&&***",
		"https://host/p?":                             "https://host/p?",
		"https://host/p?a==b":                         "https://host/p?a=***",
		"https://host/p#frag":                         "https://host/p#***",
		"https://host/p#":                             "https://host/p#",
		"https://host/p?a=1#frag?b=2":                 "https://host/p?a=***#***",
		"https://host/p#frag?b=2":                     "https://host/p#***",
		"https://user:pass@host/p?t=x#f":              "https://***@host/p?t=***#***",
		"minio:9000?token=abc":                        "minio:9000?token=***",
		"https://u:p?a=b@host/p?t=x":                  "https://***@host/p?t=***",
		"https://host/p?redirect=https://x/":          "https://host/p?redirect=***",
		"https://host/?email=a@b&token=SECRET":        "https://***@***&token=***",
		"https://host/?email=a@b;token=SECRET":        "https://***@***;token=***",
		"https://host/?email=a@b=SECRET":              "https://***@b=***",
		"https://host/?email=a@b&x=1?y=SECRET":        "https://***@***&x=***?y=***",
		"https://host/?email=a@b&x=1#SECRET":          "https://***@***&x=***#***",
		"https://host/?a=x@y#SECRET":                  "https://***@y#***",
		"https://host/p?abc123tok;x=1":                "https://host/p?***;x=***",
		"https://host/p?tok=abc==":                    "https://host/p?tok=***",
		"https://host/p?u=http://y?a=b":               "https://host/p?u=***",
		"https://host/p?u=http://u:p@y":               "https://***@y",
		"https://host/p?a=1&a=2":                      "https://host/p?a=***&a=***",
		"https://host/p?a%3Db=c%26d":                  "https://host/p?a%3Db=***",
		"https://user:pa?ss@host/p":                   "https://***@host/p",
		"https://host/#state=a@b&access_token=SECRET": "https://***@***&access_token=***",
		"https://host/p#x@y;k=SECRET":                 "https://***@***;k=***",
		"https://host/#k=v@x&y=SECRET":                "https://***@***&y=***",
		"user:pa#ss@host/p":                           "***@host/p",
		"https://host/#tok@en":                        "https://***@en",
		"https://user:pa?ss@host/p?a&b":               "https://***@host/p?***&***",
	} {
		if got := RedactURL(in); got != want {
			t.Errorf("RedactURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestRedacted_DeepCopyThenBlank: the startup log keeps every field,
// yaml:"-" ones included, and blanks the same secrets as the route.
func TestRedacted_DeepCopyThenBlank(t *testing.T) {
	c := Defaults()
	withSecrets(c)
	c.Auth.Proxy.TrustedProxiesExplicit = true
	r, err := c.Redacted()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Auth.Proxy.TrustedProxiesExplicit {
		t.Error("Redacted dropped TrustedProxiesExplicit")
	}
	if r.Auth.BootstrapAdmin != "root:***" || r.Auth.Session.Secret != "***" || r.Archive.S3.AccessKeyID != "***" {
		t.Errorf("redacted auth/s3 = %+v %+v", r.Auth, r.Archive.S3)
	}
	if r.Archive.Script.Env["EMPTY"] != "" || r.Archive.Script.Env["RESTIC_PASSWORD"] != "***" {
		t.Errorf("script env = %v", r.Archive.Script.Env)
	}
	if r.Sources[0].Extract["service"][0] != "app" {
		t.Errorf("extract = %v", r.Sources[0].Extract)
	}
	r.Sources[0].Extract["service"][0] = "changed"
	if c.Sources[0].Extract["service"][0] != "app" {
		t.Error("Redacted shares the extract map with the original")
	}
	if c.Auth.Session.Secret == "***" {
		t.Error("Redacted changed the original")
	}
}

// TestSecret_DefaultIsHidden: a section with no secret tag is hidden.
func TestSecret_DefaultIsHidden(t *testing.T) {
	type inner struct {
		Shown  string `yaml:"shown" secret:"false"`
		Hidden string `yaml:"hidden"`
	}
	type root struct {
		Public   inner `yaml:"public" secret:"false"`
		Untagged inner `yaml:"untagged"`
		Skipped  inner `yaml:"-"`
	}
	v := root{Public: inner{"a", "b"}, Untagged: inner{"c", "d"}, Skipped: inner{"e", "f"}}
	out, err := redactCopy(reflect.ValueOf(v), modeSecret)
	if err != nil {
		t.Fatal(err)
	}
	got := out.Interface().(root)
	if got.Public.Shown != "a" || got.Public.Hidden != "b" {
		t.Errorf("public section = %+v", got.Public)
	}
	if got.Untagged.Shown != "c" || got.Untagged.Hidden != "***" {
		t.Errorf("untagged section = %+v", got.Untagged)
	}
	if got.Skipped.Shown != "e" || got.Skipped.Hidden != "***" {
		t.Errorf("yaml:\"-\" section = %+v", got.Skipped)
	}
}

// TestSecret_UnsupportedKindFails: the walker fails closed on a kind
// it can't redact.
func TestSecret_UnsupportedKindFails(t *testing.T) {
	type withAny struct {
		X any `yaml:"x"`
	}
	if _, err := redactCopy(reflect.ValueOf(withAny{X: "s"}), modeSecret); err == nil {
		t.Error("interface field: want an error")
	}
	if err := checkRedactable(reflect.TypeOf(withAny{})); err == nil {
		t.Error("checkRedactable(interface): want an error")
	}
	type withIntKey struct {
		M map[int]string `yaml:"m"`
	}
	if err := checkRedactable(reflect.TypeOf(withIntKey{})); err == nil {
		t.Error("checkRedactable(map[int]string): want an error")
	}
}

// TestSecret_ConfigKindsSupported: every kind in Config can be walked,
// so a new field of another kind fails here and not in the route.
func TestSecret_ConfigKindsSupported(t *testing.T) {
	if err := checkRedactable(reflect.TypeOf(Config{})); err != nil {
		t.Fatal(err)
	}
}

// secretLooking are names that may hold a secret or a URL with
// credentials in it.
var secretLooking = regexp.MustCompile(`token|secret|pass|private|cert|bearer|cookie|key|credential|env|url|uri|endpoint|dsn`)

// TestSecret_SecretLookingNamesAreTagged: a field whose name looks
// secret must carry its own secret tag, so a new one under a public
// section (alerts.webhook_secret) is a decision, not an accident.
func TestSecret_SecretLookingNamesAreTagged(t *testing.T) {
	var walk func(t reflect.Type, path string, out *[]string)
	walk = func(rt reflect.Type, path string, out *[]string) {
		for rt.Kind() == reflect.Pointer || rt.Kind() == reflect.Slice || rt.Kind() == reflect.Array || rt.Kind() == reflect.Map {
			rt = rt.Elem()
		}
		if rt.Kind() != reflect.Struct {
			return
		}
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			name := strings.Split(f.Tag.Get("yaml"), ",")[0]
			if name == "" || name == "-" {
				name = f.Name
			}
			p := name
			if path != "" {
				p = path + "." + name
			}
			if _, tagged := f.Tag.Lookup("secret"); !tagged && secretLooking.MatchString(strings.ToLower(name)) {
				*out = append(*out, p)
			}
			walk(f.Type, p, out)
		}
	}
	var missing []string
	walk(reflect.TypeOf(Config{}), "", &missing)
	if len(missing) > 0 {
		t.Errorf("fields that look secret need their own secret tag: %v", missing)
	}
}

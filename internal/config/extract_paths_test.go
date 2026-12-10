package config

import (
	"reflect"
	"strings"
	"testing"
)

func TestValidate_RejectsMalformedExtractPaths(t *testing.T) {
	cases := []struct {
		path string
		want string
	}{
		{``, "sources[0].extract.service[0]: empty path"},
		{`a..b`, "sources[0].extract.service[0]: path `a..b`: empty segment at byte 3; write an empty key as \"\""},
		{`a.`, "sources[0].extract.service[0]: path `a.`: empty segment at the end; write an empty key as \"\""},
		{`label."com.dokku`, "sources[0].extract.service[0]: path `label.\"com.dokku`: unterminated quoted segment starting at byte 7"},
		{`"a\nb"`, "sources[0].extract.service[0]: path `\"a\\nb\"`: invalid escape \\n at byte 3; only \\\" and \\\\ are allowed in a quoted segment"},
		{`"a"b`, "sources[0].extract.service[0]: path `\"a\"b`: unexpected \"b\" at byte 4 after a quoted segment; expected \".\" or the end of the path"},
	}
	for _, c := range cases {
		cfg := Defaults()
		cfg.Sources = []Source{{Name: "dokku", Extract: map[string][]string{"service": {c.path}}}}
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("path %s: want error containing\n  %s\ngot\n  %v", c.path, c.want, err)
		}
	}
}

func TestValidate_ExtractPathErrorsAreSortedByField(t *testing.T) {
	cfg := Defaults()
	cfg.Sources = []Source{{Name: "dokku", Extract: map[string][]string{
		"service":   {"ok", "a..b"},
		"host":      {`"x`},
		"timestamp": {""},
	}}}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("want error")
	}
	msg := err.Error()
	h := strings.Index(msg, "sources[0].extract.host[0]")
	s := strings.Index(msg, "sources[0].extract.service[1]")
	ts := strings.Index(msg, "sources[0].extract.timestamp[0]")
	if h < 0 || s < 0 || ts < 0 || !(h < s && s < ts) {
		t.Errorf("errors missing or out of order: %s", msg)
	}
}

func TestValidate_AcceptsQuotedExtractPaths(t *testing.T) {
	cfg := Defaults()
	cfg.Sources = append(cfg.Sources, Source{Name: "k3s", Extract: map[string][]string{
		"service": {`label."com.dokku.app-name"`, `kubernetes.labels."app.kubernetes.io/name"`, `"app.kubernetes.io/name"`, `a."".b`},
	}})
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidate_DefaultSourceStillValid(t *testing.T) {
	if err := Defaults().Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

// TestLoad_YAMLQuotedPathForms pins how YAML hands quoted paths over.
// A path that starts with a quote keeps it only inside YAML single
// quotes; written with YAML double quotes it arrives bare, loads and
// never matches the dotted key, which is why the docs single-quote it.
func TestLoad_YAMLQuotedPathForms(t *testing.T) {
	path := writeConfig(t, `
sources:
  - name: k3s
    extract:
      service:
        - '"app.kubernetes.io/name"'
        - "app.kubernetes.io/name"
        - 'label."com.dokku.app-name"'
        - label."com.dokku.app-name"
      host: [label."com.dokku.app-name", '"app.kubernetes.io/name"', "app.kubernetes.io/name"]
`)
	c, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := []string{
		`"app.kubernetes.io/name"`,
		`app.kubernetes.io/name`,
		`label."com.dokku.app-name"`,
		`label."com.dokku.app-name"`,
	}
	if got := c.Sources[0].Extract["service"]; !reflect.DeepEqual(got, want) {
		t.Errorf("block list:\n got %q\nwant %q", got, want)
	}
	wantFlow := []string{`label."com.dokku.app-name"`, `"app.kubernetes.io/name"`, `app.kubernetes.io/name`}
	if got := c.Sources[0].Extract["host"]; !reflect.DeepEqual(got, wantFlow) {
		t.Errorf("flow list:\n got %q\nwant %q", got, wantFlow)
	}
}

func TestLoad_SourcesJSONQuotedPath(t *testing.T) {
	t.Setenv("LOGPOND_SOURCES_JSON", `[{"name":"dokku","extract":{"service":["label.\"com.dokku.app-name\""]}}]`)
	c, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := c.Sources[0].Extract["service"]; !reflect.DeepEqual(got, []string{`label."com.dokku.app-name"`}) {
		t.Errorf("service: %q", got)
	}
}

func TestLoad_SourcesJSONMalformedPathFails(t *testing.T) {
	t.Setenv("LOGPOND_SOURCES_JSON", `[{"name":"dokku","extract":{"service":["label.\"com.dokku"]}}]`)
	_, err := Load("")
	if err == nil || !strings.Contains(err.Error(), "sources[0].extract.service[0]: path `label.\"com.dokku`: unterminated quoted segment") {
		t.Fatalf("want path error; got %v", err)
	}
}

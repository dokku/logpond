package config

import (
	"testing"
)

// #159: SourcesBuiltin says the sources are the built-in `default`
// source: the file has no `sources` key and LOGPOND_SOURCES_JSON is
// unset. The key is what counts, not its value, and no case changes
// what Load returned before the flag existed.
func TestSourcesBuiltin159(t *testing.T) {
	builtinExtract := `    extract:
      timestamp: [timestamp, ts, time, "@timestamp"]
      level: [level, severity]
      message: [message, msg]
      service: [service, app]
      host: [host, hostname]
`
	cases := []struct {
		name    string
		file    string // "" = no file
		env     *string
		sources int
		builtin bool
	}{
		{name: "no file", sources: 1, builtin: true},
		{name: "no sources key", file: "port: 8081\n", sources: 1, builtin: true},
		{name: "empty file", file: "\n", sources: 1, builtin: true},
		{name: "empty list", file: "sources: []\n", sources: 0, builtin: false},
		{name: "null", file: "sources:\n", sources: 0, builtin: false},
		{name: "explicit null", file: "sources: null\n", sources: 0, builtin: false},
		{name: "tilde", file: "sources: ~\n", sources: 0, builtin: false},
		{name: "same as built-in", file: "sources:\n  - name: default\n" + builtinExtract, sources: 1, builtin: false},
		{name: "env json", env: strPtr(`[{"name":"vector","extract":{"timestamp":["@timestamp"]}}]`), sources: 1, builtin: false},
		{name: "env json null", env: strPtr(`null`), sources: 0, builtin: false},
		{name: "env json over a file without the key", file: "port: 8081\n", env: strPtr(`[{"name":"vector","extract":{}}]`), sources: 1, builtin: false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path := ""
			if c.file != "" {
				path = writeConfig(t, c.file)
			}
			if c.env != nil {
				t.Setenv("LOGPOND_SOURCES_JSON", *c.env)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if len(cfg.Sources) != c.sources {
				t.Fatalf("sources = %d, want %d", len(cfg.Sources), c.sources)
			}
			if cfg.SourcesBuiltin != c.builtin {
				t.Fatalf("SourcesBuiltin = %v, want %v", cfg.SourcesBuiltin, c.builtin)
			}
		})
	}
}

func strPtr(s string) *string { return &s }

// The flag is not part of the file, the env walk, the reload diff or
// the redacted copy's secrets.
func TestSourcesBuiltin159_NotReloadableDiff(t *testing.T) {
	a, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Load(writeConfig(t, "sources:\n  - name: default\n    extract:\n      message: [message]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !a.SourcesBuiltin || b.SourcesBuiltin {
		t.Fatalf("builtin = %v, %v", a.SourcesBuiltin, b.SourcesBuiltin)
	}
	if viol := a.Reloadable(b); len(viol) != 0 {
		t.Fatalf("Reloadable = %v, want none: sources are reloadable and the flag is not compared", viol)
	}
	if r, err := a.Redacted(); err != nil || !r.SourcesBuiltin {
		t.Fatal("Redacted dropped SourcesBuiltin; it is not a secret")
	}
}

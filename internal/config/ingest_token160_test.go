package config

import (
	"os"
	"reflect"
	"testing"
)

func load160(t *testing.T, yaml string) *Config {
	t.Helper()
	path := t.TempDir() + "/c.yaml"
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return c
}

func TestIngestTokenOrigins_FileEnvAndBoth(t *testing.T) {
	t.Setenv("LOGPOND_INGEST_TOKEN__default", "both,envonly")
	c := load160(t, `sources:
  - name: default
    ingest_tokens: [fileonly, both]
    extract: {timestamp: [timestamp]}
  - name: public
    ingest_tokens: [p]
    extract: {timestamp: [timestamp]}
`)
	got := c.IngestTokenOrigins("default")
	want := []TokenOrigin{
		{Token: "fileonly", Origins: []string{TokenOriginFile}},
		{Token: "both", Origins: []string{TokenOriginFile, TokenOriginEnv}},
		{Token: "envonly", Origins: []string{TokenOriginEnv}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("origins = %+v", got)
	}
	if got := c.IngestTokenOrigins("public"); len(got) != 1 || got[0].Origins[0] != TokenOriginFile {
		t.Fatalf("public = %+v", got)
	}
	if got := c.IngestTokenOrigins("ghost"); got != nil {
		t.Fatalf("ghost = %+v", got)
	}
	// The origin fields (yaml:"-") don't make the config differ on reload.
	c2 := load160(t, `sources:
  - name: default
    ingest_tokens: [fileonly, both]
    extract: {timestamp: [timestamp]}
  - name: public
    ingest_tokens: [p]
    extract: {timestamp: [timestamp]}
`)
	if diff := c.Reloadable(c2); len(diff) != 0 {
		t.Fatalf("Reloadable = %v", diff)
	}
}

func TestIngestTokenOrigins_SourcesJSON(t *testing.T) {
	t.Setenv("LOGPOND_SOURCES_JSON", `[{"name":"default","ingest_tokens":["j"],"extract":{"timestamp":["timestamp"]}}]`)
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	got := c.IngestTokenOrigins("default")
	if len(got) != 1 || !reflect.DeepEqual(got[0].Origins, []string{TokenOriginSourcesJSON}) {
		t.Fatalf("origins = %+v", got)
	}
}

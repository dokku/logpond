package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// #237: LOGPOND_INGEST_TOKEN__<name> for a source the config does not
// define used to create that source, with no extraction rules.

// checkTokenEnvErr fails t unless err names variable and holds none of
// the token values. The message reaches the reload response and the
// audit log, so it must never carry a secret.
func checkTokenEnvErr(t *testing.T, err error, variable string, tokens ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want an error naming %s; got nil", variable)
	}
	if !strings.Contains(err.Error(), variable+":") {
		t.Errorf("error does not name %s: %v", variable, err)
	}
	for _, tok := range tokens {
		if strings.Contains(err.Error(), tok) {
			t.Errorf("error leaks a token value: %v", err)
		}
	}
}

func TestLoad_IngestTokenEnv_UnknownSourceRejected(t *testing.T) {
	t.Setenv("LOGPOND_INGEST_TOKEN__ghost", "lpk_live_one")
	c, err := Load("")
	if err == nil {
		t.Fatalf("Load accepted a token for an unconfigured source; sources: %+v", c.Sources)
	}
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__ghost", "lpk_live_one")
}

func TestLoad_IngestTokenEnv_SourcesJSONReplacesDefault(t *testing.T) {
	t.Setenv("LOGPOND_SOURCES_JSON", `[{"name":"vector","extract":{"timestamp":["@timestamp"]}}]`)
	t.Setenv("LOGPOND_INGEST_TOKEN__default", "lpk_live_one")
	c, err := Load("")
	if err == nil {
		t.Fatalf("Load accepted a token for a source LOGPOND_SOURCES_JSON does not define; sources: %+v", c.Sources)
	}
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__default", "lpk_live_one")
	if !strings.Contains(err.Error(), "LOGPOND_SOURCES_JSON") {
		t.Errorf("error does not say the sources come from LOGPOND_SOURCES_JSON: %v", err)
	}
}

// A reload re-runs Load, so a source removed from the file while its
// env token is set must fail the reload rather than survive.
func TestLoad_IngestTokenEnv_SourceRemovedFromFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.yaml")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("LOGPOND_INGEST_TOKEN__app", "lpk_live_one")
	write("sources:\n  - name: app\n    extract: {timestamp: [ts]}\n")
	if _, err := Load(path); err != nil {
		t.Fatalf("Load with the source configured: %v", err)
	}
	write("sources:\n  - name: other\n    extract: {timestamp: [ts]}\n")
	c, err := Load(path)
	if err == nil {
		t.Fatalf("Load kept a removed source alive through its env token; sources: %+v", c.Sources)
	}
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__app", "lpk_live_one")
}

func TestLoad_IngestTokenEnv_EmptyValueUnknownSource(t *testing.T) {
	t.Setenv("LOGPOND_INGEST_TOKEN__ghost", "")
	c, err := Load("")
	if err == nil {
		t.Fatalf("Load accepted an empty token for an unconfigured source; sources: %+v", c.Sources)
	}
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__ghost")
}

func TestLoad_IngestTokenEnv_EmptySuffix(t *testing.T) {
	t.Setenv("LOGPOND_INGEST_TOKEN__", "lpk_live_one")
	c, err := Load("")
	if err == nil {
		t.Fatalf("Load accepted a token variable with no source name; sources: %+v", c.Sources)
	}
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__", "lpk_live_one")
}

func TestLoad_IngestTokenEnv_SeveralUnknownSorted(t *testing.T) {
	t.Setenv("LOGPOND_INGEST_TOKEN__zeta", "lpk_live_z")
	t.Setenv("LOGPOND_INGEST_TOKEN__alpha", "lpk_live_a")
	_, err := Load("")
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__alpha", "lpk_live_a", "lpk_live_z")
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__zeta", "lpk_live_a", "lpk_live_z")
	if a, z := strings.Index(err.Error(), "__alpha"), strings.Index(err.Error(), "__zeta"); a > z {
		t.Errorf("want alpha before zeta: %v", err)
	}
}

func TestLoad_IngestTokenEnv_UppercaseSuffixHint(t *testing.T) {
	t.Setenv("LOGPOND_INGEST_TOKEN__DEFAULT", "lpk_live_one")
	_, err := Load("")
	checkTokenEnvErr(t, err, "LOGPOND_INGEST_TOKEN__DEFAULT", "lpk_live_one")
	if !strings.Contains(err.Error(), "did you mean LOGPOND_INGEST_TOKEN__default") {
		t.Errorf("want a lowercase hint: %v", err)
	}
	if strings.Contains(err.Error(), "does not match") {
		t.Errorf("want the variable error, not the name-pattern error: %v", err)
	}
}

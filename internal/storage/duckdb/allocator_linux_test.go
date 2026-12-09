//go:build linux

package duckdb

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// The C constructor's value and the documented Go constant must agree.
func TestDefaultAllocatorConf_MatchesConstructor(t *testing.T) {
	if got := cDefaultAllocatorConf(); got != DefaultAllocatorConf {
		t.Fatalf("constructor sets %q, DefaultAllocatorConf is %q", got, DefaultAllocatorConf)
	}
}

// allocatorConfChildEnv makes the test binary, run as a child process,
// print what the constructor did at its start and exit.
const allocatorConfChildEnv = "LOGPOND_TEST_ALLOCATOR_CONF_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(allocatorConfChildEnv) == "1" {
		// The C environment is what jemalloc reads. Go's os.Getenv reads
		// its own copy of the environment the process started with, so it
		// does not see the constructor's value.
		v, ok := cGetenv(AllocatorConfEnv)
		os.Stdout.WriteString(strings.Join([]string{
			boolString(AllocatorConfDefaulted()), boolString(ok), v,
		}, "|") + "\n")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func boolString(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func runAllocatorConfChild(t *testing.T, env []string) []string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(env, allocatorConfChildEnv+"=1")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("child: %v", err)
	}
	return strings.Split(strings.TrimSpace(string(out)), "|")
}

func environWithout(name string) []string {
	var out []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, name+"=") {
			out = append(out, kv)
		}
	}
	return out
}

func TestAllocatorConf_SetAtStartWhenUnset(t *testing.T) {
	got := runAllocatorConfChild(t, environWithout(AllocatorConfEnv))
	want := []string{"true", "true", DefaultAllocatorConf}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("defaulted|set|value = %q, want %q", got, want)
	}
}

func TestAllocatorConf_KeepsOperatorValue(t *testing.T) {
	got := runAllocatorConfChild(t, append(environWithout(AllocatorConfEnv), AllocatorConfEnv+"=dirty_decay_ms:500"))
	want := []string{"false", "true", "dirty_decay_ms:500"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("defaulted|set|value = %q, want %q", got, want)
	}
}

func TestAllocatorConf_KeepsEmptyValue(t *testing.T) {
	// An empty value is an operator's choice of DuckDB's own defaults.
	got := runAllocatorConfChild(t, append(environWithout(AllocatorConfEnv), AllocatorConfEnv+"="))
	want := []string{"false", "true", ""}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("defaulted|set|value = %q, want %q", got, want)
	}
}

func TestSetAllocatorConf_DoesNotOverride(t *testing.T) {
	// The environment already has the variable (set at start or by the
	// operator), so running the constructor's logic again changes nothing.
	before, _ := cGetenv(AllocatorConfEnv)
	if cSetAllocatorConf() {
		t.Fatal("set the variable although it was already set")
	}
	if after, _ := cGetenv(AllocatorConfEnv); after != before {
		t.Fatalf("value changed from %q to %q", before, after)
	}
}

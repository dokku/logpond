//go:build linux && cgo

package duckdb

import (
	"os"
	"os/exec"
	"strconv"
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

// mmapThresholdChildEnv makes the test binary, run as a child process,
// print whether the constructor fixed glibc's mmap threshold and
// whether a block of mmapProbeBytes is mmapped, before and after a
// 4MiB block was freed, then exit.
const mmapThresholdChildEnv = "LOGPOND_TEST_MMAP_THRESHOLD_CHILD"

// mmapProbeBytes is well above anything glibc keeps free in an arena's
// top chunk at startup, so it is mmapped whenever the threshold is
// under it.
const mmapProbeBytes = 1 << 20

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
	if os.Getenv(mmapThresholdChildEnv) == "1" {
		before, after := cProbeMmapped(mmapProbeBytes)
		os.Stdout.WriteString(strings.Join([]string{
			boolString(MmapThresholdDefaulted()), strconv.Itoa(before), strconv.Itoa(after),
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

func runMmapThresholdChild(t *testing.T, env []string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(env, mmapThresholdChildEnv+"=1")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("child: %v", err)
	}
	return strings.TrimSpace(string(out))
}

// environWithoutMalloc is the environment without either way to set
// glibc's mmap threshold.
func environWithoutMalloc() []string {
	var out []string
	for _, kv := range environWithout(MmapThresholdEnv) {
		if !strings.HasPrefix(kv, "GLIBC_TUNABLES=") {
			out = append(out, kv)
		}
	}
	return out
}

func TestDefaultMmapThreshold_MatchesConstructor(t *testing.T) {
	if got := cDefaultMmapThreshold(); got != DefaultMmapThreshold {
		t.Fatalf("constructor sets %d, DefaultMmapThreshold is %d", got, DefaultMmapThreshold)
	}
}

// Without an operator setting the threshold is fixed: a 1MiB block is
// mmapped, and still is after a 4MiB block was freed, which would have
// raised glibc's dynamic threshold.
func TestMmapThreshold_SetAtStartWhenUnset(t *testing.T) {
	for _, extra := range []string{
		"",
		"GLIBC_TUNABLES=glibc.malloc.arena_max=2",
		// The name inside another tunable's text is not a setting.
		"GLIBC_TUNABLES=glibc.malloc.arena_max=8:xglibc.malloc.mmap_threshold=5",
	} {
		env := environWithoutMalloc()
		if extra != "" {
			env = append(env, extra)
		}
		if got, want := runMmapThresholdChild(t, env), "true|1|1"; got != want {
			t.Errorf("%q: defaulted|mmapped|mmapped after 4MiB = %q, want %q", extra, got, want)
		}
	}
}

// An operator's threshold, from the environment variable or the
// tunable, is kept: at 8MiB a 1MiB block comes from an arena.
func TestMmapThreshold_KeepsOperatorValue(t *testing.T) {
	for _, kv := range []string{
		MmapThresholdEnv + "=8388608",
		"GLIBC_TUNABLES=glibc.malloc.mmap_threshold=8388608",
		"GLIBC_TUNABLES=glibc.malloc.arena_max=2:glibc.malloc.mmap_threshold=8388608",
	} {
		if got, want := runMmapThresholdChild(t, append(environWithoutMalloc(), kv)), "false|0|0"; got != want {
			t.Errorf("%s: defaulted|mmapped|mmapped after 4MiB = %q, want %q", kv, got, want)
		}
	}
}

// An empty MALLOC_MMAP_THRESHOLD_ is the operator's too, so Logpond
// leaves it to glibc. The probes record what glibc does with it, which
// the configuration guide describes: a fixed threshold of 0, so every
// block is mmapped.
func TestMmapThreshold_KeepsEmptyValue(t *testing.T) {
	if got, want := runMmapThresholdChild(t, append(environWithoutMalloc(), MmapThresholdEnv+"=")), "false|1|1"; got != want {
		t.Fatalf("defaulted|mmapped|mmapped after 4MiB = %q, want %q", got, want)
	}
}

func TestTunablesSetMmapThreshold(t *testing.T) {
	for s, want := range map[string]bool{
		"":                              false,
		"glibc.malloc.mmap_threshold=1": true,
		"glibc.malloc.arena_max=2:glibc.malloc.mmap_threshold=1":  true,
		"glibc.malloc.arena_max=2":                                false,
		"xglibc.malloc.mmap_threshold=1":                          false,
		"glibc.malloc.arena_max=8:xglibc.malloc.mmap_threshold=5": false,
		"glibc.malloc.mmap_threshold_x=1":                         false,
	} {
		if got := cTunablesSetMmapThreshold(s); got != want {
			t.Errorf("%q: %v, want %v", s, got, want)
		}
	}
}

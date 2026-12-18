//go:build linux && cgo

package duckdb

/*
#include <stdlib.h>
#include <string.h>
#ifdef __GLIBC__
#include <malloc.h>
#endif

static const char logpond_allocator_conf_env[] = "DUCKDB_JE_MALLOC_CONF";
static const char logpond_default_allocator_conf[] = "dirty_decay_ms:0,muzzy_decay_ms:0";
static int logpond_allocator_conf_defaulted = 0;

// Sets DuckDB's jemalloc options unless the environment has them.
// Returns 1 when it set them.
static int logpond_set_allocator_conf(void) {
	if (getenv(logpond_allocator_conf_env) != NULL) {
		return 0;
	}
	return setenv(logpond_allocator_conf_env, logpond_default_allocator_conf, 0) == 0;
}

static const int logpond_default_mmap_threshold = 131072;
static int logpond_mmap_threshold_defaulted = 0;

// Reports whether tunables, a GLIBC_TUNABLES value, names
// glibc.malloc.mmap_threshold: at the start or right after a ':'.
static int logpond_tunables_set_mmap_threshold(const char *tunables) {
	static const char name[] = "glibc.malloc.mmap_threshold=";
	const char *p = tunables;
	if (p == NULL) {
		return 0;
	}
	while (*p != '\0') {
		if (strncmp(p, name, sizeof(name) - 1) == 0) {
			return 1;
		}
		p = strchr(p, ':');
		if (p == NULL) {
			return 0;
		}
		p++;
	}
	return 0;
}

// Fixes glibc malloc's mmap threshold at 128KiB unless the operator set
// one (MALLOC_MMAP_THRESHOLD_ with any value, or the tunable in
// GLIBC_TUNABLES), which glibc has already applied. Returns 1 when
// mallopt set it. Does nothing outside glibc.
static int logpond_set_mmap_threshold(void) {
#ifdef __GLIBC__
	if (getenv("MALLOC_MMAP_THRESHOLD_") != NULL) {
		return 0;
	}
	if (logpond_tunables_set_mmap_threshold(getenv("GLIBC_TUNABLES"))) {
		return 0;
	}
	return mallopt(M_MMAP_THRESHOLD, logpond_default_mmap_threshold) == 1;
#else
	return 0;
#endif
}

// Runs before C++ static initializers (priority 101) and before the Go
// runtime starts, so before jemalloc reads its options. glibc has
// applied its own tunables by then, and mallopt applies to every later
// allocation in every arena.
__attribute__((constructor(101))) static void logpond_allocator_conf_init(void) {
	logpond_allocator_conf_defaulted = logpond_set_allocator_conf();
	logpond_mmap_threshold_defaulted = logpond_set_mmap_threshold();
}

static const char *logpond_getenv(const char *name) { return getenv(name); }
static int logpond_allocator_conf_was_defaulted(void) { return logpond_allocator_conf_defaulted; }
static const char *logpond_allocator_conf_default(void) { return logpond_default_allocator_conf; }
static int logpond_mmap_threshold_was_defaulted(void) { return logpond_mmap_threshold_defaulted; }
static int logpond_mmap_threshold_default(void) { return logpond_default_mmap_threshold; }

// For tests: whether glibc serves a block of n bytes with its own mmap,
// read from the chunk's IS_MMAPPED bit (the size word before the
// block). Probes n, frees a 4MiB block (which raises a dynamic
// threshold above n), and probes n again, all in one call, so out[0]
// and out[1] are the two probes. Both are -1 outside glibc.
static void logpond_probe_mmapped(size_t n, int out[2]) {
	out[0] = -1;
	out[1] = -1;
#ifdef __GLIBC__
	void *p = malloc(n);
	if (p != NULL) {
		out[0] = (((size_t *)p)[-1] & 2) != 0;
		free(p);
	}
	void *big = malloc(4u << 20);
	free(big);
	p = malloc(n);
	if (p != NULL) {
		out[1] = (((size_t *)p)[-1] & 2) != 0;
		free(p);
	}
#endif
}
*/
import "C"

import "unsafe"

// AllocatorConfDefaulted reports whether Logpond set AllocatorConfEnv
// at startup, as opposed to finding it already set.
func AllocatorConfDefaulted() bool { return C.logpond_allocator_conf_was_defaulted() == 1 }

// MmapThresholdDefaulted reports whether Logpond fixed glibc's mmap
// threshold at DefaultMmapThreshold at startup: false when the operator
// set one, outside glibc, or when mallopt refused.
func MmapThresholdDefaulted() bool { return C.logpond_mmap_threshold_was_defaulted() == 1 }

// cDefaultAllocatorConf is the value the C constructor sets.
func cDefaultAllocatorConf() string { return C.GoString(C.logpond_allocator_conf_default()) }

// cDefaultMmapThreshold is the threshold the C constructor sets.
func cDefaultMmapThreshold() int { return int(C.logpond_mmap_threshold_default()) }

// cSetAllocatorConf runs the constructor's logic again (for tests).
func cSetAllocatorConf() bool { return C.logpond_set_allocator_conf() == 1 }

// cTunablesSetMmapThreshold runs the constructor's GLIBC_TUNABLES check
// on s (for tests).
func cTunablesSetMmapThreshold(s string) bool {
	cs := C.CString(s)
	defer C.free(unsafe.Pointer(cs))
	return C.logpond_tunables_set_mmap_threshold(cs) == 1
}

// cProbeMmapped reports, for a block of n bytes, whether glibc mmapped
// it, before and after a 4MiB block was freed (-1 outside glibc).
func cProbeMmapped(n int) (before, after int) {
	var out [2]C.int
	C.logpond_probe_mmapped(C.size_t(n), &out[0])
	return int(out[0]), int(out[1])
}

// cGetenv reads the C environment, which jemalloc reads; Go's os.Getenv
// keeps its own copy taken at startup.
func cGetenv(name string) (string, bool) {
	cs := C.CString(name)
	defer C.free(unsafe.Pointer(cs))
	v := C.logpond_getenv(cs)
	if v == nil {
		return "", false
	}
	return C.GoString(v), true
}

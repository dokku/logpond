//go:build linux

package duckdb

/*
#include <stdlib.h>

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

// Runs before C++ static initializers (priority 101) and before the Go
// runtime starts, so before jemalloc reads its options.
__attribute__((constructor(101))) static void logpond_allocator_conf_init(void) {
	logpond_allocator_conf_defaulted = logpond_set_allocator_conf();
}

static const char *logpond_getenv(const char *name) { return getenv(name); }
static int logpond_allocator_conf_was_defaulted(void) { return logpond_allocator_conf_defaulted; }
static const char *logpond_allocator_conf_default(void) { return logpond_default_allocator_conf; }
*/
import "C"

import "unsafe"

// AllocatorConfDefaulted reports whether Logpond set AllocatorConfEnv
// at startup, as opposed to finding it already set.
func AllocatorConfDefaulted() bool { return C.logpond_allocator_conf_was_defaulted() == 1 }

// cDefaultAllocatorConf is the value the C constructor sets.
func cDefaultAllocatorConf() string { return C.GoString(C.logpond_allocator_conf_default()) }

// cSetAllocatorConf runs the constructor's logic again (for tests).
func cSetAllocatorConf() bool { return C.logpond_set_allocator_conf() == 1 }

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

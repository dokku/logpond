//go:build soaksample && linux

package main

/*
#define _GNU_SOURCE
#include <malloc.h>
#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <stdint.h>

int duckdb_je_mallctl(const char *name, void *oldp, size_t *oldlenp, void *newp, size_t newlen);

static void logpond_mallinfo(size_t out[6]) {
	struct mallinfo2 mi = mallinfo2();
	out[0] = mi.arena;
	out[1] = mi.hblkhd;
	out[2] = mi.uordblks;
	out[3] = mi.fordblks;
	out[4] = mi.keepcost;
	out[5] = mi.hblks;
}

// malloc_info's XML in a malloc'd buffer the caller frees.
static char *logpond_malloc_info(size_t *len) {
	char *buf = NULL;
	FILE *f = open_memstream(&buf, len);
	if (f == NULL) return NULL;
	malloc_info(0, f);
	fclose(f);
	return buf;
}

static int logpond_trim(void) { return malloc_trim(0); }

static int logpond_je(const char *name, size_t *v) {
	uint64_t epoch = 1;
	size_t sz = sizeof(epoch);
	duckdb_je_mallctl("epoch", &epoch, &sz, &epoch, sz);
	sz = sizeof(size_t);
	return duckdb_je_mallctl(name, v, &sz, NULL, 0);
}
*/
import "C"

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"unsafe"
)

var (
	reHeap   = regexp.MustCompile(`<heap nr="\d+">`)
	reSysCur = regexp.MustCompile(`<system type="current" size="(\d+)"/>`)
	reTotal  = regexp.MustCompile(`<total type="(fast|rest|mmap)" count="\d+" size="(\d+)"/>`)
)

// soakAllocFields gives glibc malloc's and DuckDB's jemalloc's figures
// for the soak sample line (#362).
func soakAllocFields() []any {
	var mi [6]C.size_t
	C.logpond_mallinfo(&mi[0])
	out := []any{
		"glibc_arena", uint64(mi[0]), "glibc_mmap", uint64(mi[1]), "glibc_inuse", uint64(mi[2]),
		"glibc_free", uint64(mi[3]), "glibc_keepcost", uint64(mi[4]), "glibc_mmap_blocks", uint64(mi[5]),
	}
	var n C.size_t
	if buf := C.logpond_malloc_info(&n); buf != nil {
		xml := C.GoStringN(buf, C.int(n))
		C.free(unsafe.Pointer(buf))
		out = append(out, "glibc_heaps", len(reHeap.FindAllString(xml, -1)))
		// Each heap's own "current" size, in MiB, in heap order.
		var per []string
		for _, h := range strings.Split(xml, "<heap nr=")[1:] {
			if m := reSysCur.FindStringSubmatch(h); m != nil {
				v, _ := strconv.ParseUint(m[1], 10, 64)
				per = append(per, strconv.FormatUint(v>>20, 10))
			}
		}
		out = append(out, "glibc_heap_mib", strings.Join(per, ","))
		// The last "current" system size is the total over all arenas.
		if m := reSysCur.FindAllStringSubmatch(xml, -1); len(m) > 0 {
			v, _ := strconv.ParseUint(m[len(m)-1][1], 10, 64)
			out = append(out, "glibc_system", v)
		}
		// The last fast/rest totals are over all arenas: free bytes in bins.
		tot := map[string]uint64{}
		for _, m := range reTotal.FindAllStringSubmatch(xml, -1) {
			v, _ := strconv.ParseUint(m[2], 10, 64)
			tot[m[1]] = v
		}
		out = append(out, "glibc_free_fast", tot["fast"], "glibc_free_rest", tot["rest"])
	}
	for _, k := range []string{"stats.allocated", "stats.active", "stats.resident", "stats.metadata", "stats.mapped", "stats.retained"} {
		var v C.size_t
		cs := C.CString(k)
		rc := C.logpond_je(cs, &v)
		C.free(unsafe.Pointer(cs))
		if rc == 0 {
			out = append(out, "je_"+strings.TrimPrefix(k, "stats."), uint64(v))
		}
	}
	out = append(out, smapsRollup()...)
	return out
}

// soakTrimIfAsked runs malloc_trim(0) when the file LOGPOND_SOAK_TRIM_FILE
// names exists (and removes it), or on every call when
// LOGPOND_SOAK_TRIM_EVERY_SAMPLE=1, and reports RSS before and after.
func soakTrimIfAsked() []any {
	f := os.Getenv("LOGPOND_SOAK_TRIM_FILE")
	every := os.Getenv("LOGPOND_SOAK_TRIM_EVERY_SAMPLE") == "1"
	if !every {
		if f == "" {
			return nil
		}
		if _, err := os.Stat(f); err != nil {
			return nil
		}
		_ = os.Remove(f)
	}
	before := procStatus()["RssAnon"]
	C.logpond_trim()
	after := procStatus()["RssAnon"]
	return []any{"trim_anon_before_kib", before, "trim_anon_after_kib", after}
}

func smapsRollup() []any {
	b, err := os.ReadFile("/proc/self/smaps_rollup")
	if err != nil {
		return nil
	}
	var out []any
	for _, line := range strings.Split(string(b), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch k {
		case "Anonymous", "AnonHugePages", "Private_Dirty", "Shared_Clean", "Private_Clean":
			if fs := strings.Fields(v); len(fs) > 0 {
				n, _ := strconv.ParseInt(fs[0], 10, 64)
				out = append(out, "smaps_"+strings.ToLower(k)+"_kib", n)
			}
		}
	}
	return out
}

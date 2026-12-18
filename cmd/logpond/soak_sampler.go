//go:build soaksample

package main

import (
	"bufio"
	"context"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/segments"
)

// startSoakSampler logs a "soak sample" line every LOGPOND_SOAK_SAMPLE
// (default 30s) with the process's resident memory, the open active
// segments' duckdb_memory() and Go's memory stats, so a soak can tell
// which part of RSS each component holds. It also logs DuckDB's version
// and memory-related settings once ("soak settings"), and, when
// LOGPOND_SOAK_SQL and LOGPOND_SOAK_SQL_EVERY are set, runs that
// statement on every open active segment at that interval. Built only
// with -tags soaksample; see docs/soak-test.md.
func startSoakSampler(ctx context.Context, mgr *segments.Manager, logger *slog.Logger) {
	every := 30 * time.Second
	if d, err := time.ParseDuration(os.Getenv("LOGPOND_SOAK_SAMPLE")); err == nil && d > 0 {
		every = d
	}
	// LOGPOND_SOAK_RUNTIME=1 adds a "soak runtime" line per sample with
	// Go's scheduling latency and GC figures for the interval (#228).
	var rt *soakRuntime
	if os.Getenv("LOGPOND_SOAK_RUNTIME") == "1" {
		rt = newSoakRuntime()
		rt.sample()
	}
	logger.Info("soak sampler on", "every", every.String(), "gomaxprocs", runtime.GOMAXPROCS(0), "num_cpu", runtime.NumCPU(), "runtime_metrics", rt != nil)
	stmt := os.Getenv("LOGPOND_SOAK_SQL")
	stmtEvery, _ := time.ParseDuration(os.Getenv("LOGPOND_SOAK_SQL_EVERY"))
	if stmt != "" && stmtEvery > 0 {
		logger.Info("soak sql on", "sql", stmt, "every", stmtEvery.String())
		go func() {
			t := time.NewTicker(stmtEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
				if err := mgr.ExecActive(ctx, stmt); err != nil {
					logger.Warn("soak sql failed", "err", err)
				}
			}
		}()
	}
	go func() {
		described := false
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			if !described {
				if set := mgr.QueryActiveStrings(ctx, soakSettingsQuery); len(set) > 0 {
					described = true
					logger.Info("soak settings", "version", mgr.QueryActiveStrings(ctx, "SELECT version()"), "settings", set)
				}
			}
			st := procStatus()
			resetPeakRSS()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			duck, tags := mgr.MemorySample(ctx)
			fields := []any{
				"rss_kib", st["VmRSS"], "rss_hwm_kib", st["VmHWM"], "rss_anon_kib", st["RssAnon"], "rss_file_kib", st["RssFile"], "threads", st["Threads"],
				"duckdb_active_bytes", duck, "duckdb_tags", tags,
				"go_heap_inuse", ms.HeapInuse, "go_sys", ms.Sys, "go_heap_released", ms.HeapReleased}
			fields = append(fields, soakAllocFields()...)
			fields = append(fields, soakTrimIfAsked()...)
			logger.Info("soak sample", fields...)
			if rt != nil {
				logger.Info("soak runtime", rt.sample()...)
			}
		}
	}()
}

// soakSettingsQuery lists DuckDB's memory, thread, checkpoint, WAL,
// buffer and allocator settings as "name=value" strings.
const soakSettingsQuery = `SELECT name || '=' || value FROM duckdb_settings()
WHERE name ILIKE '%alloc%' OR name ILIKE '%checkpoint%' OR name ILIKE '%thread%'
   OR name ILIKE '%memory%' OR name ILIKE '%wal%' OR name ILIKE '%buffer%' OR name ILIKE '%block%'
ORDER BY name`

// resetPeakRSS resets the kernel's resident-memory high-water mark
// (VmHWM) so the next sample's rss_hwm_kib is the peak since this one,
// catching spikes shorter than the sample interval (Linux only; a no-op
// elsewhere).
func resetPeakRSS() {
	_ = os.WriteFile("/proc/self/clear_refs", []byte("5"), 0)
}

// procStatus reads the numeric fields of /proc/self/status (Linux only;
// empty elsewhere, so the RSS fields log as 0).
func procStatus() map[string]int64 {
	out := map[string]int64{}
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return out
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		fields := strings.Fields(v)
		if len(fields) == 0 {
			continue
		}
		if n, err := strconv.ParseInt(fields[0], 10, 64); err == nil {
			out[k] = n
		}
	}
	return out
}

package main

import (
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
)

// goMemFromEnv reads how GOMEMLIMIT is set: the environment only tells
// unset, off and set apart, and the bytes are what the Go runtime
// applied.
func goMemFromEnv() limits.GoMem {
	return goMemFrom(os.Getenv("GOMEMLIMIT"), debug.SetMemoryLimit(-1))
}

func goMemFrom(env string, applied int64) limits.GoMem {
	env = strings.TrimSpace(env)
	switch {
	case env == "":
		return limits.GoMem{Mode: limits.GoMemUnset}
	case env == "off" || applied == math.MaxInt64:
		return limits.GoMem{Mode: limits.GoMemOff, Bytes: applied}
	default:
		return limits.GoMem{Mode: limits.GoMemExplicit, Bytes: applied}
	}
}

// deriveLimits derives the internal limits for cfg's expected load on
// host (#192).
func deriveLimits(cfg *config.Config, gm limits.GoMem, host limits.Host) (limits.Result, error) {
	load, o, err := limits.FromConfig(cfg)
	if err != nil {
		return limits.Result{}, err
	}
	return limits.Derive(load, o, gm, host, limits.PRD86), nil
}

// runtimeLimits is what run() builds from the derived limits.
type runtimeLimits struct {
	limits   limits.Result
	buffer   *ingest.Buffer
	inflight *ingest.InflightLimiter
	// watchdogLimit is the GOMEMLIMIT the memory watchdog watches; 0
	// with GOMEMLIMIT=off.
	watchdogLimit int64
}

// buildRuntime derives the limits, sets the derived GOMEMLIMIT through
// setMemoryLimit (debug.SetMemoryLimit in run) when the environment
// does not set one, and builds the ring buffer and in-flight limiter.
func buildRuntime(cfg *config.Config, gm limits.GoMem, host limits.Host, setMemoryLimit func(int64) int64) (runtimeLimits, error) {
	lim, err := deriveLimits(cfg, gm, host)
	if err != nil {
		return runtimeLimits{}, fmt.Errorf("deriving limits: %w", err)
	}
	if lim.GoMem.Mode == limits.GoMemUnset && lim.GoMemory.Bytes > 0 {
		setMemoryLimit(lim.GoMemory.Bytes)
	}
	return runtimeLimits{
		limits:        lim,
		buffer:        ingest.NewBuffer(lim.RingBuffer.Bytes),
		inflight:      ingest.NewInflightLimiter(lim.Inflight.Bytes),
		watchdogLimit: lim.GoMemory.Bytes,
	}, nil
}

// logLimits logs the limits in effect, then the info lines and the
// warnings.
func logLimits(logger *slog.Logger, r limits.Result) {
	fb := flushBatch(r)
	logger.Info("limits",
		"event_size", limits.FormatEventSize(r.Load.EventSize),
		"events_per_second", r.Load.Rate,
		"host_memory_bytes", r.Host.MemoryBytes,
		"host_cpus", r.Host.CPUs,
		"active_row_group_rows", r.RowGroupRows,
		"duckdb_open", r.OpenLimit,
		"duckdb_seal", r.SealLimit,
		"ring_buffer_bytes", r.RingBuffer.Bytes,
		"ingest_requests_bytes", r.Inflight.Bytes,
		"checkpoint_bytes", r.Checkpoint.Bytes,
		"checkpoint_during_seal_bytes", r.SealCheckpoint.Bytes,
		"sealed_reads", r.SealedReadLimit,
		"seal_threads", fmt.Sprintf("%d (%s)", r.SealThreads, r.SealThreadsSource),
		"flush_batch_events", fb.Events,
		"flush_batch_bytes", fb.Bytes,
		"go_memory", goMemoryAttr(r.GoMemory),
		"short", r.Short,
	)
	for _, s := range r.Infos {
		logger.Info(s)
	}
	for _, s := range r.Warnings {
		logger.Warn(s)
	}
}

func goMemoryAttr(l limits.Limit) string {
	if l.Bytes <= 0 {
		return "off"
	}
	return fmt.Sprintf("%d (%s)", l.Bytes, l.Source)
}

// sealedReadOptions is the executor's sealed-read pool (#173): L_read,
// the host's CPUs as a statement's thread cap, the spill folder under
// the data directory, and spill only while the disk has room for
// S_spill above the reserve.
func sealedReadOptions(cfg *config.Config, r limits.Result, disk *diskspace.Monitor, m *metrics.Metrics) query.SealedReadOptions {
	cpus := int(math.Ceil(r.Host.CPUs))
	if cpus <= 0 {
		cpus = runtime.NumCPU()
	}
	o := query.SealedReadOptions{
		Limit:      r.SealedReads.Bytes,
		EventSize:  r.Load.EventSize,
		MaxThreads: cpus,
		Floor:      limits.SealedReadFloor,
		TempDir:    filepath.Join(cfg.DataDir, "query-tmp"),
		SpillBytes: diskspace.QuerySpillBytes,
		Observer:   metrics.SealedReadObserver{M: m},
	}
	if disk != nil {
		o.SpillAllowed = func() bool {
			s := disk.Last()
			// The reserve already holds the spill (S_spill), so spilling
			// up to it leaves the rest of the reserve free (#173 review).
			return s.Total == 0 || s.Free >= s.Reserve
		}
	}
	return o
}

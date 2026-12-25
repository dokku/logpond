// Package limits derives Logpond's internal limits from the expected
// event size and rate (PRD §8.6.3, #192): the active row group, the
// DuckDB limits of open and sealing segments, the ring buffer, the
// in-flight ingest limit, the checkpoint thresholds and GOMEMLIMIT. An
// explicit setting overrides any one of them. The host cap keeps the
// model's worst case under the memory the host has, and the warnings
// name what an expected load needs when it does not fit.
//
// The package does no I/O apart from host detection (host*.go), so the
// formulas are tested without DuckDB.
package limits

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/config"
)

// Byte units. DuckDB reads MB as 10^6 (PRD §8.6.1); Logpond's own
// limits are in MiB.
const (
	kib = int64(1) << 10
	mi  = int64(1) << 20
	gi  = int64(1) << 30
	mb  = int64(1_000_000)
)

// Floors and constants of §8.6.3's formulas. At 1KB and 1,000/s every
// formula gives its floor, the value before #192, except the checkpoint
// threshold: #193 raised its floor from 16MiB to CheckpointFloorBytes.
const (
	// MaxDerivedRowGroupRows is the largest derived row group (DuckDB
	// accepts up to config.MaxRowGroupRows for an explicit one).
	MaxDerivedRowGroupRows = 16384    // duckdb.ActiveRowGroupSize
	MinRowGroupRows        = 2048     // DuckDB's vector size
	RowGroupTargetBytes    = 32 * mi  // raw and message per row group
	MinOpenLimitBytes      = 128 * mb // "128MB"
	MinSealLimitBytes      = 64 * mb  // "64MB"
	MinRingBufferBytes     = 50 * mi  // "50MB" through ParseSize
	MinInflightBytes       = 32 * mi  // "32MB" through ParseSize
	MinCheckpointBytes     = 16 * mi  // duckdb.DefaultCheckpointBytes, under a small open limit
	CheckpointFloorBytes   = 64 * mb  // half the 128MB open limit (#193's sweep)
	MinSealCheckpoint      = 32 * mi  // the #161 hold, "32MB"
	MinGoMemoryBytes       = 240 * mi // GOMEMLIMIT=240MiB
	goFixedBytes           = 30 * mi  // GOMEMLIMIT's fixed term
	ringSeconds            = 10       // seconds of ingest the ring buffer holds
	ringEventFactor        = 2        // ingest.EventSize counts a line about twice
	sealVectorBytes        = 32768    // eight 2,048-row vectors of raw and message
	checkpointSeconds      = 16       // C is 16 × B MB: 16 seconds of one body, 8 of both
	modelMaxEventSize      = 32 * kib // the model's largest size
	modelMaxRate           = 10_000   // the model's highest rate
	goMemoryShareString    = "90%"
)

// Load is the expected event size (bytes) and rate (events a second).
type Load struct {
	EventSize int64
	Rate      int64
}

// GoMemMode says where GOMEMLIMIT comes from.
type GoMemMode int

const (
	// GoMemUnset: the environment does not set GOMEMLIMIT, so Logpond
	// derives it and sets it.
	GoMemUnset GoMemMode = iota
	// GoMemExplicit: the environment sets a limit; Bytes is the value
	// the Go runtime applied.
	GoMemExplicit
	// GoMemOff: GOMEMLIMIT=off (or a limit too large to matter); Go
	// has no limit and the watchdog is off.
	GoMemOff
)

// GoMem is GOMEMLIMIT as the process found it.
type GoMem struct {
	Mode  GoMemMode
	Bytes int64
}

// Overrides are the explicit limits from the config. Empty strings and
// zeros mean "derive".
type Overrides struct {
	OpenLimit       string // memory_limits.duckdb, as written
	SealLimit       string // memory_limits.seal, as written
	SealedReadLimit string // memory_limits.sealed_reads, as written (#173)
	RingBuffer      int64  // memory_limits.ring_buffer
	Inflight        int64  // memory_limits.ingest_requests
	Checkpoint      int64  // storage.checkpoint_threshold
	SealCheckpoint  int64  // storage.seal_checkpoint_threshold
	RowGroupRows    int    // storage.active_row_group_rows
	SealThreads     int    // duckdb.seal_threads (#141)
	// SegmentWindow is segment_window, read at startup only; 0 is
	// DefaultWindow. N grows with a window's bytes (§8.6.2, #205).
	SegmentWindow time.Duration
}

// Host is the memory and CPUs available to the process. Zero means
// unknown.
type Host struct {
	MemoryBytes int64
	CPUs        float64
}

// Source says where a limit's value came from.
type Source string

const (
	Derived  Source = "derived"
	Explicit Source = "explicit"
	// Capped: derived, then lowered to fit the host's memory or an
	// explicit GOMEMLIMIT, or (GOMEMLIMIT) capped at 90% of the host.
	Capped Source = "capped"
)

// Limit is one limit's value and source.
type Limit struct {
	Bytes  int64
	Source Source
}

// Short names what an expected load lacks on this host.
const (
	ShortCPU         = "cpu"          // more CPUs than the host has
	ShortWriter      = "writer"       // the rate over the flusher's capacity (#200)
	ShortMemory      = "memory"       // the floors and DuckDB limits don't fit
	ShortGoMemory    = "go_memory"    // explicit GOMEMLIMIT below the load or over 90%
	ShortWatchdogOff = "watchdog_off" // GOMEMLIMIT=off
)

// Lowering records a limit the cap lowered.
type Lowering struct {
	Name     string // config key
	From, To int64
}

// Result is every derived limit, with the model's view of the host.
type Result struct {
	Load      Load
	Overrides Overrides
	GoMem     GoMem
	Host      Host
	Terms     FitTerms

	RowGroupRows   int
	RowGroupSource Source
	// OpenLimit and SealLimit are the strings handed to DuckDB; their
	// Bytes are as DuckDB reads them.
	OpenLimit string
	Open      Limit
	// OpenRowsBytes is the open limit without its reader-thread term
	// (#217): what the checkpoint thresholds and the disk reserve's
	// spill bound follow. An explicit open limit is used as is.
	OpenRowsBytes int64
	SealLimit     string
	Seal          Limit
	// SealedReadLimit and SealedReads are L_read, the memory every read
	// of sealed segments shares (#173).
	SealedReadLimit string
	SealedReads     Limit
	RingBuffer      Limit
	Inflight        Limit
	Checkpoint      Limit
	SealCheckpoint  Limit
	// GoMemory is the GOMEMLIMIT in effect; Bytes is 0 with GoMemOff.
	GoMemory Limit
	// SealThreads is t_s (#141): the threads every seal's final copy
	// runs on, duckdb.seal_threads clamped, or derived (#322).
	SealThreads       int
	SealThreadsSource Source
	// SealSliceBytes is the event text a seal slice holds when its copy
	// runs on derived threads (#322); 0 keeps the 8MB slices.
	SealSliceBytes int64

	// WorstMiB is the model's worst case with the limits in effect, and
	// Needs what the load needs (uncapped limits).
	WorstMiB float64
	Needs    Needs
	// FlushCapacity is the events a second above which the flusher is
	// busy more than FlushDutyLimit of the time at the expected event
	// size on this host's CPUs (§8.6.2; the check is §8.6.4's, #200).
	FlushCapacity float64
	Short         []string
	Lowered       []Lowering
	// Warnings are logged at WARN at startup and returned by a reload;
	// Infos at INFO.
	Warnings []string
	Infos    []string

	goBelowNeed int64 // what Go would hold, when over an explicit GOMEMLIMIT
	goFloorsFit bool  // the lowered buffers fit inside it
	goOverShare bool  // an explicit GOMEMLIMIT over 90% of the host
}

// FromConfig reads the expected load and the overrides from a
// validated config.
func FromConfig(cfg *config.Config) (Load, Overrides, error) {
	size, err := config.ParseSize(cfg.ExpectedLoad.EventSize)
	if err != nil {
		return Load{}, Overrides{}, fmt.Errorf("expected_load.event_size: %w", err)
	}
	load := Load{EventSize: size, Rate: cfg.ExpectedLoad.EventsPerSecond}
	var o Overrides
	o.OpenLimit, err = duckDBOverride(cfg.MemoryLimits.DuckDB, "memory_limits.duckdb")
	if err != nil {
		return load, o, err
	}
	o.SealLimit, err = duckDBOverride(cfg.MemoryLimits.Seal, "memory_limits.seal")
	if err != nil {
		return load, o, err
	}
	o.SealedReadLimit, err = duckDBOverride(cfg.MemoryLimits.SealedReads, "memory_limits.sealed_reads")
	if err != nil {
		return load, o, err
	}
	for _, f := range []struct {
		name  string
		value string
		dst   *int64
	}{
		{"memory_limits.ring_buffer", cfg.MemoryLimits.RingBuffer, &o.RingBuffer},
		{"memory_limits.ingest_requests", cfg.MemoryLimits.IngestRequests, &o.Inflight},
		{"storage.checkpoint_threshold", cfg.Storage.CheckpointThreshold, &o.Checkpoint},
		{"storage.seal_checkpoint_threshold", cfg.Storage.SealCheckpointThreshold, &o.SealCheckpoint},
	} {
		n, err := config.ParseSize(f.value)
		if err != nil {
			return load, o, fmt.Errorf("%s: %w", f.name, err)
		}
		*f.dst = n
	}
	if cfg.SegmentWindow != "" {
		o.SegmentWindow, err = config.ParseDuration(cfg.SegmentWindow)
		if err != nil {
			return load, o, fmt.Errorf("segment_window: %w", err)
		}
	}
	o.RowGroupRows = cfg.Storage.ActiveRowGroupRows
	o.SealThreads = cfg.DuckDB.SealThreads
	return load, o, nil
}

// duckDBOverride returns the DuckDB size as written, or "" when it is
// empty or zero (derive).
func duckDBOverride(s, name string) (string, error) {
	n, err := config.ParseDuckDBSize(s)
	if err != nil {
		return "", fmt.Errorf("%s: %w", name, err)
	}
	if n <= 0 {
		return "", nil
	}
	return strings.TrimSpace(s), nil
}

// RowGroupRows is §8.6.3's row group for events of size bytes:
// clamp(floor2048(32MiB / (2 × S)), 2,048, 16,384).
func RowGroupRows(size int64) int {
	rows := RowGroupTargetBytes / (2 * size)
	rows -= rows % MinRowGroupRows
	return int(min(max(rows, MinRowGroupRows), MaxDerivedRowGroupRows))
}

// goFormula is §8.6.3's GOMEMLIMIT before the host cap:
// max(240MiB, 30MiB + 2 × ring + 3 × in-flight).
func goFormula(ring, inflight int64) int64 {
	return max(MinGoMemoryBytes, goNeed(ring, inflight))
}

// goNeed is what Go holds with a full ring buffer and in-flight limit.
func goNeed(ring, inflight int64) int64 {
	return goFixedBytes + 2*ring + 3*inflight
}

// Derive computes every limit for load, applying the overrides and,
// when the host's memory is known, the host cap. terms are the model's
// fit terms (PRD86 in production).
func Derive(load Load, o Overrides, gm GoMem, host Host, terms FitTerms) Result {
	s, rate := load.EventSize, load.Rate
	r := Result{Load: load, Overrides: o, GoMem: gm, Host: host, Terms: terms}

	// Row group, then the DuckDB limits that depend on it.
	r.RowGroupRows, r.RowGroupSource = RowGroupRows(s), Derived
	if o.RowGroupRows > 0 {
		r.RowGroupRows, r.RowGroupSource = o.RowGroupRows, Explicit
	}
	// ckptBase is the open limit the checkpoint thresholds and the disk
	// reserve follow: the derived one before the reader floor (#217),
	// which adds room for a reader thread and not for rows waiting for a
	// checkpoint.
	var ckptBase int64
	if o.OpenLimit != "" {
		n, _ := config.ParseDuckDBSize(o.OpenLimit)
		r.OpenLimit, r.Open = o.OpenLimit, Limit{n, Explicit}
		ckptBase = n
	} else {
		ckptBase = max(MinOpenLimitBytes, 2*int64(r.RowGroupRows)*2*s)
		n := max(ckptBase, ReaderThreadBytes(s))
		r.OpenLimit, r.Open = FormatDuckDB(n), Limit{n, Derived}
	}
	if o.SealLimit != "" {
		n, _ := config.ParseDuckDBSize(o.SealLimit)
		r.SealLimit, r.Seal = o.SealLimit, Limit{n, Explicit}
	} else {
		n := max(min(MinSealLimitBytes, r.Open.Bytes), sealVectorBytes*s)
		r.SealLimit, r.Seal = FormatDuckDB(n), Limit{n, Derived}
	}

	r.OpenRowsBytes = ckptBase

	// The sealed-read pool (#173): never lowered by the cap.
	if o.SealedReadLimit != "" {
		n, _ := config.ParseDuckDBSize(o.SealedReadLimit)
		r.SealedReadLimit, r.SealedReads = o.SealedReadLimit, Limit{n, Explicit}
	} else {
		n := DeriveSealedReads(s)
		r.SealedReadLimit, r.SealedReads = FormatDuckDB(n), Limit{n, Derived}
	}

	// Checkpoint thresholds.
	if o.Checkpoint > 0 {
		r.Checkpoint = Limit{o.Checkpoint, Explicit}
	} else {
		n := min(max(checkpointSeconds*s*rate, CheckpointFloorBytes), max(MinCheckpointBytes, ckptBase/2))
		r.Checkpoint = Limit{n, Derived}
	}
	if o.SealCheckpoint > 0 {
		r.SealCheckpoint = Limit{o.SealCheckpoint, Explicit}
	} else {
		n := min(2*r.Checkpoint.Bytes, max(MinSealCheckpoint, min(ckptBase, r.Seal.Bytes)/2))
		r.SealCheckpoint = Limit{n, Derived}
	}

	// Ring buffer and in-flight, before any cap.
	r.RingBuffer = Limit{max(MinRingBufferBytes, ringSeconds*ringEventFactor*s*rate), Derived}
	if o.RingBuffer > 0 {
		r.RingBuffer = Limit{o.RingBuffer, Explicit}
	}
	r.Inflight = Limit{max(MinInflightBytes, s*rate), Derived}
	if o.Inflight > 0 {
		r.Inflight = Limit{o.Inflight, Explicit}
	}
	uncappedRing, uncappedInflight := r.RingBuffer.Bytes, r.Inflight.Bytes

	// The uncapped worst case decides what the load needs, with the
	// GOMEMLIMIT the load needs whatever the environment sets.
	uncappedGo := float64(goFormula(uncappedRing, uncappedInflight))
	r.Needs = terms.needs(load, terms.WorstMiB(load, o.SegmentWindow, r.Open.Bytes, r.Seal.Bytes, r.SealedReads.Bytes, uncappedGo/float64(mi)))

	r.capMemory(terms)
	r.checkCPU(terms)
	r.deriveSealThreads()
	r.compose()
	return r
}

// capMemory applies the host cap and the GOMEMLIMIT rules (PRD §8.6.3).
func (r *Result) capMemory(terms FitTerms) {
	load := r.Load
	fixed := terms.N(load, r.Overrides.SegmentWindow) + mib(r.Open.Bytes) + terms.SealFactor*mib(r.Seal.Bytes) + mib(r.SealedReads.Bytes)
	avail := mib(r.Host.MemoryBytes)

	switch r.GoMem.Mode {
	case GoMemExplicit:
		// The ring buffer and in-flight limits must fit inside the
		// operator's GOMEMLIMIT (#192).
		g := r.GoMem.Bytes
		r.GoMemory = Limit{g, Explicit}
		if need := goNeed(r.RingBuffer.Bytes, r.Inflight.Bytes); need > g {
			fits := r.lowerToFit(g)
			r.Short = append(r.Short, ShortGoMemory)
			r.goBelowNeed = need
			r.goFloorsFit = fits
		}
		r.WorstMiB = fixed + mib(g)
		if r.Host.MemoryBytes > 0 {
			if Headroom*r.WorstMiB > avail {
				r.Short = append(r.Short, ShortMemory)
			}
			if float64(g) > GoMemoryShare*float64(r.Host.MemoryBytes) {
				if !hasShort(r.Short, ShortGoMemory) {
					r.Short = append(r.Short, ShortGoMemory)
				}
				r.goOverShare = true
			}
		}
		return
	case GoMemOff:
		r.Short = append(r.Short, ShortWatchdogOff)
	}

	// GOMEMLIMIT derived (unset), or an estimate of Go's use (off).
	if r.Host.MemoryBytes > 0 {
		budget := avail / Headroom
		goBudget := budget - fixed // MiB left for Go
		if fixed+mib(goFormula(r.RingBuffer.Bytes, r.Inflight.Bytes)) > budget {
			target := int64(0) // lower to the floors: even 240MiB doesn't fit
			if goBudget >= mib(MinGoMemoryBytes) {
				target = int64(goBudget * float64(mi))
			}
			if !r.lowerToFit(target) || target == 0 {
				r.Short = append(r.Short, ShortMemory)
			}
		}
	}
	g := goFormula(r.RingBuffer.Bytes, r.Inflight.Bytes)
	r.WorstMiB = fixed + mib(g)
	if r.GoMem.Mode == GoMemOff {
		r.GoMemory = Limit{0, Explicit}
		return
	}
	src := Derived
	if len(r.Lowered) > 0 {
		src = Capped
	}
	if r.Host.MemoryBytes > 0 {
		if share := int64(GoMemoryShare * float64(r.Host.MemoryBytes)); g > share {
			g, src = share, Capped
		}
	}
	r.GoMemory = Limit{g, src}
}

// lowerToFit lowers the derived ring buffer toward its floor, then the
// derived in-flight limit toward its floor, until 30MiB + 2 × ring +
// 3 × in-flight is at most target, and reports whether it fits.
func (r *Result) lowerToFit(target int64) bool {
	excess := goNeed(r.RingBuffer.Bytes, r.Inflight.Bytes) - target
	lower := func(l *Limit, name string, floor, weight int64) {
		if excess <= 0 || l.Source == Explicit || l.Bytes <= floor {
			return
		}
		d := min(l.Bytes-floor, (excess+weight-1)/weight)
		r.Lowered = append(r.Lowered, Lowering{Name: name, From: l.Bytes, To: l.Bytes - d})
		l.Bytes -= d
		l.Source = Capped
		excess -= weight * d
	}
	lower(&r.RingBuffer, "memory_limits.ring_buffer", MinRingBufferBytes, 2)
	lower(&r.Inflight, "memory_limits.ingest_requests", MinInflightBytes, 3)
	return excess <= 0
}

// checkCPU applies the CPU and writer checks (PRD §8.6.4, #200).
func (r *Result) checkCPU(terms FitTerms) {
	if r.Host.CPUs > 0 && terms.NeedCPUs(r.Load) > r.Host.CPUs {
		r.Short = append(r.Short, ShortCPU)
	}
	r.FlushCapacity = terms.FlushCapacity(r.Load.EventSize, r.Host.CPUs)
	if float64(r.Load.Rate) > r.FlushCapacity {
		r.Short = append(r.Short, ShortWriter)
	}
}

// roundRate rounds an events-a-second figure to the hundred, or to
// the event under 100, and at least 1.
func roundRate(v float64) int64 {
	if v >= 100 {
		return int64(math.Round(v/100) * 100)
	}
	return max(int64(math.Round(v)), 1)
}

func hasShort(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// doesNotFit reports whether the load needs more CPU or memory than
// the host has, or more than the flusher stores.
func (r *Result) doesNotFit() bool {
	return hasShort(r.Short, ShortCPU) || hasShort(r.Short, ShortWriter) || hasShort(r.Short, ShortMemory)
}

// compose writes the warnings and info lines.
func (r *Result) compose() {
	load := r.Load
	if load.EventSize > modelMaxEventSize || load.Rate > modelMaxRate {
		r.Warnings = append(r.Warnings, fmt.Sprintf(
			"expected_load of %s events at %s/s is outside the model's range (up to 32KB and 10,000/s); the derived limits are extrapolated past PRD §8.6",
			FormatEventSize(load.EventSize), FormatCount(load.Rate)))
	}

	if r.doesNotFit() {
		var b strings.Builder
		fmt.Fprintf(&b, "expected load does not fit this host: %s events at %s/s need about %s, %s of memory and %sGB of disk for a day of sealed segments (PRD §8.6); this host has %s and %s.",
			FormatEventSize(load.EventSize), FormatCount(load.Rate),
			formatCPUs(r.Needs.CPUs), FormatBytes(r.Needs.MemoryBytes),
			FormatCount(int64(math.Round(float64(r.Needs.DiskDay)/1e9))),
			formatCPUs(r.Host.CPUs), hostMemory(r.Host.MemoryBytes))
		if hasShort(r.Short, ShortWriter) {
			// On one CPU the core runs out before the flusher, and the
			// CPU check already says so.
			if !hasShort(r.Short, ShortCPU) || r.Host.CPUs > 1 {
				fmt.Fprintf(&b, " The writer's one flusher thread is busy more than %s of the time above about %s of these events a second on %s (#200).",
					trimZero(fmt.Sprintf("%.1f", FlushDutyLimit)), FormatCount(roundRate(r.FlushCapacity)), formatCPUs(r.Host.CPUs))
			}
		}
		if hasShort(r.Short, ShortMemory) {
			if r.GoMem.Mode == GoMemExplicit {
				fmt.Fprintf(&b, " The DuckDB limits and GOMEMLIMIT=%s exceed the memory, so Logpond may be killed for memory.",
					FormatBytes(r.GoMem.Bytes))
			} else {
				fmt.Fprintf(&b, " Even with the ring buffer at %s and in-flight requests at %s, the DuckDB limits exceed the memory, so Logpond may be killed for memory.",
					FormatBytes(r.RingBuffer.Bytes), FormatBytes(r.Inflight.Bytes))
			}
		}
		b.WriteString(" Expect 429s when the writer stalls.")
		r.Warnings = append(r.Warnings, b.String())
	}

	if r.goBelowNeed > 0 {
		var msg string
		if len(r.Lowered) == 0 {
			msg = fmt.Sprintf("GOMEMLIMIT=%s is below the %s the ring buffer (%s) and in-flight requests (%s) need, and neither can be lowered, so expect the Go GC to run constantly and the watchdog to shed live tail clients",
				FormatBytes(r.GoMem.Bytes), FormatBytes(r.goBelowNeed), FormatBytes(r.RingBuffer.Bytes), FormatBytes(r.Inflight.Bytes))
		} else {
			msg = fmt.Sprintf("GOMEMLIMIT=%s is below the %s the expected load needs for the ring buffer and in-flight requests; they are limited to %s and %s",
				FormatBytes(r.GoMem.Bytes), FormatBytes(r.goBelowNeed), FormatBytes(r.RingBuffer.Bytes), FormatBytes(r.Inflight.Bytes))
			if !r.goFloorsFit {
				msg += ", and even so they don't fit, so expect the Go GC to run constantly and the watchdog to shed live tail clients"
			}
		}
		r.Warnings = append(r.Warnings, msg+". Unset GOMEMLIMIT to let Logpond derive it.")
	}
	if r.goOverShare {
		r.Warnings = append(r.Warnings, fmt.Sprintf(
			"GOMEMLIMIT=%s is over %s of the %s this host has, so the memory watchdog (95%% of GOMEMLIMIT) acts after the kernel would.",
			FormatBytes(r.GoMem.Bytes), goMemoryShareString, FormatBytes(r.Host.MemoryBytes)))
	}
	if hasShort(r.Short, ShortWatchdogOff) {
		r.Warnings = append(r.Warnings, "GOMEMLIMIT=off: Go has no memory limit and the memory watchdog is off.")
	}

	if r.SealedReads.Source == Explicit {
		if need := sealedFitNeed(load.EventSize); r.SealedReads.Bytes < need {
			fits := "no sealed segment's bodies"
			if sz := sealedFitSize(r.SealedReads.Bytes); sz > 0 {
				fits = "sealed segments of events up to about " + FormatEventSize(roundEventSize(sz))
			}
			r.Warnings = append(r.Warnings, fmt.Sprintf(
				"memory_limits.sealed_reads=%s is below the %s one search statement needs on a sealed segment of %s events; it fits %s, and larger segments are skipped as too large",
				r.SealedReadLimit, FormatBytes(need), FormatEventSize(load.EventSize), fits))
		}
	}
	if r.Host.MemoryBytes == 0 {
		r.Infos = append(r.Infos, "host memory unknown; derived limits are not capped")
	}
	if len(r.Lowered) > 0 && r.GoMem.Mode != GoMemExplicit {
		parts := make([]string, 0, len(r.Lowered))
		for _, l := range r.Lowered {
			parts = append(parts, fmt.Sprintf("%s from %s to %s", l.Name, FormatBytes(l.From), FormatBytes(l.To)))
		}
		r.Infos = append(r.Infos, fmt.Sprintf("limits lowered to fit host memory (%s): %s", hostMemory(r.Host.MemoryBytes), strings.Join(parts, ", ")))
	}
}

// Recheck checks the limits in effect, prev, against a newly detected
// host, for a reload. It changes and lowers nothing. Warnings are what
// the same load would warn about on the new host; when the new host
// would give different buffer or GOMEMLIMIT values, a "restart to
// apply" line is added, to the warnings when the load does not fit
// (cpu, writer or memory short) and to the info lines otherwise.
func Recheck(prev Result, host Host) (warnings, infos []string) {
	next := Derive(prev.Load, prev.Overrides, prev.GoMem, host, prev.Terms)
	warnings = append(warnings, next.Warnings...)
	if host.MemoryBytes == 0 {
		infos = append(infos, "host memory unknown; derived limits are not capped")
	}
	var diffs []string
	for _, d := range []struct {
		name      string
		now, next int64
	}{
		{"memory_limits.ring_buffer", prev.RingBuffer.Bytes, next.RingBuffer.Bytes},
		{"memory_limits.ingest_requests", prev.Inflight.Bytes, next.Inflight.Bytes},
		{"GOMEMLIMIT", prev.GoMemory.Bytes, next.GoMemory.Bytes},
	} {
		if d.now != d.next {
			diffs = append(diffs, fmt.Sprintf("%s %s (now %s)", d.name, FormatBytes(d.next), FormatBytes(d.now)))
		}
	}
	if prev.SealThreads != next.SealThreads {
		infos = append(infos, fmt.Sprintf("host has %s now; restart to apply duckdb.seal_threads %d (now %d)",
			formatCPUs(host.CPUs), next.SealThreads, prev.SealThreads))
	}
	if len(diffs) > 0 {
		msg := fmt.Sprintf("host memory is now %s; restart to apply %s", hostMemory(host.MemoryBytes), strings.Join(diffs, ", "))
		if next.doesNotFit() {
			warnings = append(warnings, msg)
		} else {
			infos = append(infos, msg)
		}
	}
	return warnings, infos
}

// FormatDuckDB formats bytes for DuckDB's memory_limit: whole
// megabytes as "NMB", so 128MB and 64MB reach DuckDB as before #192,
// otherwise kilobytes rounded up.
func FormatDuckDB(n int64) string {
	if n%mb == 0 {
		return fmt.Sprintf("%dMB", n/mb)
	}
	return fmt.Sprintf("%dKB", (n+999)/1000)
}

// FormatBytes formats a size in MiB or GiB, for log lines.
func FormatBytes(n int64) string {
	if n >= gi {
		return trimZero(fmt.Sprintf("%.1f", float64(n)/float64(gi))) + "GiB"
	}
	if n%mi == 0 {
		return fmt.Sprintf("%dMiB", n/mi)
	}
	return trimZero(fmt.Sprintf("%.1f", float64(n)/float64(mi))) + "MiB"
}

// FormatEventSize formats an event size as the config reads it.
func FormatEventSize(n int64) string {
	if n%kib == 0 {
		return fmt.Sprintf("%dKB", n/kib)
	}
	return fmt.Sprintf("%dB", n)
}

// FormatCount formats n with thousands separators.
func FormatCount(n int64) string {
	s := fmt.Sprintf("%d", n)
	if n < 0 {
		return s
	}
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	return b.String()
}

func trimZero(s string) string { return strings.TrimSuffix(s, ".0") }

func formatCPUs(n float64) string {
	if n <= 0 {
		return "an unknown number of CPUs"
	}
	v := trimZero(fmt.Sprintf("%.1f", n))
	if v == "1" {
		return "1 CPU"
	}
	return v + " CPUs"
}

func hostMemory(n int64) string {
	if n <= 0 {
		return "unknown memory"
	}
	return FormatBytes(n)
}

package limits

import (
	"fmt"
	"math"
)

// SealThreadBytes is the seal limit each thread of a seal's final copy
// needs (#141, PRD §8.6.3): at 8KB events the derived 268MB ran the copy
// on 2 threads with no change in memory, and at 1KB the derived 64MB ran
// out of memory on 2. A duckdb.seal_threads that leaves a thread less is
// warned about; derived threads, under a seal limit of 1GB or more,
// never leave one less.
const SealThreadBytes = 128 * mb

// MaxSealThreads caps the copy's threads when duckdb.seal_threads is
// set: 4 is the most measured (#141).
const MaxSealThreads = 4

// The derived seal threads (#322, PRD §8.6.3). With duckdb.seal_threads
// unset a seal's copy runs on DerivedSealThreads only where a full hour
// was sealed and read that way: 32KB events at 100/s, on 4 CPUs, under
// the 1.07GB seal limit, with slices of L_s / SealThreadsSliceDiv. 2
// threads held in 5 seals of 5; 4 fell back to one thread in 3 of 5.
const (
	// DerivedSealThreads is the thread count derived where it was
	// measured. 4 is never derived.
	DerivedSealThreads = 2
	// SealThreadsMinEventSize is the smallest expected event size that
	// derives several threads. At 8KB a threaded file's row groups made
	// the light sealed reads 2-6s slower (#141).
	SealThreadsMinEventSize = 32 * kib
	// SealThreadsWindowBytes is the most event bytes a segment window
	// may hold and derive several threads: 32KB at 100/s for an hour,
	// the window measured. A larger window has more row groups and a
	// larger footer.
	SealThreadsWindowBytes = 11_796_480_000
	// SealThreadsSliceDiv divides the seal limit into the slices a seal
	// with derived threads cuts, so the sealed file has a row group per
	// L_s / 16 of event text (352 at 32KB and 100/s) rather than one
	// per 8MB (2,809), which made the light reads 0.9-2.9s slower.
	SealThreadsSliceDiv = 16
	// SealThreadsMinSealLimit is the smallest seal limit that derives
	// several threads, so derived threads always cut those slices: with
	// 8MB slices a threaded file failed the read check, and at 8KB,
	// L_s / 16 slices under 268MB fell back to one thread in 2 seals of
	// 3 (#141).
	SealThreadsMinSealLimit = 1000 * mb
)

// deriveSealThreads sets SealThreads and SealSliceBytes. An explicit
// duckdb.seal_threads is clamped to min(ceil(CPUs), MaxSealThreads),
// with 8MB slices. Unset, it is DerivedSealThreads, with slices of
// L_s / SealThreadsSliceDiv, when the expected event size is at least
// SealThreadsMinEventSize, the window's event bytes are at most
// SealThreadsWindowBytes, the seal limit is at least
// SealThreadsMinSealLimit and floor(c - u_i) leaves the copy that many
// cores beside ingest; 1 otherwise, and 1 when the host's CPUs are
// unknown.
// Window seals and late seals both use it.
func (r *Result) deriveSealThreads() {
	o := r.Overrides.SealThreads
	if o <= 0 {
		r.SealThreads, r.SealThreadsSource, r.SealSliceBytes = r.derivedSealThreads(), Derived, 0
		if r.SealThreads > 1 {
			r.SealSliceBytes = r.Seal.Bytes / SealThreadsSliceDiv
		}
		return
	}
	limit := MaxSealThreads
	if r.Host.CPUs > 0 {
		limit = min(limit, max(int(math.Ceil(r.Host.CPUs)), 1))
	}
	r.SealThreads, r.SealThreadsSource = o, Explicit
	if o > limit {
		r.SealThreads, r.SealThreadsSource = limit, Capped
		r.Infos = append(r.Infos, fmt.Sprintf("duckdb.seal_threads=%d is capped to %d (at most %d, and the host's CPUs)", o, limit, MaxSealThreads))
	}
	if r.SealThreads > 1 && r.Seal.Bytes/int64(r.SealThreads) < SealThreadBytes {
		r.Warnings = append(r.Warnings, fmt.Sprintf(
			"duckdb.seal_threads=%d gives each thread of a seal's final copy less than %s of the %s seal limit; the copy may run out of memory and fall back to one thread",
			r.SealThreads, FormatDuckDB(SealThreadBytes), r.SealLimit))
	}
}

// derivedSealThreads is the thread count deriveSealThreads derives.
func (r *Result) derivedSealThreads() int {
	load := r.Load
	if r.Host.CPUs <= 0 || load.EventSize < SealThreadsMinEventSize || r.Seal.Bytes < SealThreadsMinSealLimit {
		return 1
	}
	window := r.Overrides.SegmentWindow
	if window <= 0 {
		window = DefaultWindow
	}
	if float64(load.EventSize)*float64(load.Rate)*window.Seconds() > SealThreadsWindowBytes {
		return 1
	}
	return max(min(DerivedSealThreads, int(math.Floor(r.Host.CPUs-r.Needs.IngestCores))), 1)
}

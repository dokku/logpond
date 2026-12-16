package limits

import (
	"fmt"
	"math"
)

// SealThreadBytes is the seal limit each thread of a seal's final copy
// needs (#141, PRD §8.6.3): at 8KB events the derived 268MB ran the copy
// on 2 threads with no change in memory, and at 1KB the derived 64MB ran
// out of memory on 2. A duckdb.seal_threads that leaves a thread less is
// warned about.
const SealThreadBytes = 128 * mb

// MaxSealThreads caps the copy's threads when duckdb.seal_threads is
// set: 4 is the most measured (#141).
const MaxSealThreads = 4

// deriveSealThreads sets SealThreads: the override clamped to
// min(ceil(CPUs), MaxSealThreads), or 1, derived. The derived count is
// 1 at every seal limit: a copy on several threads writes one row group
// a slice, about four times the row groups at 8KB, and on a full 8KB
// hour that made the light sealed reads 2-6s slower, so several threads
// are an opt-in until a full-hour read check passes at a larger event
// size (#141). Window seals and late seals both use it.
func (r *Result) deriveSealThreads() {
	o := r.Overrides.SealThreads
	if o <= 0 {
		r.SealThreads, r.SealThreadsSource = 1, Derived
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

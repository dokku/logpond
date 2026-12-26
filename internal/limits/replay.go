package limits

import "fmt"

// replayMargin is what replaying a WAL needs besides its largest
// transaction.
const replayMargin = 8 * mi

// ReplayNeed is the least memory limit that may replay a WAL whose
// largest transaction is tx bytes (#443): under a lower one no replay is
// tried. DuckDB 1.4.1 keeps a transaction's rows in memory until it
// commits, measured at up to 1.25 times their bytes in the WAL for one
// transaction. The size of the WAL as a whole does not matter.
func ReplayNeed(tx int64) int64 { return tx + tx/4 + replayMargin }

// ReplayRoom is the limit such a WAL replays under whatever its rows are.
// With large strings, each transaction after the first was measured at
// up to 1.95 times its bytes in the WAL.
func ReplayRoom(tx int64) int64 { return 2*tx + replayMargin }

// ReplayFits is the largest transaction whose WAL replays under limit,
// ReplayNeed's inverse.
func ReplayFits(limit int64) int64 { return max(limit-replayMargin, 0) / 5 * 4 }

// ReplayUse is what else uses memory while one segment file's WAL is
// replayed with a raised limit (#443).
type ReplayUse struct {
	// Startup is set while the server starts: no search, seal or ingest
	// runs yet.
	Startup bool
	// Open is how many segments are open.
	Open int
	// OpenShare is set when the segment being replayed is the one the
	// model counts as open.
	OpenShare bool
	// SealShare is set when the seal loop runs the replay: no seal runs
	// beside it.
	SealShare bool
}

// ReplayCeiling is the highest memory limit a raised replay may run
// under: what the host has, less Headroom, less what the model says
// everything else may use at that moment. The model's worst case counts
// one open segment, one seal, the sealed reads' pool (searches and
// rehydrated segments), Go's heap and what neither accounts for; the
// replay takes the place of the shares it stands in for. It is never
// below the normal limits, which an operator sets, and with no known
// host memory it is four times the larger one.
func ReplayCeiling(r Result, host Host, use ReplayUse) int64 {
	normal := max(r.Open.Bytes, r.Seal.Bytes)
	if host.MemoryBytes <= 0 {
		return 4 * normal
	}
	open, seal := mib(r.Open.Bytes), r.Terms.SealFactor*mib(r.Seal.Bytes)
	other := r.WorstMiB
	if use.Startup {
		other += float64(use.Open)*open - open - seal - mib(r.SealedReads.Bytes)
	} else {
		if use.OpenShare {
			other -= open
		}
		if use.SealShare {
			other -= seal
		}
	}
	free := mib(host.MemoryBytes)/Headroom - other
	return max(normal, int64(free*float64(mi)))
}

// SpareOpen is how many segments beside one per window the host has
// memory for: what the model's worst case leaves free, in open limits. It
// is at least one, also with no known host memory, so that an hour with
// one segment closed for memory and one that took its writes is
// searchable whole. That one is over the model on a small host, where it
// uses what the model keeps for a seal, and it is held to the seal limit
// once the other takes the writes.
func SpareOpen(r Result, host Host) int {
	free := mib(host.MemoryBytes)/Headroom - r.WorstMiB
	return max(1, int(free/mib(r.Open.Bytes)))
}

// FormatMB is n bytes in whole MB, rounded up, the unit the memory
// settings are written in.
func FormatMB(n int64) string { return fmt.Sprintf("%dMB", (n+mb-1)/mb) }

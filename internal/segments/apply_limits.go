package segments

import (
	"math"

	"github.com/dokku/logpond/internal/limits"
)

// ApplyLimits sets the DuckDB limits, row group size and checkpoint
// thresholds from derived limits (#192), and what an open segment's
// thread count follows from (#217).
func (o *Options) ApplyLimits(r limits.Result) {
	o.MemoryLimit = r.OpenLimit
	o.SealMemoryLimit = r.SealLimit
	o.RowGroupSize = r.RowGroupRows
	o.CheckpointBytes = r.Checkpoint.Bytes
	o.SealCheckpointBytes = r.SealCheckpoint.Bytes
	o.EventSize = r.Load.EventSize
	o.MaxThreads = limits.MaxThreads(r.Host.CPUs)
	host := func() limits.Host {
		if r.Host.MemoryBytes > 0 {
			return limits.DetectHost() // a container's limit can be raised while it runs
		}
		return r.Host
	}
	o.ReplayCeiling = func(use limits.ReplayUse) int64 { return limits.ReplayCeiling(r, host(), use) }
	o.SpareOpen = func() int { return limits.SpareOpen(r, host()) }
	o.SealedReadLimit = r.SealedReads.Bytes
	o.SealThreads = r.SealThreads
	o.SealSliceBytes = r.SealSliceBytes
	o.SealingReadThreads = SealingReadThreads(o.MaxThreads, r.SealThreads, r.Needs.IngestCores)
}

// SealingReadThreads is the thread cap of a statement on a sealing
// segment's reader (#209): the threads the host has left beside the
// seal's copy and ingest, max(1, maxThreads - t_s - ceil(u_i)).
func SealingReadThreads(maxThreads, sealThreads int, ingestCores float64) int {
	return max(1, maxThreads-max(sealThreads, 1)-int(math.Ceil(ingestCores)))
}

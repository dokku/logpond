package segments

import "github.com/dokku/logpond/internal/limits"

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
	o.SealedReadLimit = r.SealedReads.Bytes
	o.SealThreads = r.SealThreads
	o.SealSliceBytes = r.SealSliceBytes
}

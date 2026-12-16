package limits

// Units of a Named limit.
const (
	UnitBytes   = "bytes"
	UnitRows    = "rows"
	UnitThreads = "threads"
)

// Named is one limit in effect, under the config key that overrides
// it, for GET /api/admin/config (#202).
type Named struct {
	// Name is the config key; GOMEMLIMIT (an env var),
	// duckdb.open_threads and duckdb.sealed_read_threads (reported, not
	// set: the duckdb config section's only setting is seal_threads)
	// have none.
	Name   string
	Value  int64
	Unit   string
	Source Source
	// Setting is the string handed over, when there is one: DuckDB's
	// memory_limit, or "off" for GOMEMLIMIT.
	Setting string
}

// Named lists every limit in effect, in a fixed order. A new limit in
// Result needs a line here; TestNamed_CoversEveryLimit fails until it
// has one.
func (r Result) Named() []Named {
	bytes := func(name string, l Limit) Named {
		return Named{Name: name, Value: l.Bytes, Unit: UnitBytes, Source: l.Source}
	}
	open := bytes("memory_limits.duckdb", r.Open)
	open.Setting = r.OpenLimit
	seal := bytes("memory_limits.seal", r.Seal)
	seal.Setting = r.SealLimit
	sealedReads := bytes("memory_limits.sealed_reads", r.SealedReads)
	sealedReads.Setting = r.SealedReadLimit
	gomem := bytes("GOMEMLIMIT", r.GoMemory)
	if r.GoMem.Mode == GoMemOff {
		gomem.Setting = "off"
	}
	return []Named{
		open,
		seal,
		bytes("memory_limits.ring_buffer", r.RingBuffer),
		bytes("memory_limits.ingest_requests", r.Inflight),
		bytes("storage.checkpoint_threshold", r.Checkpoint),
		bytes("storage.seal_checkpoint_threshold", r.SealCheckpoint),
		{Name: "storage.active_row_group_rows", Value: int64(r.RowGroupRows), Unit: UnitRows, Source: r.RowGroupSource},
		gomem,
		r.openThreads(),
		sealedReads,
		r.sealedReadThreads(),
		{Name: "duckdb.seal_threads", Value: int64(r.SealThreads), Unit: UnitThreads, Source: r.SealThreadsSource},
	}
}

// sealedReadThreads is the most threads a sealed-read statement plans
// for (#173): as many of the expected size's per-thread figure as the
// pool holds, at most the host's CPUs. It has no setting; each
// statement runs on fewer when its file's need or the free pool is
// smaller.
func (r Result) sealedReadThreads() Named {
	n := Named{Name: "duckdb.sealed_read_threads", Unit: UnitThreads, Source: Derived}
	if r.SealedReads.Bytes <= 0 || r.Load.EventSize <= 0 {
		return n
	}
	n.Value = int64(SealedReaderThreads(r.SealedReads.Bytes, r.Load.EventSize, r.Host.CPUs))
	if r.SealedReads.Bytes/SealedReaderThreadBytes(r.Load.EventSize) > int64(MaxThreads(r.Host.CPUs)) {
		n.Source = Capped
	}
	return n
}

// openThreads is an open segment's DuckDB thread count at its
// configured limit (internal/storage/duckdb's threadsFor): capped when
// the host has fewer CPUs than the limit holds reader threads. It
// starts there; a seal runs on one, and a lowered limit runs fewer.
func (r Result) openThreads() Named {
	n := Named{Name: "duckdb.open_threads", Unit: UnitThreads, Source: Derived}
	size := r.Load.EventSize
	if r.Open.Bytes <= 0 || size <= 0 {
		return n // DuckDB's default
	}
	maxThreads := MaxThreads(r.Host.CPUs)
	n.Value = int64(ReaderThreads(r.Open.Bytes, size, maxThreads))
	if r.Open.Bytes/ReaderThreadBytes(size) > int64(maxThreads) {
		n.Source = Capped
	}
	return n
}

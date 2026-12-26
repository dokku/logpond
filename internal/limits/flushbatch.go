package limits

// FlushBatch caps one drain of the ingest flusher, and one replay chunk
// of the ingest journal, so a backlog is stored in bounded transactions
// instead of one the size of the ring buffer (#381). Bytes are in
// ingest.EventSize units (about twice a line's size) and come from the
// open segment's DuckDB memory term, OpenRowsBytes, so a change to
// EventSize's overheads or a refit of the open limit moves the cap with
// it.
type FlushBatch struct {
	Events int
	Bytes  int64
}

// FlushBatchFor keeps a backlog's writes at about two row groups:
// 2 × RowGroupRows events and OpenRowsBytes, raised to just over a row
// group of expected events when an explicit open limit is smaller than
// that. The bytes are also held to a transaction whose WAL can be
// replayed under the lower of the open and seal limits, since a segment
// can be reopened under either (#443). DuckDB 1.4.1 writes a transaction
// of more than ROW_GROUP_SIZE rows straight into the file, without the
// WAL or a checkpoint, and the droplet measured that path faster under
// overload than writes kept under a row group, which checkpoint every
// couple of seconds (#381).
// A drain that is not cut short (no backlog) is unaffected.
func FlushBatchFor(r Result) FlushBatch {
	rowGroup := int64(r.RowGroupRows+1) * (2*r.Load.EventSize + eventOverhead)
	return FlushBatch{
		Events: max(2*r.RowGroupRows, 1),
		Bytes:  max(min(r.OpenRowsBytes, ReplayFits(min(r.Open.Bytes, r.Seal.Bytes))), rowGroup, 1),
	}
}

// eventOverhead is ingest.EventSize's fixed charge per event.
const eventOverhead = 256

package ingest

import "errors"

// PoisonError marks an error that a segment's appender raised for the
// rows of one write, as opposed to an error of the store as a whole
// (#326). The storage layer wraps only errors from appending rows and
// flushing the appender, and only those that are not known to be
// transient (an invalidated database, a full disk, a cancelled write).
//
// The flusher splits a batch that fails with one to find the rows that
// cause it. A known refusal (Reason set, Retain false) on a single row
// sets that row aside in the dead-letter folder at once. Any other
// PoisonError on a single row makes it a suspect, retried alone and set
// aside only with evidence that the segment stores other rows; a
// retained one (memory, internal) is never set aside.
type PoisonError struct {
	// Reason is the refusal's kind for a known refusal (conversion,
	// out_of_range, invalid_input, invalid_utf8, type_mismatch,
	// constraint), the retained kind (memory, internal), or "" when the
	// error is not recognised.
	Reason string
	// Known is set for a refusal the storage layer recognises as caused
	// by the row's values.
	Known bool
	// Retain is set for errors that may depend on the store's state
	// rather than the row (out of memory, DuckDB internal errors): the
	// row may be retried alone but is never set aside.
	Retain bool
	// Segment and SegmentStores name the segment the write went to and
	// how many writes it had stored when this one failed, so the flusher
	// can tell whether other rows store there (set by the segment
	// manager).
	Segment       string
	SegmentStores uint64
	Err           error
}

func (e *PoisonError) Error() string { return e.Err.Error() }

func (e *PoisonError) Unwrap() error { return e.Err }

// AsPoison returns the PoisonError in err's chain, if any.
func AsPoison(err error) (*PoisonError, bool) {
	var pe *PoisonError
	if errors.As(err, &pe) {
		return pe, true
	}
	return nil, false
}

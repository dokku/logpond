// Package ingest implements Logpond's ingest path: HTTP body parsing,
// per-source field extraction (PRD §7.1), and the in-memory ring buffer
// that hands events off to the segment manager.
package ingest

import "time"

// Event is the normalized row that Logpond stores. Field semantics match
// the row schema in PRD §7.2.
type Event struct {
	Timestamp  time.Time
	Service    string
	Level      string
	Message    string
	Host       string
	Source     string
	Attributes map[string]any
	Raw        string

	// journalSeq is the event's sequence number in the ingest journal
	// (#166), 0 when it is not journalled. Copies of the event keep it,
	// so it survives Manager.Flush's grouping and FlushError.
	journalSeq uint64
}

// RawLine is the NDJSON line the event was sent as (after #323's
// replacement of invalid UTF-8). Code that needs the whole line calls
// it instead of reading a field, so the line can be stored in parts
// (#143).
func (e Event) RawLine() string { return e.Raw }

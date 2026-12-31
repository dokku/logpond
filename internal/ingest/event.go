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

	// Rest and MessageAt hold the NDJSON line the event was sent as
	// (after #323's replacement of invalid UTF-8) without a second copy
	// of the message (#143). For a split event Rest is the line with the
	// message's value cut out, and MessageAt, above 0, is the byte
	// offset in Rest where Message goes back in the canonical encoding.
	// For a whole-line event Rest is the line and MessageAt is 0 or
	// less, so the zero value is a whole-line event. RawLine is the
	// line either way.
	Rest      string
	MessageAt int32

	// journalSeq is the event's sequence number in the ingest journal
	// (#166), 0 when it is not journalled. Copies of the event keep it,
	// so it survives Manager.Flush's grouping and FlushError.
	journalSeq uint64
}

// RawLine is the NDJSON line the event was sent as (after #323's
// replacement of invalid UTF-8), rebuilt from Message and Rest for a
// split event. It allocates for one, so code that only searches the
// line reads the two parts instead.
func (e Event) RawLine() string { return RebuildLine(e.Message, e.Rest, e.SplitAt()) }

// IsSplit reports whether the event stores its message apart from the
// rest of its line.
func (e Event) IsSplit() bool { return e.MessageAt > 0 }

// SplitAt is the byte offset in Rest where the message goes back, or
// -1 for a whole-line event.
func (e Event) SplitAt() int {
	if e.MessageAt > 0 {
		return int(e.MessageAt)
	}
	return -1
}

// LineBytes is len(RawLine()) without building the line.
func (e Event) LineBytes() int {
	if e.MessageAt > 0 {
		return len(e.Rest) + CanonicalStringLen(e.Message)
	}
	return len(e.Rest)
}

// RawLinePrefix is the start of the event's line, at least limit bytes
// of it when the line is longer, built without the rest of the line. A
// frame that shows a cut line takes it from here (#394).
func (e Event) RawLinePrefix(limit int) string {
	if e.MessageAt <= 0 || int(e.MessageAt) >= limit {
		// A whole-line event, or the message starts past the limit:
		// the line starts with rest's bytes.
		return e.Rest[:min(limit, len(e.Rest))]
	}
	n := min(limit, len(e.Message))
	return RebuildLinePrefix(e.Message[:n], n == len(e.Message), e.Rest[:min(max(limit, int(e.MessageAt)), len(e.Rest))], int(e.MessageAt))
}

// WholeLine returns the event stored as a whole-line event: the same
// line, with nothing cut out of it. A file from before the split holds
// every event this way (#143).
func (e Event) WholeLine() Event {
	if e.MessageAt > 0 {
		e.Rest, e.MessageAt = e.RawLine(), 0
	}
	return e
}

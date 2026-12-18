package ingest

import (
	"crypto/sha256"
	"slices"
)

// Repeated unknown refusals (#330). Once #326's evidence rule sets a row
// aside as "unknown", a later row in the same segment that fails alone
// with the identical message is set aside at once, so a sender that
// keeps sending the same bad row does not fill the quarantine. The
// message is the PoisonError's own (without the segment manager's
// wrapping), compared byte for byte; nothing is stripped, so a message
// quoting the row's value matches no other row and that row needs the
// evidence as before. See docs/internals/notes/330-repeat-unknown-rows.md.

const (
	// repeatPerSegment caps the messages remembered for one segment,
	// the oldest forgotten first.
	repeatPerSegment = 16
	// repeatSegments caps the segments remembered, the one used least
	// recently forgotten first with its messages.
	repeatSegments = 4
)

type repeatDigest [sha256.Size]byte

// repeatMessages remembers, per segment, the messages of unknown rows
// set aside by the evidence rule. It belongs to one Flusher and is only
// used on its goroutine, so it has no lock. It lives in memory only: a
// restart forgets it.
type repeatMessages struct {
	// segments, least recently used first.
	segments []*repeatSegment
}

type repeatSegment struct {
	id   string
	msgs []repeatDigest // oldest first
}

// unknownRefusal reports whether pe is a refusal the repeat rule can
// remember or match: not recognised and not retained.
func unknownRefusal(pe *PoisonError) bool {
	return pe != nil && !pe.Known && !pe.Retain
}

func (r *repeatMessages) find(id string) int {
	return slices.IndexFunc(r.segments, func(s *repeatSegment) bool { return s.id == id })
}

// touch marks segment i recently used and returns it.
func (r *repeatMessages) touch(i int) *repeatSegment {
	s := r.segments[i]
	r.segments = append(slices.Delete(r.segments, i, i+1), s)
	return s
}

// remember records pe's message for its segment, and reports whether it
// was new there.
func (r *repeatMessages) remember(pe *PoisonError) bool {
	d := sha256.Sum256([]byte(pe.Err.Error()))
	var s *repeatSegment
	if i := r.find(pe.Segment); i >= 0 {
		s = r.touch(i)
	} else {
		if len(r.segments) >= repeatSegments {
			r.segments = r.segments[1:]
		}
		s = &repeatSegment{id: pe.Segment}
		r.segments = append(r.segments, s)
	}
	if slices.Contains(s.msgs, d) {
		return false
	}
	if len(s.msgs) >= repeatPerSegment {
		s.msgs = s.msgs[1:]
	}
	s.msgs = append(s.msgs, d)
	return true
}

// match reports whether pe is an unknown refusal whose message was
// remembered for its segment, and marks the segment recently used.
func (r *repeatMessages) match(pe *PoisonError) bool {
	if !unknownRefusal(pe) {
		return false
	}
	i := r.find(pe.Segment)
	if i < 0 {
		return false
	}
	d := sha256.Sum256([]byte(pe.Err.Error()))
	if !slices.Contains(r.segments[i].msgs, d) {
		return false
	}
	r.touch(i)
	return true
}

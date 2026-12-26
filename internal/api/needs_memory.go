package api

import (
	"errors"

	"github.com/dokku/logpond/internal/diskspace"
)

// The warnings for open segments that need more memory to open than
// Logpond has (#443): the code is segment_unavailable's, the text says
// what to do.

// needsMemoryRetryAfter is the shortest wait, in seconds, before such a
// segment is tried again.
const needsMemoryRetryAfter = "60"

// openWarnings is unavailableWarnings for the open segments ids, with
// those that need more memory to open in a warning of their own.
func (s *Server) openWarnings(ids []string) []warningDTO {
	memory, rest := s.executor.SplitNeedsMemory(ids)
	out := unavailableWarnings(rest)
	if len(memory) == 0 {
		return out
	}
	return append(out, warningDTO{
		Code:     "segment_unavailable",
		Message:  "some open segments could not be opened with the memory Logpond has; their events are kept and are missing from these results. To open them, " + s.executor.NeedsMemoryAdvice(memory),
		Segments: memory,
	})
}

// needsMemoryMessage is an event lookup's message for such a segment.
func needsMemoryMessage(err error) string {
	msg := "the event's hour could not be opened with the memory Logpond has; its events are kept"
	var nm diskspace.NeedsMemoryError
	if errors.As(err, &nm) && nm.Advice != "" {
		msg += ". To open it, " + nm.Advice
	}
	return msg
}

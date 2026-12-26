package query

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/segments"
)

// Open segments whose files need more memory to open than Logpond can
// give them (#443). They are among Unavailable's ids, and what a person
// can do about them is not what frees a disk, so they are told apart
// here.

// unopenedLister is implemented by the segment manager.
type unopenedLister interface {
	Unopened() []segments.UnopenedSegment
}

// Unopened lists the open segments that need more memory to open; nil
// when none.
func (e *Executor) Unopened() []segments.UnopenedSegment {
	if e == nil {
		return nil
	}
	if l, ok := e.active.(unopenedLister); ok {
		return l.Unopened()
	}
	return nil
}

// SplitNeedsMemory splits ids, open segments a request skipped, into
// those that need more memory to open and the rest, which wait for disk.
func (e *Executor) SplitNeedsMemory(ids []string) (memory, rest []string) {
	if len(ids) == 0 {
		return nil, ids
	}
	need := map[string]bool{}
	for _, u := range e.Unopened() {
		need[u.ID] = true
	}
	for _, id := range ids {
		if need[id] {
			memory = append(memory, id)
		} else {
			rest = append(rest, id)
		}
	}
	return memory, rest
}

// unavailableErr is the error of a request that needs segment id, which
// cannot be read now.
func (e *Executor) unavailableErr(id string) error {
	if memory, _ := e.SplitNeedsMemory([]string{id}); len(memory) > 0 {
		return diskspace.NeedsMemoryError{Advice: e.NeedsMemoryAdvice(memory)}
	}
	return diskspace.ErrSegmentUnavailable
}

// UnavailableError is the error of a count that skipped ids, for a
// caller a partial count is no use to: why each group could not be read.
// It is nil when none were skipped.
func (u *Unavailable) UnavailableError() error {
	ids := u.IDs()
	if len(ids) == 0 {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	var memory, disk []string
	advice := ""
	for _, id := range ids {
		if a, ok := u.memory[id]; ok {
			memory, advice = append(memory, id), a
		} else {
			disk = append(disk, id)
		}
	}
	var msgs []string
	if len(memory) > 0 {
		msg := "segments need more memory to open than Logpond has: " + strings.Join(memory, ", ")
		if advice != "" {
			msg += " (" + advice + ")"
		}
		msgs = append(msgs, msg)
	}
	if len(disk) > 0 {
		msgs = append(msgs, "segments unavailable while the disk is full: "+strings.Join(disk, ", "))
	}
	return errors.New(strings.Join(msgs, "; "))
}

// NeedsMemoryAdvice is what to do about the segments ids that need more
// memory to open: the advice for the one that needs the most care, a
// crash first, then the one that was given the most.
func (e *Executor) NeedsMemoryAdvice(ids []string) string {
	var worst segments.UnopenedSegment
	for _, u := range e.Unopened() {
		if slices.Contains(ids, u.ID) && (worst.ID == "" || u.Deaths > worst.Deaths ||
			u.Deaths == worst.Deaths && u.GivenBytes > worst.GivenBytes) {
			worst = u
		}
	}
	if worst.ID == "" {
		return "see the log" // it was opened since
	}
	return worst.Advice()
}

// segmentUnavailable reports whether open segment id cannot be read now.
func (e *Executor) segmentUnavailable(id string) bool {
	return id != "" && slices.Contains(e.UnavailableNow(), id)
}

// UnopenedWarning is /healthz's line about segments that cannot be
// opened, "" when there are none. It needs no sign-in, so it names neither
// them, nor the reason, nor a setting.
func (e *Executor) UnopenedWarning() string {
	switch n := len(e.Unopened()); n {
	case 0:
		return ""
	case 1:
		return "1 open segment is closed, and its events are kept but missing from searches. The Admin view's Segments tab and the log say why and what to do"
	default:
		return fmt.Sprintf("%d open segments are closed, and their events are kept but missing from searches. The Admin view's Segments tab and the log say why and what to do", n)
	}
}

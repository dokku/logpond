package ingest

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"time"
)

// Isolating rows a segment refuses (#326). When a store fails with a
// PoisonError, the flusher splits the events it did not store in halves
// and stores each, down to single rows, so one bad row costs its batch
// about 2·log2(n) extra writes instead of an ingest outage. A single row
// refused with a known reason goes to the dead-letter folder; one that
// fails alone for a reason not recognised becomes a suspect in a small
// quarantine, retried alone, and is set aside only once other rows store
// in the same segment while it keeps failing. Errors that are not a
// PoisonError are transient: the rest is held and retried as before
// (#165). See docs/internals/notes/326-poison-batch.md.

const (
	// maxSuspects caps the quarantine's events; its bytes are capped at
	// a quarter of the ring buffer.
	maxSuspects = 16
	// defaultBisectBudget bounds one store's bisection; past it the rest
	// is held and the next retry, at once, goes on.
	defaultBisectBudget = 5 * time.Second
	// A suspect is retried alone with a wait doubling from
	// suspectMinRetry to suspectMaxRetry (suspectMaxRetained after a
	// retained failure, so a row that ran DuckDB out of memory does not
	// ask for that memory every 30s), and set aside as "unknown" after
	// suspectFailures failures with evidence, at least suspectMinAge
	// after it was quarantined.
	defaultSuspectMinRetry    = time.Second
	defaultSuspectMaxRetry    = 30 * time.Second
	defaultSuspectMaxRetained = 5 * time.Minute
	defaultSuspectFailures    = 5
	defaultSuspectMinAge      = time.Minute
)

// storeResult is what one store did with its batch.
type storeResult int

const (
	// storeOK: every event was stored, set aside or quarantined.
	storeOK storeResult = iota
	// storeHeld: some events failed and are held for a retry.
	storeHeld
	// storePaused: the bisection used its time budget; the rest is held
	// and retried at once. Not a failure.
	storePaused
)

// suspect is an event in the quarantine.
type suspect struct {
	ev      Event
	charge  int64 // bytes held in the buffer for it
	since   time.Time
	nextTry time.Time
	backoff time.Duration
	// counted is the failures with evidence: another write stored into
	// segment since the attempt before (baseline is its store count
	// then).
	counted int
	// primed is set after the first retry alone: failures count only
	// against a baseline from an attempt of its own, not from the
	// bisection that found it.
	primed   bool
	segment  string
	baseline uint64
	retained bool
	reason   string
	err      error
}

type isolateResult struct {
	held   []Event
	err    error
	paused bool
	// stack is what a paused bisection has left, in its order, for the
	// next retry to go on with.
	stack [][]Event
	dead  []deadEvent
	// progress is where the bisection stands, kept across a pause so a
	// store that is down still reaches its failed-flush budget.
	progress bisectProgress
}

// bisectProgress is the state of one bisection that a pause carries to
// the next retry.
type bisectProgress struct {
	// budget is how many unknown or retained failures, with nothing
	// stored between them, end the bisection; 0 before it starts.
	budget int
	fails  int
	// storedAny is set once a write in this bisection stored.
	storedAny bool
}

type candidate struct {
	ev  Event
	pe  *PoisonError
	err error
}

// flushPart stores part through the FlushFunc. Journalled events are
// bracketed by their own INTENT and STORED records (one attempt per run
// of sequence numbers), so a kill during a bisection can store at most
// the part under way twice.
func (f *Flusher) flushPart(ctx context.Context, part []Event) ([]Event, error) {
	if f.journal == nil || len(part) == 0 || part[0].journalSeq == 0 {
		return f.flush(ctx, part)
	}
	atts, err := f.journal.intentRuns(part)
	if err != nil {
		return part, fmt.Errorf("recording the journal replay attempt: %w", err)
	}
	unstored, err := f.flush(ctx, part)
	f.journal.markStoredAttempts(atts, part, unstored)
	return unstored, err
}

// isolate stores batch, splitting what a PoisonError refuses until the
// rows that cause it are found. Candidates (single rows failing for a
// reason not recognised) are quarantined only when a write in this
// bisection stored, which shows the store works, or when force is set
// and the batch is a single row (a lone row with nothing left to compare
// with); otherwise they are held with the rest.
//
// stack is the parts to store, the next on top: the batch alone, or what
// a paused bisection left, with prog its progress (zero for a new one).
func (f *Flusher) isolate(ctx context.Context, stack [][]Event, prog bisectProgress, force bool) isolateResult {
	var res isolateResult
	start := time.Now()
	n := 0
	for _, p := range stack {
		n += len(p)
	}
	force = force && n == 1 && prog.budget == 0
	if prog.budget == 0 {
		// Unknown and retained failures with no write stored in between
		// end the bisection past this many: a store that is down costs
		// at most that per retry, while poison rows spread through the
		// batch are reached well within it.
		prog.budget = 2*bits.Len(uint(max(n-1, 0))) + 1
	}
	budget := prog.budget
	journalled := false
	for _, p := range stack {
		if len(p) > 0 {
			journalled = f.journal != nil && p[0].journalSeq != 0
			break
		}
	}
	rest := func() []Event {
		var out []Event
		for i := len(stack) - 1; i >= 0; i-- {
			out = append(out, stack[i]...)
		}
		return out
	}
	storedAny, fails := prog.storedAny, prog.fails
	var cands []candidate
	first := true
	for len(stack) > 0 {
		part := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if !first && time.Since(start) >= f.bisectBudget {
			stack = append(stack, part)
			res.held, res.paused = rest(), true
			res.stack = append([][]Event(nil), stack...)
			res.progress = bisectProgress{budget: budget, fails: fails, storedAny: storedAny}
			break
		}
		if journalled && runBreaks(part) >= maxAttemptRuns {
			pieces := splitByRuns(part, maxAttemptRuns)
			for i := len(pieces) - 1; i >= 0; i-- {
				stack = append(stack, pieces[i])
			}
			continue
		}
		first = false
		unstored, err := f.flushPart(ctx, part)
		if len(unstored) < len(part) {
			storedAny, fails = true, 0
		}
		if len(unstored) == 0 {
			continue
		}
		if err == nil {
			err = errors.New("events were not stored")
		}
		pe, ok := AsPoison(err)
		if !ok {
			res.held, res.err = append(append([]Event(nil), unstored...), rest()...), err
			break
		}
		if len(unstored) == 1 && f.repeats.match(pe) {
			// A row failing alone with a message already set aside as
			// unknown in this segment goes at once (#330). It resets the
			// failed-flush count like a stored write, or a batch of only
			// such rows would end its bisection and be held; it shows
			// nothing about the store working, so storedAny stays.
			res.dead = append(res.dead, deadEvent{ev: unstored[0], reason: "unknown", err: err, repeat: true})
			fails = 0
			continue
		}
		if !pe.Known {
			if fails++; fails > budget {
				res.held, res.err = append(append([]Event(nil), unstored...), rest()...), err
				break
			}
		}
		if len(unstored) == 1 {
			if pe.Known {
				res.dead = append(res.dead, deadEvent{ev: unstored[0], reason: pe.Reason, err: err})
			} else {
				cands = append(cands, candidate{ev: unstored[0], pe: pe, err: err})
			}
			continue
		}
		mid := len(unstored) / 2
		stack = append(stack, unstored[mid:], unstored[:mid])
	}
	// Candidates come before what is held in the batch's order.
	var back []Event
	var backErr error
	for _, c := range cands {
		if (storedAny || force) && f.admit(c.ev, c.pe, c.err) {
			continue
		}
		back = append(back, c.ev)
		if backErr == nil {
			backErr = c.err
		}
	}
	if len(back) > 0 {
		res.held = append(back, res.held...)
		if res.paused {
			// They come first in the batch's order: the top of the stack.
			res.stack = append(res.stack, back)
		} else if res.err == nil {
			res.err = backErr
		}
	}
	res.progress.storedAny = storedAny
	return res
}

// runBreaks counts the places in part where a sequence number does not
// follow the one before; part's sequence numbers form at most that many
// runs plus one.
func runBreaks(part []Event) int {
	n := 0
	for i := 1; i < len(part); i++ {
		if part[i].journalSeq != part[i-1].journalSeq+1 {
			n++
		}
	}
	return n
}

// splitByRuns splits part into consecutive pieces of fewer than limit
// breaks each, so each covers at most limit runs.
func splitByRuns(part []Event, limit int) [][]Event {
	var out [][]Event
	start, breaks := 0, 0
	for i := 1; i < len(part); i++ {
		if part[i].journalSeq != part[i-1].journalSeq+1 {
			if breaks+1 >= limit {
				out = append(out, part[start:i])
				start, breaks = i, 0
				continue
			}
			breaks++
		}
	}
	return append(out, part[start:])
}

// admit puts ev in the quarantine, and reports whether it fit: at most
// maxSuspects events and a quarter of the ring buffer's bytes. One event
// larger than that fits an empty quarantine, charged a quarter of the
// buffer, so ingest still has room while it waits.
func (f *Flusher) admit(ev Event, pe *PoisonError, err error) bool {
	if !f.canAdmit(ev) {
		return false
	}
	size, limit := EventSize(ev), max(f.buf.Limit()/4, 1)
	charge := size
	if f.suspectBytes+size > limit {
		charge = limit
	}
	f.buf.Hold(charge)
	f.suspectBytes += charge
	now := time.Now()
	f.suspects = append(f.suspects, &suspect{
		ev: ev, charge: charge, since: now,
		nextTry: now.Add(f.suspectMinRetry), backoff: f.suspectMinRetry,
		segment: pe.Segment, baseline: pe.SegmentStores,
		retained: pe.Retain, reason: pe.Reason, err: err,
	})
	if f.journal != nil {
		f.journal.lend(ev)
	}
	f.logger.Warn("quarantined an event the segment refused on its own; retrying it alone",
		"source", ev.Source, "segment", pe.Segment, "quarantined", len(f.suspects), "err", err)
	f.publishQuarantine()
	return true
}

// canAdmit reports whether the quarantine has room for ev (see admit).
func (f *Flusher) canAdmit(ev Event) bool {
	if len(f.suspects) >= maxSuspects {
		return false
	}
	limit := max(f.buf.Limit()/4, 1)
	return f.suspectBytes+EventSize(ev) <= limit || len(f.suspects) == 0
}

func (f *Flusher) publishQuarantine() {
	if f.onQuarantine != nil {
		f.onQuarantine(len(f.suspects))
	}
}

// Quarantined returns how many suspects wait in the quarantine. Only
// safe from the flusher's goroutine, or once Run has returned.
func (f *Flusher) Quarantined() int { return len(f.suspects) }

// removeSuspect takes s out of the quarantine and returns its charge to
// the buffer.
func (f *Flusher) removeSuspect(s *suspect) {
	for i, x := range f.suspects {
		if x == s {
			f.suspects = append(f.suspects[:i], f.suspects[i+1:]...)
			break
		}
	}
	f.buf.Unhold(s.charge)
	f.suspectBytes -= s.charge
	if f.journal != nil && s.ev.journalSeq != 0 {
		f.journal.unlend(s.ev)
	}
	f.publishQuarantine()
}

// nextSuspect returns the earliest time a suspect is due.
func (f *Flusher) nextSuspect() (time.Time, bool) {
	var t time.Time
	for _, s := range f.suspects {
		if t.IsZero() || s.nextTry.Before(t) {
			t = s.nextTry
		}
	}
	return t, !t.IsZero()
}

// retrySuspects retries every due suspect alone.
func (f *Flusher) retrySuspects(ctx context.Context) {
	now := time.Now()
	for _, s := range append([]*suspect(nil), f.suspects...) {
		if now.Before(s.nextTry) {
			continue
		}
		unstored, err := f.flushPart(ctx, []Event{s.ev})
		if len(unstored) == 0 {
			f.removeSuspect(s)
			f.logger.Info("stored a quarantined event", "source", s.ev.Source)
			f.finishJournal(s.ev)
			continue
		}
		if err == nil {
			err = errors.New("events were not stored")
		}
		pe, ok := AsPoison(err)
		switch {
		case !ok:
			// Transient: no evidence either way.
			f.reschedule(s, now)
		case pe.Known:
			f.removeSuspect(s)
			f.setAside([]deadEvent{{ev: s.ev, reason: pe.Reason, err: err}})
			f.finishJournal(s.ev)
		case f.repeats.match(pe):
			// The same message was set aside as unknown in this segment:
			// no evidence needed (#330).
			f.removeSuspect(s)
			f.setAside([]deadEvent{{ev: s.ev, reason: "unknown", err: err, repeat: true}})
			f.finishJournal(s.ev)
		default:
			if s.primed && pe.Segment == s.segment && pe.SegmentStores > s.baseline {
				s.counted++
			}
			s.primed = true
			s.segment, s.baseline = pe.Segment, pe.SegmentStores
			s.retained, s.reason, s.err = pe.Retain, pe.Reason, err
			if !s.retained && s.counted >= f.suspectFailures && now.Sub(s.since) >= f.suspectMinAge {
				f.removeSuspect(s)
				f.setAside([]deadEvent{{ev: s.ev, reason: "unknown", err: err}})
				f.finishJournal(s.ev)
				if f.repeats.remember(pe) {
					f.logger.Warn("rows failing alone with this error in this segment will be set aside at once",
						"segment", pe.Segment, "err", pe.Err)
				}
				continue
			}
			f.reschedule(s, now)
		}
	}
}

func (f *Flusher) reschedule(s *suspect, now time.Time) {
	ceiling := f.suspectMaxRetry
	if s.retained {
		ceiling = f.suspectMaxRetained
	}
	s.backoff = min(2*s.backoff, ceiling)
	s.nextTry = now.Add(s.backoff)
}

// finishJournal removes the journal once a journalled suspect was the
// last pending event.
func (f *Flusher) finishJournal(ev Event) {
	if f.journal != nil && ev.journalSeq != 0 {
		f.journal.finish()
	}
}

// setAside writes events refused for good to the dead-letter folder,
// counts them, logs once, and marks journalled ones resolved. What the
// folder cannot take is dropped and counted.
func (f *Flusher) setAside(dead []deadEvent) {
	if len(dead) == 0 {
		return
	}
	written := 0
	var werr error
	path := ""
	if f.deadLetter != nil {
		written, werr = f.deadLetter.Write(dead)
		path = f.deadLetter.Dir()
	} else {
		werr = errors.New("there is no dead-letter folder")
	}
	if f.onDeadLetter != nil {
		counts := map[string]int{}
		var order []string
		for _, d := range dead {
			if counts[d.reason] == 0 {
				order = append(order, d.reason)
			}
			counts[d.reason]++
		}
		for _, r := range order {
			f.onDeadLetter(r, counts[r])
		}
	}
	if f.onRepeat != nil {
		n := 0
		for _, d := range dead {
			if d.repeat {
				n++
			}
		}
		if n > 0 {
			f.onRepeat(n)
		}
	}
	if written > 0 {
		f.logger.Error("set aside events the segment refuses for good; the rest of the batch was stored",
			"count", written, "reason", dead[0].reason, "source", dead[0].ev.Source, "err", dead[0].err, "path", path)
	}
	if lost := dead[written:]; len(lost) > 0 {
		f.logger.Error("dropping events the segment refuses: the dead-letter folder could not take them",
			"count", len(lost), "reason", lost[0].reason, "source", lost[0].ev.Source,
			"cap", DeadLetterMaxBytes, "path", path, "err", werr, "cause", lost[0].err)
		if f.onDrop != nil {
			evs := make([]Event, len(lost))
			for i := range lost {
				evs[i] = lost[i].ev
			}
			f.onDrop(evs, werr)
		}
	}
	if f.journal != nil {
		evs := make([]Event, 0, len(dead))
		for _, d := range dead {
			if d.ev.journalSeq != 0 {
				evs = append(evs, d.ev)
			}
		}
		f.journal.markDead(evs)
	}
}

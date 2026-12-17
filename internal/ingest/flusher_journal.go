package ingest

import "time"

// SetJournal gives the flusher the ingest journal (#166): what is not
// stored at shutdown is written there, and the journal's pending events
// are stored, a chunk at a time, before anything in the buffer. The
// first chunk is held at once, so call it before Run and before ingest
// is served: new events then only get the room the chunk leaves.
func (f *Flusher) SetJournal(j *Journal) {
	f.journal = j
	if j != nil {
		f.loadChunk()
	}
}

// SetShutdownBudget sets how long the stores tried at shutdown may take
// before the rest is journalled (10s by default).
func (f *Flusher) SetShutdownBudget(d time.Duration) {
	if d > 0 {
		f.shutdownBudget = d
	}
}

// loadChunk replaces the held events, a stored journal chunk or none,
// with the journal's next chunk, moving the buffer's charge by the
// difference in one call so no gap opens for ingest between chunks.
// With nothing left it removes the journal and releases the charge.
//
// When the next chunk could not be read but events are still pending,
// the buffer is not drained (it would store newer events first): the
// load is retried with the held events' backoff, and the journal gives
// up a segment that keeps failing (journalWait).
func (f *Flusher) loadChunk() {
	chunk, err := f.journal.loadChunk()
	if len(chunk) > 0 {
		f.journalWait, f.journalBackoff = false, 0
		f.hold(chunk, nil)
		f.backoff = 0
		f.nextRetry = time.Now()
		return
	}
	f.release()
	if f.journal.finish() {
		f.journalWait, f.journalBackoff = false, 0
		return
	}
	if f.journal.onlyLoaned() {
		// Every pending event is a suspect in the quarantine (#326),
		// resolved on its own; the buffer drains meanwhile.
		f.journalWait, f.journalBackoff = false, 0
		return
	}
	if err == nil {
		// Not expected: every pending event is past the cursor. Store
		// newer events meanwhile rather than stall ingest; the next
		// start replays the rest.
		f.journalWait, f.journalBackoff = false, 0
		f.logger.Error("the ingest journal has pending events but none could be loaded; storing newer events first, the rest replays at the next start",
			"path", f.journal.Dir(), "pending", f.journal.Pending())
		return
	}
	if f.journalBackoff == 0 {
		f.journalBackoff = f.minRetry
	} else {
		f.journalBackoff = min(2*f.journalBackoff, f.maxRetry)
	}
	f.journalWait = true
	f.nextRetry = time.Now().Add(f.journalBackoff)
	f.logger.Error("reading the ingest journal failed; retrying",
		"path", f.journal.Dir(), "pending", f.journal.Pending(), "retry_in", f.journalBackoff, "err", err)
}

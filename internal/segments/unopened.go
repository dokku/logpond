package segments

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Open segments that cannot be opened (#443). A segment whose files need
// more memory than the server can give them is closed and kept here, its
// files as they were, instead of stopping the start or failing every
// write. Searches report it unavailable, new events of its window go to
// a late segment beside it (pickTarget), and the seal loop tries it again
// with a backoff. Nothing else waits for it: unlike openPending, which
// holds ingest and seals back until the disk has room.

// unopenedSegment is one such segment. Its id is its key in m.unopened.
type unopenedSegment struct {
	err      error // why it cannot be opened
	since    time.Time
	failures int
	until    time.Time // the next try
	// lo and hi are its event times where they are known, from before it
	// closed. After a start they are not: it is then taken to hold late
	// events of any time up to its window's end.
	lo, hi time.Time
	// failedAt is a limit its checkpoint is known to run out at, when
	// its replay fits, for the open after the fold.
	failedAt int64
	// turn is when it gave its place to another of its window, a count
	// of Manager.turns, 0 for never: the lowest is opened first.
	turn uint64
	// closed is when a write or a checkpoint closed it, zero for one
	// closed at a start, for lateNotBefore.
	closed time.Time
	// opening is set while the seal loop opens it, the one time open
	// takes its id.
	opening bool
}

// UnopenedSegment describes a segment that cannot be opened.
type UnopenedSegment struct {
	ID string
	// Since is zero for one that was open and is about to be closed.
	Since time.Time
	// NeedBytes is the memory limit it is estimated to need, 0 when that
	// is not known, and GivenBytes the most it could be given: raising
	// memory_limits.duckdb helps only above that.
	NeedBytes, GivenBytes int64
	// Deaths is how many tries in a row ended with the process, when
	// that is why it is closed, and Marker the file to delete to have
	// the next start try again.
	Deaths int
	Marker string
	// NextTry is zero when the next seal pass tries.
	NextTry time.Time
	// Waits is set for one there is no memory to have open beside the
	// others of its hour. It opens once one of them has sealed, or takes
	// turns with those whose seals fail once the hour has ended.
	Waits bool
}

// Advice is what a person can do about it, for a sentence that names the
// segment.
func (s UnopenedSegment) Advice() string {
	if s.Waits {
		return "wait for its turn, which comes once its hour has ended at the latest, as the others of that hour seal or fail to; if this lasts, see in the log why their seals fail, or give Logpond more memory and restart"
	}
	if s.Deaths > 0 {
		return "see the Admin view or the log: Logpond ended while it was opening it with more memory"
	}
	return "raise memory_limits.duckdb above " + limits.FormatMB(s.GivenBytes) + " or give Logpond more memory, and restart"
}

func describeUnopened(id string, err error) UnopenedSegment {
	s := UnopenedSegment{ID: id, Waits: errors.Is(err, errWaits)}
	var re *duckdb.ReplayMemoryError
	if errors.As(err, &re) {
		s.GivenBytes, s.Deaths = re.Ceiling, re.Deaths
		if re.Marker != "" {
			s.Marker = filepath.Base(re.Marker)
		}
		if re.Need > re.Ceiling {
			s.NeedBytes = re.Need
		}
	}
	return s
}

// Unopened lists the segments that cannot be opened, oldest window first,
// with the open ones whose reopen just failed for memory, which the next
// write or seal pass closes.
func (m *Manager) Unopened() []UnopenedSegment {
	m.mu.Lock()
	out := make([]UnopenedSegment, 0, len(m.unopened))
	for id, u := range m.unopened {
		s := describeUnopened(id, u.err)
		s.Since, s.NextTry = u.since, u.until
		out = append(out, s)
	}
	active := make([]*activeSegment, 0, len(m.active))
	for _, s := range m.active {
		active = append(active, s)
	}
	m.mu.Unlock()
	for _, s := range active {
		if broken, err := s.conn.ReopenState(); broken && needsMemory(err) {
			if !slices.ContainsFunc(out, func(u UnopenedSegment) bool { return u.ID == s.id }) {
				out = append(out, describeUnopened(s.id, err))
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// errWaits is the error of a segment that waits for the others of its
// window.
var errWaits = errors.New("as many segments of its hour are open as there is memory for")

// maxClosedLate is how many segments of one window writes may close for
// memory before the next late segment has to wait, 1 minute and then
// twice as long up to maxLateWait after each further one.
const (
	maxClosedLate = 4
	maxLateWait   = 4 * time.Minute
)

// errTooManyClosed holds a flush until a new late segment may be opened.
var errTooManyClosed = errors.New("several open segments of this hour ran out of memory; the next one waits")

// lateNotBefore is when window may get another late segment, zero for
// now. Closed segments cost only disk, so there is no fixed cap, which
// would refuse events for the rest of the hour; the wait keeps a store
// that breaks each segment it writes to from making one per flush.
func (m *Manager) lateNotBefore(window string) time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, last := 0, time.Time{}
	for id, u := range m.unopened {
		if fileWindow(id) == window && !u.closed.IsZero() {
			n++
			if u.closed.After(last) {
				last = u.closed
			}
		}
	}
	if n < maxClosedLate {
		return time.Time{}
	}
	return last.Add(min(backoffMin<<min(n-maxClosedLate, 5), maxLateWait))
}

// hasRoomLocked reports whether segment id may be opened beside those
// that are. The first of a window always may, and further ones while no
// more than spareOpen are open in all: the memory model counts one open
// segment and one seal, and a window whose segments were closed for
// memory can have many. m.mu is held.
func (m *Manager) hasRoomLocked(id string) bool {
	if m.spareOpen == nil {
		return true
	}
	open, windows := 0, map[string]bool{}
	for _, set := range []map[string]*activeSegment{m.active, m.sealing, m.reopenPending, m.sealUnresolved} {
		for o := range set {
			open++
			windows[fileWindow(o)] = true
		}
	}
	return !windows[fileWindow(id)] || open-len(windows) < m.spareOpen()
}

// waitForRoom keeps id closed when there is no room for it, for the seal
// loop to open once there is, and reports whether it did.
func (m *Manager) waitForRoom(id string) bool {
	m.mu.Lock()
	if m.active[id] != nil || m.hasRoomLocked(id) {
		m.mu.Unlock()
		return false
	}
	m.markWaitingLocked(id, time.Time{}, time.Time{})
	m.mu.Unlock()
	m.logger.Warn("left an open segment closed: there is no memory to have it open beside the others of its hour. Once the hour has ended it opens when one of them has sealed, or takes turns with those whose seals fail; searches report it unavailable meanwhile", "id", id)
	return true
}

// markWaitingLocked keeps id closed for want of room, to be opened by
// any later pass that has it. m.mu is held.
func (m *Manager) markWaitingLocked(id string, lo, hi time.Time) {
	_ = m.markUnopenedLocked(id, errWaits, lo, hi)
	u := m.unopened[id]
	u.failures, u.until = 0, m.now()
}

// leavingLocked is the open segment that gives its place to id, and the
// map it is in, nil for none: one whose window has ended, and whose seal
// failed since it was opened, or was delayed for disk for delayWarnEvery.
// It is of id's window, or beside another of its own: hasRoomLocked
// counts those of all windows together, so one that cannot seal would
// otherwise keep the ones that wait closed for good, also those of other
// windows. Each has had its try
// when it leaves, and seals back off, so places change no faster than
// seals are tried. The one open the longest leaves first; one that an
// operator's seal waits for stays. m.mu is held.
func (m *Manager) leavingLocked(id string) (seg *activeSegment, from map[string]*activeSegment) {
	now, window := m.now(), fileWindow(id)
	open := map[string]int{}
	for _, set := range []map[string]*activeSegment{m.active, m.sealing, m.reopenPending, m.sealUnresolved} {
		for o := range set {
			open[fileWindow(o)]++
		}
	}
	for _, set := range []map[string]*activeSegment{m.active, m.reopenPending} {
		for _, s := range set {
			if w := fileWindow(s.id); w != window && open[w] < 2 || s.timeEnd.After(now.UTC().Add(-m.sealGrace)) || m.sealWant[s.id] {
				continue
			}
			if !s.sealFailed && (s.delayedAt.IsZero() || now.Sub(s.delayedAt) < delayWarnEvery) {
				continue
			}
			if seg == nil || s.turn < seg.turn {
				seg, from = s, set
			}
		}
	}
	return seg, from
}

// givePlace closes seg, from the map from, so that segment to can open.
// The writer is frozen first, as for a seal: reads in progress end, later
// ones report it unavailable, and a late event goes to the current
// segment.
func (m *Manager) givePlace(ctx context.Context, seg *activeSegment, from map[string]*activeSegment, to string) {
	m.holdMu.Lock()
	m.mu.Lock()
	if m.closing || from[seg.id] != seg {
		m.mu.Unlock()
		m.holdMu.Unlock()
		return
	}
	delete(from, seg.id)
	delete(m.held, seg)
	m.sealing[seg.id] = seg
	seg.startSealingLocked()
	m.mu.Unlock()
	m.holdMu.Unlock()
	if err := seg.conn.Freeze(ctx); err != nil {
		m.logger.Warn("freezing a segment that gives its place to another", "id", seg.id, "err", err)
	}
	m.closeReader(seg)
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		m.dropSealing(seg)
		return
	}
	m.markWaitingLocked(seg.id, seg.lo, seg.hi)
	m.turns++
	m.unopened[seg.id].turn = m.turns
	delete(m.sealing, seg.id)
	delete(m.delayed, seg.id)
	seg.setStateLocked(readerNone)
	m.mu.Unlock()
	_ = seg.conn.Close()
	m.logger.Warn("closed a segment whose seal failed, to give another a turn: there is no memory to have both open. It is tried again in its turn, and searches report it unavailable meanwhile",
		"id", seg.id, "opening", to)
}

// openOrder sorts the segments a start opens: the current window first,
// while the most memory is free, then the newest; in each window the one
// that takes its writes first, its own and then its latest late one.
func (m *Manager) openOrder(files map[string]string) []string {
	ids := make([]string, 0, len(files))
	for id := range files {
		ids = append(ids, id)
	}
	current := m.SegmentID(m.now().UTC())
	slices.SortFunc(ids, func(a, b string) int {
		wa, wb := fileWindow(a), fileWindow(b)
		if wa != wb {
			if wa == current || wb != current && wa > wb {
				return -1
			}
			return 1
		}
		_, na, _ := ParseLateID(a)
		_, nb, _ := ParseLateID(b)
		if na == 0 || nb == 0 {
			return na - nb
		}
		return nb - na
	})
	return ids
}

// needsMemory reports whether err is a segment whose files need more
// memory than the server can give them.
func needsMemory(err error) bool {
	var re *duckdb.ReplayMemoryError
	return errors.As(err, &re)
}

// markUnopenedLocked keeps id as a segment that cannot be opened for err,
// sets its next try and returns what logs it, to call without m.mu. From
// here on it does not wait for disk, which would hold ingest and seals
// back. m.mu is held.
func (m *Manager) markUnopenedLocked(id string, err error, lo, hi time.Time) (log func()) {
	now := m.now()
	u := m.unopened[id]
	if u == nil {
		if hi.IsZero() {
			if start, perr := ParseSealedID(id); perr == nil {
				hi = start.Add(m.window)
			} else {
				hi = unboundedHi
			}
		}
		u = &unopenedSegment{since: now, lo: lo, hi: hi}
		m.unopened[id] = u
	}
	delete(m.openPending, id)
	u.err, u.opening, u.failedAt = err, false, 0
	u.failures++
	d := min(backoffMin<<min(u.failures-1, 5), backoffMax)
	u.until = now.Add(d)
	var re *duckdb.ReplayMemoryError
	if errors.As(err, &re) && re.Until.After(u.until) {
		u.until, d = re.Until, re.Until.Sub(now)
	}
	return func() { m.logUnopened(describeUnopened(id, err), d, err) }
}

func (m *Manager) markUnopened(id string, err error) {
	m.mu.Lock()
	log := m.markUnopenedLocked(id, err, time.Time{}, time.Time{})
	m.mu.Unlock()
	log()
}

func (m *Manager) logUnopened(s UnopenedSegment, retry time.Duration, err error) {
	const kept = " Its files are kept as they are, its new events go to a late segment, and searches report it unavailable."
	if s.Deaths > 0 {
		m.logger.Error("Logpond ended during each of the last tries to open a segment with more memory, so it is left closed for a while."+kept+
			" To try again at once, delete the marker file in segments/active/ and restart",
			"id", s.ID, "tries", s.Deaths, "marker", s.Marker, "retry_in", retry, "err", err)
		return
	}
	args := []any{"id", s.ID, "given", limits.FormatMB(s.GivenBytes)}
	if s.NeedBytes > 0 {
		args = append(args, "estimated_need", limits.FormatMB(s.NeedBytes))
	}
	m.logger.Error("an open segment needs more memory to open than Logpond can give it."+kept+
		" Raise memory_limits.duckdb above the memory given, or give Logpond more memory, and restart; it is tried again meanwhile",
		append(args, "retry_in", retry, "err", err)...)
}

// closeUnopened closes seg, whose reopen failed for memory, and moves it
// from the map from to m.unopened, in one step: a seal, a read or a write
// finds it in one of them. The caller has closed its reader.
func (m *Manager) closeUnopened(seg *activeSegment, from map[string]*activeSegment, err error) {
	m.mu.Lock()
	if m.closing || from[seg.id] != seg {
		closing := m.closing
		m.mu.Unlock()
		if closing {
			m.dropSealing(seg)
		}
		return // or its seal has it, and ends here itself
	}
	log := m.markUnopenedLocked(seg.id, err, seg.lo, seg.hi)
	m.unopened[seg.id].closed = m.now()
	delete(from, seg.id)
	seg.setStateLocked(readerNone)
	m.mu.Unlock()
	log()
	_ = seg.conn.Close()
}

// closeBroken closes the open segments whose reopen, after a background
// checkpoint, failed for memory. Without it an hour no write touches
// would never be tried again.
func (m *Manager) closeBroken() {
	m.mu.Lock()
	segs := make([]*activeSegment, 0, len(m.active))
	for _, s := range m.active {
		segs = append(segs, s)
	}
	m.mu.Unlock()
	for _, s := range segs {
		if broken, err := s.conn.ReopenState(); broken && needsMemory(err) {
			m.closeUnopened(s, m.active, err)
		}
	}
}

// retryUnopened tries the segments whose time has come again, from the
// seal loop, so no seal runs beside it. The replay runs before openMu is
// taken, so writes to other segments never wait for it.
func (m *Manager) retryUnopened(ctx context.Context) {
	m.closeBroken()
	now := m.now()
	var ids []string
	turns := map[string]uint64{}
	m.mu.Lock()
	for id, u := range m.unopened {
		if !now.Before(u.until) {
			ids = append(ids, id)
			turns[id] = u.turn
		}
	}
	m.mu.Unlock()
	sortSegmentIDs(ids)
	slices.SortStableFunc(ids, func(a, b string) int { return cmp.Compare(turns[a], turns[b]) })
	wctx := context.WithoutCancel(ctx)
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		var other *activeSegment
		var from map[string]*activeSegment
		room := m.hasRoomLocked(id)
		if !room {
			other, from = m.leavingLocked(id)
		}
		m.mu.Unlock()
		if !room && other == nil {
			continue
		}
		if err := m.openUnopened(wctx, id, func() {
			if other != nil {
				m.givePlace(wctx, other, from, id)
			}
		}); err != nil {
			if needsMemory(err) {
				continue
			}
			// A full disk, say: it stays closed and is tried again.
			m.mu.Lock()
			if u := m.unopened[id]; u != nil {
				u.opening, u.until = false, m.now().Add(backoffMin)
			}
			m.mu.Unlock()
			m.logger.Warn("opening a segment that needed more memory failed", "id", id, "retry_in", backoffMin, "err", err)
			continue
		}
		m.logger.Info("opened a segment that was closed for memory; it is searchable again", "id", id)
	}
}

// openUnopened opens closed segment id. ready runs once its replay is
// known to fit, just before it opens.
func (m *Manager) openUnopened(ctx context.Context, id string, ready func()) error {
	path := filepath.Join(m.activeDir, id+".duckdb")
	if m.hooks.openFile != nil {
		if err := m.hooks.openFile(path); err != nil {
			return err
		}
	}
	err := duckdb.FoldSegment(ctx, path, duckdb.OpenOptions{
		MemoryLimit:  m.memoryLimit,
		RowGroupSize: m.rowGroupSize,
		RaiseReplay:  m.raiseReplay(id),
	})
	var failedAt int64
	if err != nil {
		var re *duckdb.ReplayMemoryError
		if !errors.As(err, &re) {
			return err
		}
		// Too many deaths stop a raise, not a replay that fits the open
		// limit: one closed by its seal's lower limit can have both.
		if limit, _ := config.ParseDuckDBSize(m.memoryLimit); re.Replayed == 0 && (re.Deaths == 0 || re.Need > limit) {
			m.markUnopened(id, err)
			return err
		}
		failedAt = re.Ceiling // only its checkpoint does not fit: open it with its WAL
	}
	ready()
	m.mu.Lock()
	if u := m.unopened[id]; u != nil {
		u.opening, u.failedAt = true, failedAt
	}
	m.mu.Unlock()
	_, err = m.open(ctx, id, true)
	return err
}

// raiseReplay grants a raised replay of segment id, or of a leftover file
// of window id: one at a time, up to what the server has beside what
// else runs (limits.ReplayCeiling).
func (m *Manager) raiseReplay(id string) duckdb.RaiseReplay {
	return func() duckdb.ReplayGrant {
		m.replayMu.Lock()
		m.mu.Lock()
		use := limits.ReplayUse{Startup: m.recovering, Open: len(m.active)}
		_, use.OpenShare = m.active[id]
		use.SealShare = m.sealing[id] != nil || m.reopenPending[id] != nil || m.sealUnresolved[id] != nil ||
			m.unopened[id] != nil || m.running != nil && fileWindow(m.running.id) == fileWindow(id)
		m.mu.Unlock()
		return duckdb.ReplayGrant{
			Ceiling: m.replayLimit(use),
			Mark:    m.replayLimit(limits.ReplayUse{Startup: true}),
			Startup: use.Startup,
			Release: m.replayMu.Unlock,
		}
	}
}

func (m *Manager) setRecovering(on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recovering = on
}

func (m *Manager) replayLimit(use limits.ReplayUse) int64 {
	if m.replayCeiling != nil {
		return m.replayCeiling(use)
	}
	open, _ := config.ParseDuckDBSize(m.memoryLimit)
	seal, _ := config.ParseDuckDBSize(m.sealLimitFor())
	return 4 * max(open, seal)
}

// errUnavailable is what a read of segment id returns when its database
// is not open: for memory, or for the disk.
func errUnavailable(id string, err error) error {
	cause := ErrSegmentUnavailable
	if needsMemory(err) || errors.Is(err, errWaits) {
		cause = diskspace.NeedsMemoryError{Advice: describeUnopened(id, err).Advice()}
	}
	return fmt.Errorf("querying active segment %s: %w", id, cause)
}

// isUnavailable reports whether a segment whose reopen failed with err is
// skipped by searches and named, rather than failing them.
func isUnavailable(err error) bool { return diskspace.IsFull(err) || needsMemory(err) }

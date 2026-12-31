// Package segments implements the active-segment write path and the
// sealing lifecycle described in PRD §7.2. The Manager keeps one open
// DuckDB file per UTC time window, routes flushed events into the right
// window, and a background goroutine seals closed windows into Parquet
// files registered with the catalog.
package segments

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// SegmentIDFormat is the canonical UTC segment id (PRD §7.2).
const SegmentIDFormat = "200601021504"

// Options configures a Manager.
type Options struct {
	DataDir     string
	Window      time.Duration
	SealGrace   time.Duration // how long after window close before sealing eligible
	MemoryLimit string        // DuckDB memory_limit pragma value
	// SealMemoryLimit is the DuckDB memory_limit a segment seals under
	// (#192). "" keeps the rule before #192: MemoryLimit, or
	// duckdb.SealMemoryLimit when that is lower.
	SealMemoryLimit string
	// RowGroupSize is the active files' row group size in rows; 0 is
	// duckdb.ActiveRowGroupSize.
	RowGroupSize int
	// CheckpointBytes is the WAL size at which an open segment
	// checkpoints; 0 is duckdb.DefaultCheckpointBytes.
	CheckpointBytes int64
	// SealCheckpointBytes is the WAL size at which the open segments
	// checkpoint while another seals; 0 is sealCheckpointThreshold.
	SealCheckpointBytes int64
	// EventSize is the expected event size in bytes and MaxThreads the
	// most DuckDB threads the host allows: together they cap an open
	// segment's threads by its memory limit (#217). Either at 0 leaves
	// DuckDB's own thread count.
	EventSize  int64
	MaxThreads int
	// SealedReadLimit is memory_limits.sealed_reads (L_read) in bytes:
	// the most the reader that inspects a sealed Parquet's rows, time
	// range and sources is given (#255). 0 gives it the floor, 64MB, on
	// one thread.
	SealedReadLimit int64
	// ReplayCeiling is the highest memory limit a segment's files may be
	// opened under when their WALs need more than MemoryLimit
	// (limits.ReplayCeiling, #443). Nil is four times the larger limit.
	ReplayCeiling func(limits.ReplayUse) int64
	// SpareOpen is how many segments beside one per window may be open
	// at once (limits.SpareOpen, #443). Nil is no limit.
	SpareOpen func() int
	Catalog   *catalog.Catalog
	Logger    *slog.Logger
	Now       func() time.Time // injectable clock for tests
	// Promoted holds the attribute fields sealing writes as columns
	// (PRD §7.2). Each seal reads the list current at that moment, so a
	// config reload applies from the next seal on. Nil promotes nothing.
	Promoted *promote.Set
	// SealObserver, when set, is told how long each seal took and
	// whether it succeeded. Nil records nothing.
	SealObserver SealObserver
	// CheckpointObserver, when set, is told about every background
	// checkpoint of an open segment, every write that waited for one and
	// every write past the WAL cap (#204). The manager also logs them.
	// Nil records nothing.
	CheckpointObserver duckdb.CheckpointObserver
	// Disk, when set, guards the seals and recovery against a full disk
	// (#144). Nil turns the checks off.
	Disk *diskspace.Monitor
	// RetentionPass runs one retention pass, for a seal short of disk
	// (retention.Evaluator.RunScheduled). Nil skips it.
	RetentionPass func(ctx context.Context) error
	// DiskObserver, when set, counts delayed seals and unfinished
	// removals.
	DiskObserver DiskObserver
	// ClockObserver, when set, counts the windows the clock went back
	// into after they had sealed (#229).
	ClockObserver ClockObserver
	// SealThreads is t_s (#141, limits.Result.SealThreads): the threads
	// every seal's final copy runs on, window and late seals alike. 0
	// copies on one thread.
	SealThreads int
	// SealSliceBytes is the event text a seal slice holds when its copy
	// runs on several threads (#322, limits.Result.SealSliceBytes); 0
	// keeps the 8MB slices.
	SealSliceBytes int64
	// SealCopyObserver, when set, is told the threads each seal's final
	// copy finished on and whether it fell back to one (#141).
	SealCopyObserver SealCopyObserver
	// SealingReadThreads is the most threads a statement on a sealing
	// segment's reader runs on (#209): max(1, MaxThreads - t_s -
	// ceil(u_i)). 0 is one.
	SealingReadThreads int
	// SealingReadObserver, when set, counts the reads of sealing
	// segments and their waits (#209).
	SealingReadObserver SealingReadObserver
}

// SealCopyObserver receives one call per finished seal export (#141).
type SealCopyObserver interface {
	ObserveSealCopy(threads int, fallback bool)
}

// ClockObserver receives the segment manager's clock events (#229).
type ClockObserver interface {
	// ObserveWindowReopened counts a late segment opened because the
	// clock went back into a window that had already sealed.
	ObserveWindowReopened()
}

// DiskObserver receives the segment manager's disk events (#144).
type DiskObserver interface {
	ObserveSealDelayed(reason string)
	ObserveRemovalsPending(n int)
}

// SealObserver receives one call per seal attempt. Kept as an
// interface so this package doesn't import prometheus.
type SealObserver interface {
	ObserveSeal(ok bool, duration time.Duration)
}

// Manager owns the open active segments and the sealing loop.
type Manager struct {
	dataDir     string
	activeDir   string
	sealedDir   string
	orphansDir  string
	tmpDir      string
	window      time.Duration
	sealGrace   time.Duration
	memoryLimit string
	// sealLimit is Options.SealMemoryLimit; see sealLimitFor.
	sealLimit string
	// soakSealLimit, set only by soak builds (LOGPOND_SOAK_SEAL_LIMIT),
	// replaces the limit a segment seals under, but not capLimit (#162).
	soakSealLimit   string
	rowGroupSize    int
	checkpointBytes int64
	eventSize       int64
	maxThreads      int
	sealedReadLimit int64
	catalog         *catalog.Catalog
	logger          *slog.Logger
	now             func() time.Time
	promoted        *promote.Set
	sealObs         SealObserver
	sealThreads     int
	sealSliceBytes  int64
	sealCopyObs     SealCopyObserver
	ckptObs         duckdb.CheckpointObserver
	clockObs        ClockObserver

	// shrinking is set while a shrinkClosed pass runs in the background,
	// so Flush starts at most one; shrinkWG lets Close wait for it.
	shrinking atomic.Bool
	shrinkWG  sync.WaitGroup

	// holdThreshold and holdMemory are what holdCheckpoints sets on the
	// open segments during a seal: sealCheckpointThreshold, and the seal
	// memory limit when holdMemory is "" ("off" leaves the limit alone).
	// Soak builds can override them (hold_override.go).
	holdThreshold string
	holdMemory    string

	hooks testHooks
	// releaseHook, when set by a test, runs shrinkClosed's release of a
	// segment in place of ReleaseMemory, which it is handed (#297). It
	// is kept out of hooks, which tests replace while a shrink pass may
	// run.
	releaseHook atomic.Pointer[func(id string, rel func() error) error]

	// openMu serializes opening a segment file, so no file is ever open
	// twice (#208). It is taken only when the id is not open yet, before
	// mu.
	openMu sync.Mutex

	mu     sync.Mutex
	active map[string]*activeSegment // id -> open file
	// sealing holds the segments whose seal has started, frozen
	// (duckdb.Connection.Freeze), until the seal ends. They take no
	// writes, and openOrCreate refuses their ids (#208).
	sealing map[string]*activeSegment
	// retired holds the segments whose seal has committed, read through
	// their reader until no query holds them or retiredMax has passed
	// (#209). Their writer is closed; the reaper closes the reader and
	// removes the files.
	retired map[string]*activeSegment
	// sealingGate, sealingObs and sealingThreads are the sealing reads'
	// pool, observer and thread cap (#209).
	sealingGate    SealingReadGate
	sealingObs     SealingReadObserver
	sealingThreads int
	closing        bool // set during Close to refuse new writes
	// stores counts the writes stored into each segment id the manager
	// holds, for the flusher's evidence that a segment stores other rows
	// than one it refuses (#326). An entry goes when its segment leaves
	// the manager for good (finishSeal, handOff), not when a seal starts,
	// since a failed seal puts the window back.
	stores map[string]uint64

	// #144: the disk guard.
	disk          *diskspace.Monitor
	retentionPass func(context.Context) error
	diskObs       DiskObserver
	// holdMu serializes applying and releasing the checkpoint hold, so a
	// segment opened during a hold is never left held. Taken after
	// openMu, before mu.
	holdMu sync.Mutex
	// holdCount is the number of holds in effect (seals and queue jobs)
	// and held the segments they apply to; guarded by mu.
	holdCount int
	held      map[*activeSegment]struct{}
	// reopenPending holds segments whose seal failed and whose reopen
	// failed; sealUnresolved (with unresolved) seals whose catalog write
	// could not be confirmed; openPending ids whose reopen at startup
	// failed on a full disk. No write or query path reads them.
	reopenPending  map[string]*activeSegment
	sealUnresolved map[string]*activeSegment
	unresolved     map[string]unresolvedSeal
	openPending    map[string]bool
	// unopened holds the segments whose files need more memory to open
	// than there is (#443, unopened.go); recovering is set while Recover
	// runs. replayMu is held by the one raised replay running, and taken
	// with a connection's lock or openMu held, never the other way round.
	unopened      map[string]*unopenedSegment
	recovering    bool
	replayMu      sync.Mutex
	replayCeiling func(limits.ReplayUse) int64
	spareOpen     func() int
	turns         uint64 // guarded by mu
	// deferred are recovery actions that failed on a full disk.
	deferred []deferredAction
	backoff  map[string]*sealBackoff
	delayed  map[string]time.Time // ids whose seal was delayed, and when it was last warned about
	removals map[string]pendingRemoval
	// queue is the leftover jobs; the seal loop runs them one at a time.
	queue []leftoverJob
	// running is the job taken off the queue and running, nil when none
	// (#141: it still counts as a pending seal).
	running *leftoverJob
	// queued is the file ids (a window id or a late id) with a queued
	// or running job on their own files (a copy check or a late seal);
	// open refuses them, and Flush writes such a current window's
	// events to a late segment (#229).
	queued   map[string]bool
	kick     chan struct{}
	stopping bool // Close has begun stopping the queue; guarded by mu
	// lateFor maps a window to the late segment that takes its writes
	// while the window itself is not writable, the clock having gone
	// back into it after it sealed (#229). Guarded by mu.
	lateFor map[string]string
	// lateMu serializes picking a late id's number, in openLate and
	// reserveLateFile, so two never pick the same one (#229). Taken
	// before openMu.
	lateMu sync.Mutex
	// jobStop and jobDone are the running job's, set under mu and jobMu
	// when it starts and cleared when it ends, even after its ctx was
	// cancelled; no job starts while they are set (#221).
	jobMu   sync.Mutex
	jobStop context.CancelFunc
	jobDone chan struct{}

	// #392, guarded by mu: the open segments a SealNow call asked to
	// seal, the calls waiting for their outcomes, the windows sealed on
	// demand while current, for warnReopened's Info line, and whether
	// the seal loop has stopped, which refuses new calls.
	sealWant        map[string]bool
	sealWaiters     []*sealRequest
	sealedOnDemand  map[string]bool
	sealLoopStopped bool
	sealBudget      sealBudget // #415
}

// errSealing is what writing to, or opening, a segment whose seal has
// started returns. Flush writes such events to the current segment as
// late events.
var errSealing = errors.New("segment is sealing")

type activeSegment struct {
	id        string
	timeStart time.Time
	timeEnd   time.Time
	conn      *duckdb.Connection
	// shrunk is set when a flush picks the segment for shrinkClosed,
	// before its memory is released, and when a failed seal reopens it
	// under the cap. currentTarget clears it and puts the limit back when
	// the segment takes the current window's writes (#229, #409). Guarded
	// by Manager.mu.
	shrunk bool
	// lo and hi are the segment's event-time bounds: its window widened
	// to every row written to it, late events included, so search finds
	// them by their own time while the segment is open (#210). Guarded
	// by Manager.mu; they only ever widen.
	lo, hi time.Time
	// turn is a count of Manager.turns at its opening. sealFailed is set
	// once a seal of it has failed since, and delayedAt is when the first
	// seal since was delayed for disk: it then gives its place to a
	// closed one of its window (#443). Guarded by Manager.mu.
	turn       uint64
	sealFailed bool
	delayedAt  time.Time
	// reopenErr is why its reopen after a failed seal failed, while it
	// waits in reopenPending; guarded by Manager.mu (#233).
	reopenErr error

	// #209, guarded by Manager.mu: where it is read (rstate), the
	// channel closed at its next state change, the queries that hold it
	// (Lease), and when it was retired.
	rstate    readerState
	changed   chan struct{}
	leases    int
	retiredAt time.Time
	// rd is its reader while it seals or is retired; it has its own
	// lock.
	rd sealingReader
}

// unboundedHi is the upper bound of a segment whose event times could
// not be read: far enough ahead that every search selects it.
var unboundedHi = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)

// widen extends s's bounds to [lo, hi]. The caller holds Manager.mu.
func (s *activeSegment) widen(lo, hi time.Time) {
	if lo.Before(s.lo) {
		s.lo = lo
	}
	if hi.After(s.hi) {
		s.hi = hi
	}
}

// New constructs a Manager. The data layout (active/sealed/orphans/tmp
// subdirs) is materialized eagerly so Flush calls don't race a mkdir.
func New(opts Options) (*Manager, error) {
	if opts.DataDir == "" {
		return nil, errors.New("DataDir is required")
	}
	if opts.Window <= 0 {
		return nil, errors.New("Window must be > 0")
	}
	if opts.Catalog == nil {
		return nil, errors.New("Catalog is required")
	}
	if opts.SealGrace <= 0 {
		opts.SealGrace = 60 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}

	m := &Manager{
		dataDir:     opts.DataDir,
		activeDir:   filepath.Join(opts.DataDir, "segments", "active"),
		sealedDir:   filepath.Join(opts.DataDir, "segments", "sealed"),
		orphansDir:  filepath.Join(opts.DataDir, "orphans"),
		tmpDir:      filepath.Join(opts.DataDir, "segments", "tmp"),
		window:      opts.Window,
		sealGrace:   opts.SealGrace,
		memoryLimit: opts.MemoryLimit,
		sealLimit:   opts.SealMemoryLimit,
		catalog:     opts.Catalog,
		logger:      opts.Logger,
		now:         opts.Now,
		promoted:    opts.Promoted,
		sealObs:     opts.SealObserver,
		ckptObs:     opts.CheckpointObserver,
		clockObs:    opts.ClockObserver,
		active:      map[string]*activeSegment{},
		sealing:     map[string]*activeSegment{},
		retired:     map[string]*activeSegment{},
		stores:      map[string]uint64{},

		sealingObs:     opts.SealingReadObserver,
		sealingThreads: opts.SealingReadThreads,

		disk:           opts.Disk,
		retentionPass:  opts.RetentionPass,
		diskObs:        opts.DiskObserver,
		held:           map[*activeSegment]struct{}{},
		reopenPending:  map[string]*activeSegment{},
		sealUnresolved: map[string]*activeSegment{},
		unresolved:     map[string]unresolvedSeal{},
		openPending:    map[string]bool{},
		unopened:       map[string]*unopenedSegment{},
		replayCeiling:  opts.ReplayCeiling,
		spareOpen:      opts.SpareOpen,
		backoff:        map[string]*sealBackoff{},
		delayed:        map[string]time.Time{},
		removals:       map[string]pendingRemoval{},
		queued:         map[string]bool{},
		lateFor:        map[string]string{},
		kick:           make(chan struct{}, 1),
		sealWant:       map[string]bool{},
		sealBudget:     sealBudget{callers: map[string]*sealShare{}, now: time.Now},
		sealedOnDemand: map[string]bool{},

		holdThreshold:   sealCheckpointThreshold,
		rowGroupSize:    opts.RowGroupSize,
		checkpointBytes: opts.CheckpointBytes,
		eventSize:       opts.EventSize,
		maxThreads:      opts.MaxThreads,
		sealedReadLimit: opts.SealedReadLimit,
		sealThreads:     opts.SealThreads,
		sealSliceBytes:  opts.SealSliceBytes,
		sealCopyObs:     opts.SealCopyObserver,
	}
	if opts.SealCheckpointBytes > 0 {
		m.holdThreshold = fmt.Sprintf("%dB", opts.SealCheckpointBytes)
	}
	soakHoldOverrides(m)

	for _, d := range []string{m.activeDir, m.sealedDir, m.orphansDir, m.tmpDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, fmt.Errorf("creating %s: %w", d, err)
		}
	}
	return m, nil
}

// SegmentID returns the canonical id of the window that contains t,
// expressed in UTC. The window is the floor of t to the configured
// width.
func (m *Manager) SegmentID(t time.Time) string {
	return SegmentID(t.UTC(), m.window)
}

// SegmentID computes the window id for t given window width w.
func SegmentID(t time.Time, w time.Duration) string {
	return WindowStart(t, w).UTC().Format(SegmentIDFormat)
}

// WindowStart returns the start of the window containing t.
func WindowStart(t time.Time, w time.Duration) time.Time {
	return t.UTC().Truncate(w)
}

// CurrentSegmentID returns the segment id for the manager's "now".
func (m *Manager) CurrentSegmentID() string { return m.SegmentID(m.now()) }

// FlushError is the error Flush returns when some of its events were not
// stored. Each segment's share of a batch is written in one transaction,
// so an event is either in Stored or in Unstored, and retrying Unstored
// (the events as they were passed in) stores no event twice (#165).
type FlushError struct {
	Stored   []ingest.Event
	Unstored []ingest.Event
	Err      error
}

func (e *FlushError) Error() string {
	return fmt.Sprintf("%d of %d events not stored: %v", len(e.Unstored), len(e.Stored)+len(e.Unstored), e.Err)
}

func (e *FlushError) Unwrap() error { return e.Err }

// Flush routes events into their target segments. PRD §7.2: events
// outside any currently-open active window land in the current segment
// with the `logpond_late` / `logpond_intended_segment` attributes set.
// A segment whose seal has started takes no writes: its share of the
// flush is written to the current segment as late events instead
// (#208). On error it returns a *FlushError naming the events that were
// and were not stored. A segment's checkpoints run in the background
// (#204), so a flush never waits for one.
//
// A file from before #143 stores every event as a whole line. An event
// written to one is marked so in events and in FlushError.Stored
// (ingest.Event.WholeLine), since the live tail mints an event's id
// from how it was stored (PRD §13.32).
func (m *Manager) Flush(ctx context.Context, events []ingest.Event) error {
	if len(events) == 0 {
		return nil
	}

	cur, err := m.currentTarget(ctx)
	if err != nil {
		return &FlushError{Unstored: events, Err: err}
	}

	type group struct {
		seg  *activeSegment
		rows []ingest.Event // annotated for storage
		orig []ingest.Event // as passed in
		at   []int          // each one's index in events
	}
	groups := map[string]*group{}
	var ids []string
	for i, ev := range events {
		evID := m.SegmentID(ev.Timestamp)
		seg, late := m.resolveTarget(evID, cur)
		g := groups[seg.id]
		if g == nil {
			g = &group{seg: seg}
			groups[seg.id] = g
			ids = append(ids, seg.id)
		}
		g.orig = append(g.orig, ev)
		g.at = append(g.at, i)
		if late {
			ev = annotateLate(ev, evID)
		}
		g.rows = append(g.rows, ev)
	}
	sort.Strings(ids)
	if m.hooks.afterResolve != nil {
		m.hooks.afterResolve(ids)
	}

	// Stored lists the groups actually written, rerouted ones included;
	// Unstored the rest, as passed in, so a retry resolves them afresh
	// and stores nothing twice (#165).
	var stored, unstored []ingest.Event
	var firstErr error
	for _, id := range ids {
		g := groups[id]
		if firstErr != nil {
			unstored = append(unstored, g.orig...)
			continue
		}
		written := g.rows
		err := m.insert(ctx, g.seg, written)
		if errors.Is(err, errSealing) && g.seg == cur {
			// The current window started sealing after it was resolved
			// (the clock went back into it): resolve the target once
			// more, which now gives its late segment (#229).
			if next, rerr := m.currentTarget(ctx); rerr == nil && next != cur {
				m.logger.Debug("the current segment started sealing; writing to its late segment",
					"id", id, "late_id", next.id, "count", len(g.orig))
				cur = next
				written = m.annotateFor(cur, g.orig)
				err = m.insert(ctx, cur, written)
			}
		} else if errors.Is(err, errSealing) {
			m.logger.Debug("segment started sealing; writing its late events to the current segment",
				"id", id, "current", cur.id, "count", len(g.orig))
			written = annotateAllLate(g.orig, id)
			err = m.insert(ctx, cur, written)
		}
		if err != nil {
			firstErr = err
			unstored = append(unstored, g.orig...)
			continue
		}
		// The insert marked the rows it stored as whole lines (#143).
		for k, i := range g.at {
			if g.orig[k].IsSplit() && !written[k].IsSplit() {
				g.orig[k] = g.orig[k].WholeLine()
				events[i] = g.orig[k]
			}
		}
		stored = append(stored, g.orig...)
	}
	m.startShrinkClosed(ctx)
	if firstErr != nil {
		return &FlushError{Stored: stored, Unstored: unstored, Err: firstErr}
	}
	return nil
}

// insert writes one segment's share of a flush. A segment whose seal
// has started returns errSealing.
func (m *Manager) insert(ctx context.Context, seg *activeSegment, rows []ingest.Event) error {
	if m.hooks.beforeInsert != nil {
		if err := m.hooks.beforeInsert(seg.id); err != nil {
			return fmt.Errorf("writing %d events to segment %s: %w", len(rows), seg.id, err)
		}
	}
	m.widenFor(seg, rows)
	if err := seg.conn.InsertBatch(ctx, rows); err != nil {
		if needsMemory(err) {
			// Closed until it can be opened: Flush stores these rows
			// elsewhere, as for a segment that is sealing (#443).
			m.closeUnopened(seg, m.active, err)
			return fmt.Errorf("writing %d events to segment %s: %w: %w", len(rows), seg.id, errSealing, err)
		}
		if errors.Is(err, duckdb.ErrFrozen) {
			return fmt.Errorf("writing %d events to segment %s: %w", len(rows), seg.id, errSealing)
		}
		if pe, ok := ingest.AsPoison(err); ok {
			// Name the segment and how many writes it has stored, so the
			// flusher can tell whether it stores other rows (#326).
			m.mu.Lock()
			pe.Segment, pe.SegmentStores = seg.id, m.stores[seg.id]
			m.mu.Unlock()
		}
		return fmt.Errorf("writing %d events to segment %s: %w", len(rows), seg.id, err)
	}
	m.mu.Lock()
	m.stores[seg.id]++
	m.mu.Unlock()
	return nil
}

// widenFor extends seg's bounds to the timestamps of rows before they
// are written, so a stored event is never outside the bounds a search
// sees (#210). An insert that then fails leaves them a little wider,
// which only costs a read.
func (m *Manager) widenFor(seg *activeSegment, rows []ingest.Event) {
	if len(rows) == 0 {
		return
	}
	lo, hi := rows[0].Timestamp, rows[0].Timestamp
	for _, ev := range rows[1:] {
		if ev.Timestamp.Before(lo) {
			lo = ev.Timestamp
		}
		if ev.Timestamp.After(hi) {
			hi = ev.Timestamp
		}
	}
	m.mu.Lock()
	seg.widen(lo.UTC(), hi.UTC())
	m.mu.Unlock()
}

// ActiveBounds returns the event-time bounds of a segment the manager
// holds: open, sealing, waiting for a reopen, with an unresolved seal,
// or retired (#209). Search selects such a segment by these bounds rather than its
// catalog row's window, so late events stored in it are found by their
// own time (#210). ok is false for any other id.
func (m *Manager) ActiveBounds(id string) (lo, hi time.Time, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, set := range []map[string]*activeSegment{m.active, m.sealing, m.reopenPending, m.sealUnresolved, m.retired} {
		if s, found := set[id]; found {
			return s.lo, s.hi, true
		}
	}
	if u := m.unopened[id]; u != nil {
		return u.lo, u.hi, true
	}
	return time.Time{}, time.Time{}, false
}

// startShrinkClosed runs shrinkClosed in the background, unless a pass
// is already running, so a flush never waits for a closed segment's
// checkpoints (#204). It picks the segments before it returns: listed
// in the background with the flush's time, the next window's segment,
// opened by a later flush, looked ahead of the clock (#405).
func (m *Manager) startShrinkClosed(ctx context.Context) {
	limit := m.capLimit()
	if limit == "" || !m.shrinking.CompareAndSwap(false, true) {
		return
	}
	m.mu.Lock()
	var segs []*activeSegment
	// Close waits for the pass; it is not started once Close has begun.
	if !m.closing {
		segs = m.takeShrinkableLocked(m.now().UTC())
	}
	if len(segs) == 0 {
		m.mu.Unlock()
		m.shrinking.Store(false)
		return
	}
	m.shrinkWG.Add(1)
	m.mu.Unlock()
	beforeShrink := m.hooks.beforeShrink
	go func() {
		defer m.shrinkWG.Done()
		defer m.shrinking.Store(false)
		if beforeShrink != nil {
			beforeShrink()
		}
		m.shrinkClosed(context.WithoutCancel(ctx), limit, segs)
	}()
}

// takeShrinkableLocked marks and returns the open segments to shrink at
// now: every one that does not take the current window's writes. Its
// window has closed, or is ahead of the clock (#229), or it is a late
// segment that took the writes while its window was sealing, before that
// seal failed (#409). Those get only stray events. m.mu is held.
func (m *Manager) takeShrinkableLocked(now time.Time) []*activeSegment {
	var segs []*activeSegment
	for _, s := range m.active {
		if !s.shrunk && !m.isTargetLocked(s, now) {
			s.shrunk = true
			segs = append(segs, s)
		}
	}
	return segs
}

// shrinkClosed releases the memory of segments whose window has closed
// but which are not sealed yet (#116). Such a segment stays open for the
// seal grace period and until the next seal pass, a minute or two, next
// to the new window's segment, and its database still caches up to its
// whole memory limit of blocks (about 90MB at the end of an hour at
// 1,000 events a second). Each one is shrunk once: checkpointed, emptied
// of cached blocks, and capped at the seal limit, so it only takes what
// late events and the seal need. A failure is logged and leaves the
// segment as it was. segs are the ones takeShrinkableLocked marked.
func (m *Manager) shrinkClosed(ctx context.Context, limit string, segs []*activeSegment) {
	for _, s := range segs {
		start := time.Now()
		rel := func() error { return s.conn.ReleaseMemory(ctx, limit) }
		var err error
		if hook := m.releaseHook.Load(); hook != nil {
			err = (*hook)(s.id, rel)
		} else {
			err = rel()
		}
		switch {
		case errors.Is(err, duckdb.ErrFrozen):
			continue // its seal started; the seal sets its limit
		case errors.Is(err, duckdb.ErrEvictionSkipped):
			// Reads kept running, so the limit is capped but the cache
			// under the cap stays until the segment seals or, for one
			// ahead of the clock, until its window starts (#297).
			m.logger.Warn("capped a closed segment's memory without emptying its cache: reads kept running; the cache above the cap is freed, the rest when it seals or its window starts",
				"id", s.id, "memory_limit", limit, "duration", time.Since(start), "err", err)
		case err != nil:
			m.logger.Warn("releasing a closed segment's memory", "id", s.id, "err", err)
			continue
		default:
			m.logger.Info("released a closed segment's memory", "id", s.id, "memory_limit", limit, "duration", time.Since(start))
		}
		// The segment may have become the write target while it was
		// shrunk (the clock reached its window, say), and restoreShrunk put
		// its limit back before the release applied the cap: put it back
		// again (#229).
		if !m.isShrunk(s) {
			m.restoreShrunk(ctx, s, true)
		}
	}
}

// resolveTarget returns the open segment for an event of window evID,
// or the current segment and true when that window is not open (sealed,
// sealing, never opened, or ahead of the clock). The insert writes to
// the segment returned here; it never opens one by id (#208).
func (m *Manager) resolveTarget(evID string, cur *activeSegment) (*activeSegment, bool) {
	m.mu.Lock()
	seg, ok := m.active[evID]
	m.mu.Unlock()
	if ok {
		return seg, false
	}
	return cur, evID != cur.id
}

func annotateAllLate(evs []ingest.Event, intended string) []ingest.Event {
	out := make([]ingest.Event, len(evs))
	for i, ev := range evs {
		out[i] = annotateLate(ev, intended)
	}
	return out
}

func annotateLate(ev ingest.Event, intended string) ingest.Event {
	cp := make(map[string]any, len(ev.Attributes)+2)
	for k, v := range ev.Attributes {
		cp[k] = v
	}
	cp["logpond_late"] = true
	cp["logpond_intended_segment"] = intended
	ev.Attributes = cp
	return ev
}

// openOrCreate returns the open segment with id, opening or creating
// its file when it is not open. Opening is serialized by openMu, so a
// file is never open twice, and an id whose seal has started is refused
// with errSealing (#208). Flush calls it for the current window only,
// Recover before writes start.
func (m *Manager) openOrCreate(ctx context.Context, id string) (*activeSegment, error) {
	return m.open(ctx, id, true)
}

// open is openOrCreate; withRow false skips ensureCatalogRow, for
// recovery's reopen of an active file whose row insert is deferred.
// An id whose reopen at startup was deferred for a full disk
// (m.openPending) is taken over here: on success it moves to m.active,
// on failure it stays and the caller gets ErrSegmentUnavailable (#144).
// An id whose row is not an open segment's is refused with errIDTaken
// (#418).
func (m *Manager) open(ctx context.Context, id string, withRow bool) (*activeSegment, error) {
	if s, found, err := m.lookupOpen(id); found {
		return s, err
	}
	if m.hooks.beforeOpenLock != nil {
		m.hooks.beforeOpenLock(id)
	}
	m.openMu.Lock()
	defer m.openMu.Unlock()
	if s, found, err := m.lookupOpen(id); found {
		return s, err
	}
	m.mu.Lock()
	pending := m.openPending[id]
	queued := m.queued[id]
	var failedAt int64
	if u := m.unopened[id]; u != nil {
		failedAt = u.failedAt
	}
	m.mu.Unlock()
	if queued {
		// A leftover job owns these files; opening them would put a live
		// connection under its fold and rename (#219 review). Flush
		// writes such a window's events to a late segment instead
		// (#229), so this is a backstop.
		return nil, fmt.Errorf("opening segment %s: %w", id, errQueued)
	}

	start, err := ParseSealedID(id)
	if err != nil {
		return nil, err
	}
	end := start.Add(m.window)

	path := filepath.Join(m.activeDir, id+".duckdb")
	if m.hooks.beforeOpen != nil {
		m.hooks.beforeOpen(id)
	}
	existed := anyExists(duckdb.FilePaths(path))
	openOpts := duckdb.OpenOptions{
		MemoryLimit:     m.memoryLimit,
		RowGroupSize:    m.rowGroupSize,
		CheckpointBytes: m.checkpointBytes,
		EventSize:       m.eventSize,
		MaxThreads:      m.maxThreads,
		RaiseReplay:     m.raiseReplay(id),
		MemoryFailedAt:  failedAt,
	}
	if hook := m.hooks.beforeCheckpoint; hook != nil {
		openOpts.BeforeCheckpoint = func(string) { hook(id) }
	}
	if hook := m.hooks.beforeAttach; hook != nil {
		openOpts.BeforeAttach = func() error { return hook(id) }
	}
	openOpts.Observer = &segmentCheckpointObserver{id: id, logger: m.logger, next: m.ckptObs}
	conn, err := m.openFile(ctx, path, openOpts)
	if err != nil {
		if needsMemory(err) {
			// Whoever opened it: nothing waits for it from here (#443).
			err = fmt.Errorf("opening active segment %s: %w", id, err)
			m.markUnopened(id, err)
			return nil, err
		}
		if pending {
			return nil, fmt.Errorf("opening active segment %s: %w: %w", id, ErrSegmentUnavailable, err)
		}
		return nil, fmt.Errorf("opening active segment %s: %w", id, err)
	}

	seg := &activeSegment{id: id, timeStart: start, timeEnd: end, conn: conn, lo: start, hi: end}
	m.loadBounds(ctx, seg)

	if withRow {
		if err := m.ensureCatalogRow(ctx, id, start, end, path); err != nil {
			_ = conn.Close()
			if errors.Is(err, errIDTaken) {
				m.idTaken(id, path, existed)
			}
			return nil, err
		}
	}

	m.holdMu.Lock()
	defer m.holdMu.Unlock()
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		_ = conn.Close()
		return nil, errors.New("manager is closing")
	}
	m.turns++
	seg.turn = m.turns
	m.active[id] = seg
	delete(m.openPending, id)
	delete(m.unopened, id)
	m.noteLateOpenLocked(id)
	m.mu.Unlock()
	m.holdNew(ctx, seg)
	if pending {
		m.logger.Info("reopened a segment whose reopen was deferred for a full disk; it is searchable again", "id", id)
	}
	return seg, nil
}

// loadBounds widens a segment just opened to the event times already
// in its files, late events written before a restart included (#210).
// It runs before the segment takes writes. When they cannot be read the
// segment is left unbounded, so every search selects it until it seals,
// rather than failing the open.
func (m *Manager) loadBounds(ctx context.Context, seg *activeSegment) {
	var lo, hi time.Time
	var ok bool
	var err error
	if m.hooks.timeRange != nil {
		err = m.hooks.timeRange(seg.id)
	}
	if err == nil {
		lo, hi, ok, err = seg.conn.TimeRange(ctx)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case err != nil:
		m.logger.Warn("reading an open segment's event times; every search reads it until it seals",
			"id", seg.id, "err", err)
		seg.lo, seg.hi = time.Time{}, unboundedHi
	case ok:
		seg.widen(lo, hi)
	}
}

// openFile opens a segment's files; tests replace it.
func (m *Manager) openFile(ctx context.Context, path string, opts duckdb.OpenOptions) (*duckdb.Connection, error) {
	if m.hooks.openFile != nil {
		if err := m.hooks.openFile(path); err != nil {
			return nil, err
		}
	}
	return duckdb.OpenWith(ctx, path, opts)
}

// lookupOpen reports whether openOrCreate is done with id without
// opening anything: the segment is open, sealing (errSealing), or the
// manager is closing.
func (m *Manager) lookupOpen(id string) (*activeSegment, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return nil, true, errors.New("manager is closing")
	}
	if s, ok := m.active[id]; ok {
		return s, true, nil
	}
	if _, ok := m.sealing[id]; ok {
		return nil, true, fmt.Errorf("opening segment %s: %w", id, errSealing)
	}
	// Only the seal loop opens one that needs more memory (#443).
	if u := m.unopened[id]; u != nil && !u.opening {
		return nil, true, fmt.Errorf("opening segment %s: %w", id, errSealing)
	}
	// A retired segment's reader still has its files open (#209).
	if _, ok := m.retired[id]; ok {
		return nil, true, fmt.Errorf("opening segment %s: %w", id, errSealing)
	}
	return nil, false, nil
}

// ensureCatalogRow makes sure id has an active row, inserting one when
// it has none. A row in any other state is not this open segment's: it
// returns errIDTaken (#418).
func (m *Manager) ensureCatalogRow(ctx context.Context, id string, start, end time.Time, path string) error {
	taken := func(row catalog.Segment) error {
		if row.State == catalog.StateActive {
			return nil
		}
		return fmt.Errorf("segment %s: %w (%s)", id, errIDTaken, row.State)
	}
	if row, err := m.catalog.GetSegment(ctx, id); err == nil {
		return taken(row)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("looking up segment %s: %w", id, err)
	}
	// start and end are the window: an active row's time bounds are its
	// window until the seal writes its events' bounds; the window stays
	// (#231).
	if err := m.catalog.InsertSegment(ctx, catalog.Segment{
		ID:          id,
		State:       catalog.StateActive,
		TimeStart:   start,
		TimeEnd:     end,
		WindowStart: start,
		WindowEnd:   end,
		LocalPath:   sql.NullString{String: path, Valid: true},
		CreatedAt:   m.now().UTC(),
	}); err != nil {
		// An import may have taken the id since the read above.
		if row, rerr := m.catalog.GetSegment(ctx, id); rerr == nil {
			return taken(row)
		}
		return fmt.Errorf("inserting segment %s: %w", id, err)
	}
	return nil
}

// ParseSegmentID parses an `YYYYMMDDhhmm` id back into a UTC time.
func ParseSegmentID(id string) (time.Time, error) {
	t, err := time.ParseInLocation(SegmentIDFormat, id, time.UTC)
	if err != nil {
		return time.Time{}, fmt.Errorf("parsing segment id %q: %w", id, err)
	}
	return t, nil
}

// Close flushes any open segments and closes their DuckDB connections.
// It does not seal them — the sealing loop owns sealing. Used during
// orderly shutdown so the next start can recover.
//
// A queue job in progress is cancelled first, and Close waits for it
// and its checkpoint hold for at most jobCloseWait (#144). Segments in
// m.reopenPending and m.sealUnresolved are closed too; a segment that is
// sealing is left to its seal, which closes it.
func (m *Manager) Close() error {
	m.stopJobs()
	m.mu.Lock()
	m.closing = true
	ended := m.failAllWaitersLocked()
	segs := make([]*activeSegment, 0, len(m.active))
	for _, s := range m.active {
		segs = append(segs, s)
	}
	for _, s := range m.reopenPending {
		segs = append(segs, s)
	}
	for _, s := range m.sealUnresolved {
		segs = append(segs, s)
	}
	m.active = map[string]*activeSegment{}
	m.reopenPending = map[string]*activeSegment{}
	m.sealUnresolved = map[string]*activeSegment{}
	m.unresolved = map[string]unresolvedSeal{}
	m.mu.Unlock()
	endSealRequests(ended)
	m.shrinkWG.Wait()
	// Retired segments' seals have committed: their files go (#209).
	m.reapRetired(true)

	var firstErr error
	for _, s := range segs {
		m.closeReader(s)
		m.mu.Lock()
		s.setStateLocked(readerNone)
		m.mu.Unlock()
		if err := s.conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing segment %s: %w", s.id, err)
		}
	}
	return firstErr
}

// ErrSegmentUnavailable is what QueryActive returns for an open segment
// that cannot be read until free space lets it reopen (#144).
var ErrSegmentUnavailable = diskspace.ErrSegmentUnavailable

// ErrSegmentReopening is what QueryActive returns when a read waited
// its limit for reopens of the segment and one is still in progress
// (#233). The API answers it 503 with Retry-After.
var ErrSegmentReopening = duckdb.ErrReopening

// UnavailableIDs lists the open segments that cannot be read now for
// lack of disk or memory: their reopen failed on a full disk or was
// deferred for one, or needs more memory than there is (#443). A reopen
// in progress, or one that failed for another reason, is not listed
// (#233).
func (m *Manager) UnavailableIDs() []string {
	m.mu.Lock()
	var out []string
	for id, s := range m.reopenPending {
		if diskspace.IsFull(s.reopenErr) {
			out = append(out, id)
		}
	}
	for id := range m.openPending {
		out = append(out, id)
	}
	for id := range m.unopened {
		out = append(out, id)
	}
	segs := make([]*activeSegment, 0, len(m.active))
	for _, s := range m.active {
		segs = append(segs, s)
	}
	m.mu.Unlock()
	for _, s := range segs {
		if broken, err := s.conn.ReopenState(); broken && isUnavailable(err) {
			out = append(out, s.id)
		}
	}
	sort.Strings(out)
	return out
}

// Kick asks the seal loop for a pass now, and lets segments whose seal
// failed for lack of disk be retried at once: the monitor calls it when
// free space comes back. It only signals; the seal loop runs the pass.
func (m *Manager) Kick() {
	m.mu.Lock()
	for _, b := range m.backoff {
		if b.disk {
			b.until = time.Time{}
		}
	}
	m.mu.Unlock()
	select {
	case m.kick <- struct{}{}:
	default:
	}
}

// DiskState is what the disk monitor reads (diskspace.Segments).
func (m *Manager) DiskState() diskspace.SegmentState {
	now := m.now().UTC()
	m.mu.Lock()
	segs := make([]*activeSegment, 0, len(m.active))
	for _, s := range m.active {
		segs = append(segs, s)
	}
	deferred := len(m.deferred) + len(m.openPending)
	m.mu.Unlock()
	st := diskspace.SegmentState{Files: make(map[string]int64, len(segs)), Open: len(segs), Deferred: deferred}
	for _, s := range segs {
		fb := s.conn.FileBytes()
		st.Files[s.id] = fb.Files
		switch {
		case !s.timeStart.After(now) && s.timeEnd.After(now):
			// The current window, and its late segment when the clock
			// went back into it after it sealed: both grow with the
			// window's writes, projected from the window's start (#229).
			st.Current += fb.Total()
			st.Elapsed = now.Sub(s.timeStart)
		default:
			// A closed window waiting for its seal, or one ahead of the
			// clock (it went back), which still seals some day.
			st.Pending = max(st.Pending, fb.Total())
		}
	}
	return st
}

// SealableNow returns the active segments whose window closed at least
// sealGrace ago, oldest-first.
func (m *Manager) SealableNow() []string {
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sealableLocked(now)
}

// sealableLocked is SealableNow at now; m.mu is held.
func (m *Manager) sealableLocked(now time.Time) []string {
	return m.sealableWantLocked(now, nil)
}

// sealableWantLocked is sealableLocked plus the open ids in want, which
// a SealNow call asked to seal now: their window need not have closed,
// and a backoff after an earlier failure is skipped (#392). m.mu is
// held.
func (m *Manager) sealableWantLocked(now time.Time, want map[string]bool) []string {
	cutoff := now.UTC().Add(-m.sealGrace)
	out := []string{}
	for id, s := range m.active {
		if want[id] {
			out = append(out, id)
			continue
		}
		if b := m.backoff[id]; b != nil && now.Before(b.until) {
			continue
		}
		if !s.timeEnd.After(cutoff) {
			out = append(out, id)
		}
	}
	sortSegmentIDs(out)
	return out
}

// SealOnce processes every currently-sealable segment serially. Returns
// the ids that sealed successfully before any error.
//
// A pass first resolves seals whose catalog write could not be
// confirmed, retries failed reopens, unfinished removals and recovery
// actions deferred for a full disk, and seals nothing while any of
// those remain (#144). A seal delayed for lack of disk ends the pass.
// A current window's due leftover job runs before each seal, and the
// pass stops when ctx is done (#221).
//
// The pass also seals the open segments a SealNow call asked for, and
// hands each one's outcome to the calls waiting; one it does not reach
// fails for them with the reason the pass stopped (#392).
func (m *Manager) SealOnce(ctx context.Context) ([]string, error) {
	want := m.wantedSeals()
	reported := map[string]bool{}
	cause := "it was not open any more"
	defer func() {
		// A pass cut short by shutdown leaves the calls waiting to the
		// seal loop's exit, or Close, which end them as shutting down.
		if len(want) > 0 && ctx.Err() == nil {
			m.failWanted(want, reported, cause)
		}
	}()
	m.reapRetired(false)
	m.resolveSeals(ctx)
	m.retryReopens(ctx)
	m.retryRemovals()
	if !m.retryDeferred(ctx) {
		cause = "seals are paused while recovery work waits for free disk"
		return nil, nil
	}
	m.retryUnopened(ctx)
	m.mu.Lock()
	ids := m.sealableWantLocked(m.now(), want)
	m.mu.Unlock()
	var sealed []string
	for _, id := range ids {
		// A current window's job goes before each seal: its leftover
		// rows are not searchable until it runs, and a seal can take
		// minutes. It runs here, on the seal
		// loop, and not beside a seal, so two seal-sized DuckDB
		// instances never run at once (#221).
		m.runCurrentWindowJob(ctx)
		if ctx.Err() != nil {
			cause = "the seal loop stopped"
			return sealed, nil
		}
		// The current window's segment, its own or a late one, sealed on
		// demand: the late segment its events go to from the freeze on
		// is expected, so its switch is logged at info (#392).
		window := fileWindow(id)
		onDemand := want[id] && window == m.SegmentID(m.now())
		if onDemand {
			m.markSealedOnDemand(window, true)
		}
		err := m.sealOne(ctx, id)
		if onDemand && (err != nil || m.isOpen(id)) {
			m.markSealedOnDemand(window, false)
		}
		if err != nil && ctx.Err() != nil {
			return sealed, nil
		}
		m.reportSeal(ctx, id, err, want)
		reported[id] = true
		if err != nil {
			if errors.Is(err, errSealDelayed) {
				cause = "an earlier seal in the same pass was delayed for lack of free disk"
				return sealed, nil
			}
			if errors.Is(err, errSealHandedOff) {
				continue
			}
			m.logger.Error("sealing segment failed", "id", id, "err", err)
			cause = fmt.Sprintf("the seal of %s failed first", id)
			return sealed, err
		}
		sealed = append(sealed, id)
	}
	return sealed, nil
}

// sealCheckpointThreshold is the WAL size at which the open segments
// checkpoint (duckdb.Connection.CheckpointIfDue) while another segment
// seals, unless Options.SealCheckpointBytes sets another (#161). #116 held
// checkpoints for the whole seal at 256MB, sized for a 20s seal; a
// segment keeps its un-checkpointed rows in memory, so with seals of 70s
// to 7 minutes it grew by about 1MB a second until the seal ended. At
// 32MB the rows a seal can pile up are bounded (about 20-50s of events
// at 1,000 a second). It is twice duckdb.DefaultCheckpointBytes, but about
// half the 64MB internal/limits derives since #193 for events up to 2KB,
// so there the open segments checkpoint more often during a seal.
const sealCheckpointThreshold = "32MB"

// holdCheckpoints readies the open segments for a seal and returns the
// function that undoes it. While a segment seals, the open segments
// checkpoint at the seal threshold (sealCheckpointThreshold unless set)
// instead of their own, which can be higher or lower (#116, #161, #193),
// and run under the seal memory limit (sealMemoryLimit), which evicts the
// blocks they cache beyond it (#161). A seal takes up to the
// seal limit next to them, and with 1KB events an open segment's cached
// blocks fill its own limit within minutes, so the two together went
// well over PRD §8.2's 256MB. Segments whose window has closed
// (shrinkClosed) already run under the seal limit and keep it. Failures
// are logged and otherwise ignored.
//
// The hold is manager state (#144): a count of the holds in effect and
// the set of segments held. The first hold holds every open segment; a
// segment opened while a hold is in effect is held as it opens; one that
// leaves m.active leaves the set; the last release restores the set.
// Queue jobs hold too, so a segment opened during a long late seal runs
// at the capped limit beside it.
func (m *Manager) holdCheckpoints(ctx context.Context) func() {
	m.holdMu.Lock()
	m.mu.Lock()
	m.holdCount++
	var segs []*activeSegment
	if m.holdCount == 1 {
		for _, s := range m.active {
			m.held[s] = struct{}{}
			segs = append(segs, s)
		}
	}
	m.mu.Unlock()
	for _, s := range segs {
		m.applyHold(ctx, s)
	}
	m.holdMu.Unlock()
	var once sync.Once
	return func() { once.Do(m.releaseHold) }
}

// holdLimit is the memory limit held segments run under, "" for none.
func (m *Manager) holdLimit() string {
	limit := m.capLimit()
	if m.holdMemory != "" {
		limit = m.holdMemory
		if limit == "off" {
			limit = ""
		}
	}
	return limit
}

// applyHold holds one segment: the seal checkpoint threshold, and the
// capped memory limit unless its window has closed (it keeps its own).
func (m *Manager) applyHold(ctx context.Context, s *activeSegment) {
	if err := s.conn.SetCheckpointThreshold(ctx, m.holdThreshold); err != nil {
		m.logger.Warn("holding checkpoints during a seal", "id", s.id, "err", err)
	}
	limit := m.holdLimit()
	if limit != "" && limit != m.memoryLimit && !m.isShrunk(s) {
		if err := s.conn.SetMemoryLimit(ctx, limit); err != nil {
			m.logger.Warn("capping an open segment's memory during a seal", "id", s.id, "err", err)
		}
	}
}

// holdNew holds a segment opened while a hold is in effect. It runs
// with holdMu held, after the segment is in m.active.
func (m *Manager) holdNew(ctx context.Context, s *activeSegment) {
	m.mu.Lock()
	holding := m.holdCount > 0
	if holding {
		m.held[s] = struct{}{}
	}
	m.mu.Unlock()
	if holding {
		m.applyHold(ctx, s)
	}
}

// releaseHold ends one hold; the last restores every held segment that
// is still open. Once Close has begun it restores nothing, since the
// segments are being closed.
func (m *Manager) releaseHold() {
	m.holdMu.Lock()
	defer m.holdMu.Unlock()
	m.mu.Lock()
	m.holdCount--
	if m.holdCount > 0 || m.closing {
		m.mu.Unlock()
		return
	}
	var segs []*activeSegment
	for s := range m.held {
		if m.active[s.id] == s {
			segs = append(segs, s)
		}
	}
	m.held = map[*activeSegment]struct{}{}
	m.mu.Unlock()
	ctx := context.Background()
	limit := m.holdLimit()
	for _, s := range segs {
		if err := s.conn.SetCheckpointThreshold(ctx, ""); err != nil {
			m.logger.Debug("restoring checkpoints after a seal", "id", s.id, "err", err)
		}
		if limit == "" || limit == m.memoryLimit || m.isShrunk(s) {
			continue
		}
		if err := m.restoreMemoryLimit(ctx, s); err != nil {
			m.logger.Warn("restoring an open segment's memory limit after a seal", "id", s.id, "err", err)
			m.markShrunk(s) // still capped; currentTarget tries again
			continue
		}
		// The window may have closed while the limit was restored;
		// shrinkClosed's limit wins.
		if m.isShrunk(s) {
			if err := s.conn.SetMemoryLimit(ctx, m.capLimit()); err != nil {
				m.logger.Warn("restoring a closed segment's memory limit after a seal", "id", s.id, "err", err)
			}
		}
	}
}

func (m *Manager) isShrunk(s *activeSegment) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return s.shrunk
}

// restoreMemoryLimit puts an open segment back on the configured memory
// limit, or DuckDB's default when none is configured.
func (m *Manager) restoreMemoryLimit(ctx context.Context, s *activeSegment) error {
	if m.memoryLimit != "" {
		return s.conn.SetMemoryLimit(ctx, m.memoryLimit)
	}
	return s.conn.ResetMemoryLimit(ctx)
}

// sealLimitFor is the memory limit a segment seals under: the
// derived or explicit seal limit (#192), or sealMemoryLimit's rule when
// none is set.
func (m *Manager) sealLimitFor() string {
	if m.sealLimit != "" {
		return m.sealLimit
	}
	return sealMemoryLimit(m.memoryLimit)
}

// capLimit is the limit open segments run under during a seal and
// after their window closes: the lower of the open and seal limits
// (#192). With large events the seal limit is the higher one, and the
// open segments keep their own limit.
func (m *Manager) capLimit() string {
	seal := m.sealLimitFor()
	if m.sealLimit == "" || m.memoryLimit == "" || seal == "" {
		return seal
	}
	open, err1 := config.ParseDuckDBSize(m.memoryLimit)
	sb, err2 := config.ParseDuckDBSize(seal)
	if err1 != nil || err2 != nil || open > sb {
		return seal
	}
	return m.memoryLimit
}

// retryAtOpenLimit reports whether a seal that ran out of memory under
// limit is retried under the open limit: only when that is higher.
func (m *Manager) retryAtOpenLimit(limit string) bool {
	if limit == m.memoryLimit {
		return false
	}
	if m.sealLimit == "" || m.memoryLimit == "" {
		return true
	}
	open, err1 := config.ParseDuckDBSize(m.memoryLimit)
	sb, err2 := config.ParseDuckDBSize(limit)
	return err1 != nil || err2 != nil || open > sb
}

// sealMemoryLimit is the memory limit a segment seals under: the
// configured limit, or duckdb.SealMemoryLimit when that is lower (or no
// limit is configured). It returns "" to leave the limit alone when the
// configured value does not parse.
func sealMemoryLimit(configured string) string {
	sealBytes, _ := config.ParseSize(duckdb.SealMemoryLimit)
	if configured == "" {
		return duckdb.SealMemoryLimit
	}
	n, err := config.ParseSize(configured)
	if err != nil {
		return ""
	}
	if n > sealBytes {
		return duckdb.SealMemoryLimit
	}
	return configured
}

// RunSealLoop blocks until ctx is cancelled, calling SealOnce on each
// tick. interval defaults to the manager's seal grace period.
func (m *Manager) RunSealLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = m.sealGrace
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	m.startSealRequests()
	defer m.stopSealRequests()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-m.kick:
		}
		if ctx.Err() != nil {
			return
		}
		if _, err := m.SealOnce(ctx); err != nil {
			m.logger.Warn("sealing pass failed", "err", err)
		}
		m.RunQueueOnce(ctx)
	}
}

// segmentCheckpointObserver logs an open segment's background
// checkpoints and passes them on to the metrics (#204).
type segmentCheckpointObserver struct {
	id     string
	logger *slog.Logger
	next   duckdb.CheckpointObserver
}

func (o *segmentCheckpointObserver) ObserveCheckpoint(file string, walBytes int64, d time.Duration, err error) {
	if err != nil {
		o.logger.Warn("checkpointing segment failed; its rows stay in the WAL",
			"id", o.id, "file", file, "wal_bytes", walBytes, "duration", d, "reopened", duckdb.IsInvalidated(err), "err", err)
	} else {
		o.logger.Debug("checkpointed segment", "id", o.id, "file", file, "wal_bytes", walBytes, "duration", d)
	}
	if o.next != nil {
		o.next.ObserveCheckpoint(file, walBytes, d, err)
	}
}

func (o *segmentCheckpointObserver) ObserveCheckpointWait(d time.Duration) {
	o.logger.Debug("write waited for a checkpoint at the WAL cap", "id", o.id, "duration", d)
	if o.next != nil {
		o.next.ObserveCheckpointWait(d)
	}
}

func (o *segmentCheckpointObserver) ObserveOverCap(file string, walBytes int64, warn bool, lastErr error) {
	if warn {
		o.logger.Warn("writing past the WAL cap; checkpoints are falling behind or failing",
			"id", o.id, "file", file, "wal_bytes", walBytes, "last_checkpoint_err", lastErr)
	}
	if o.next != nil {
		o.next.ObserveOverCap(file, walBytes, warn, lastErr)
	}
}

// ObserveReopenFailed logs a reopen after a failed checkpoint that
// could not attach the files: searches of the segment fail, or skip it
// on a full disk, until the next write reopens it (#233).
func (o *segmentCheckpointObserver) ObserveReopenFailed(err error) {
	if needsMemory(err) {
		o.logger.Error("reopening a segment after a failed checkpoint needs more memory than Logpond can give it; searches report it unavailable, and the next write or seal pass closes it",
			"id", o.id, "err", err)
	} else {
		o.logger.Error("reopening a segment after a failed checkpoint failed; searches of it fail until the next write reopens it",
			"id", o.id, "disk_full", diskspace.IsFull(err), "err", err)
	}
	if r, ok := o.next.(duckdb.ReopenObserver); ok {
		r.ObserveReopenFailed(err)
	}
}

func (o *segmentCheckpointObserver) ObserveHeldReads(open int, reads []string, d time.Duration) {
	o.logger.Warn("reads still hold the segment's old database; its reopen or close waits for them, and writes wait meanwhile",
		"id", o.id, "open_connections", open, "reads", reads, "waited", d)
	if o.next != nil {
		o.next.ObserveHeldReads(open, reads, d)
	}
}

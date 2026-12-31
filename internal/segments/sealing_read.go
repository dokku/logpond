package segments

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Reads of a sealing segment (#209). From the freeze on, the seal's own
// DuckDB instance runs no query: its reads go to a read-only instance on
// the same two files (duckdb.Reader), opened on the first read once the
// checkpoint at freeze has ended, kept through the seal and the
// segment's retirement, and closed before anything writes or removes the
// files. Its statements run one at a time, under a grant from the
// sealed-read pool (SetSealingReads), and sit at a 16MiB floor between
// them, so a query never adds to the seal's memory.

// SealingReadGate hands a sealing segment's reader statements their
// memory, threads and spill: the executor's sealed-read pool.
type SealingReadGate interface {
	// Acquire waits for a statement's grant of up to maxThreads threads
	// of bytesPerThread each, within the pool, as a sealed statement's.
	// It shares the request's turn when ctx carries one.
	Acquire(ctx context.Context, bytesPerThread int64, maxThreads int) (SealingGrant, error)
	// AcquireReplay is a no-wait try for the bytes a reader's WAL replay
	// takes while it attaches: granted only at once, and only when bytes
	// and headroom, one one-thread statement, fit in the pool together.
	// ok is false otherwise, or when no spill is allowed, since a replay
	// spills as the reader drops to its floor.
	AcquireReplay(ctx context.Context, bytes, headroom int64) (g SealingGrant, ok bool)
	// ReserveSpill counts a reader's replayed rows, spilled at its
	// floor, against the statements' spill until release.
	ReserveSpill(n int64) (release func())
}

// SealingGrant is a reader statement's share of the pool.
type SealingGrant struct {
	Threads int
	Bytes   int64
	// SpillCap is the statement's spill share, 0 when no spill is
	// allowed.
	SpillCap int64
	Release  func()
}

// SealingReadObserver is told about reads of sealing segments
// (internal/metrics).
type SealingReadObserver interface {
	// ObserveSealingRead counts a read: "ok", "error", or "closed" for
	// one whose segment closed under it.
	ObserveSealingRead(outcome string)
	// ObserveSealingReadWait is how long a statement waited for the
	// statement before it on the same segment.
	ObserveSealingReadWait(d time.Duration)
}

// SetSealingReads gives the manager the gate its sealing reads take
// their grants from. Without one a statement runs on one thread under
// limits.ReaderThreadBytes, with no spill.
func (m *Manager) SetSealingReads(g SealingReadGate) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sealingGate = g
}

// sealingReaderFloor is a reader's memory_limit between statements.
const sealingReaderFloor = 16 << 20

// readerState is where a segment the manager holds is read.
type readerState int

const (
	// readerNone: the writer reads it (open).
	readerNone readerState = iota
	// readerPreparing: the seal has started and its checkpoint at freeze
	// has not ended; reads wait.
	readerPreparing
	// readerReady: reads go to the reader.
	readerReady
	// readerClosing: the reader is closing; reads wait for the next
	// state.
	readerClosing
)

// sealingReader is a sealing segment's reader and what goes with it.
type sealingReader struct {
	// sem runs the segment's reader statements one at a time; made when
	// the seal starts, under Manager.mu.
	sem chan struct{}

	mu sync.Mutex
	// allowed is set while the reader may be opened: from ready to
	// closing.
	allowed bool
	// ctx lives from readerReady to closeReader, which cancels it before
	// anything else: a read waiting for the semaphore, the reader's open
	// or its grant gives up and routes again, so a close never waits on
	// the pool (#209 review B1).
	ctx    context.Context
	cancel context.CancelFunc
	r      *duckdb.Reader
	// replaySpill is what the reader's WAL replay left in its spill
	// folder, reserved against the statements' spill; spillRelease ends
	// the reservation.
	replaySpill  int64
	spillRelease func()
	// refused is set when the pool had no room for the reader's WAL
	// replay: the segment is unavailable for the rest of this seal.
	refused bool
	// logged is set once a failure to open has been logged this seal.
	logged bool
}

// errReroute is a read that must be routed again: the segment moved, or
// its reader is closing.
var errReroute = errors.New("segment moved; routing the read again")

// changedLocked is the channel closed at s's next state change. With
// Manager.mu held.
func (s *activeSegment) changedLocked() chan struct{} {
	if s.changed == nil {
		s.changed = make(chan struct{})
	}
	return s.changed
}

// signalLocked wakes the reads waiting for s's state to change. With
// Manager.mu held.
func (s *activeSegment) signalLocked() {
	if s.changed != nil {
		close(s.changed)
		s.changed = nil
	}
}

// setStateLocked moves s to st and wakes its waiting reads. With
// Manager.mu held.
func (s *activeSegment) setStateLocked(st readerState) {
	s.rstate = st
	s.signalLocked()
}

// startSealingLocked readies s for reads during its seal: reads wait
// until readerReady. With Manager.mu held, as s moves into m.sealing.
func (s *activeSegment) startSealingLocked() {
	if s.rd.sem == nil {
		s.rd.sem = make(chan struct{}, 1)
	}
	s.rd.mu.Lock()
	s.rd.refused, s.rd.logged = false, false
	s.rd.mu.Unlock()
	s.setStateLocked(readerPreparing)
}

// readerReady lets reads of the sealing segment s go to its reader.
func (m *Manager) readerReady(s *activeSegment) {
	s.rd.mu.Lock()
	s.rd.allowed = true
	if s.rd.cancel != nil {
		s.rd.cancel()
	}
	s.rd.ctx, s.rd.cancel = context.WithCancel(context.Background())
	s.rd.mu.Unlock()
	m.mu.Lock()
	if s.rstate == readerPreparing || s.rstate == readerClosing {
		s.setStateLocked(readerReady)
	}
	m.mu.Unlock()
}

// closeReader runs the first steps of every close of a sealing or
// retired segment (#209): reads stop routing to its reader, its
// statement in progress is interrupted, and the reader is closed and
// drained, so nothing has the files open when the caller touches the
// writer or the files. The state stays readerClosing until the caller
// moves the segment on.
func (m *Manager) closeReader(s *activeSegment) {
	// Closing comes first, so a read that sees the cancel below waits
	// on the state in routeRead instead of looping through withReader.
	m.mu.Lock()
	if s.rstate != readerNone {
		s.setStateLocked(readerClosing)
	}
	m.mu.Unlock()
	s.rd.mu.Lock()
	if s.rd.cancel != nil {
		s.rd.cancel()
		s.rd.ctx, s.rd.cancel = nil, nil
	}
	s.rd.mu.Unlock()
	rd := &s.rd
	rd.mu.Lock()
	rd.allowed = false
	r, rel := rd.r, rd.spillRelease
	rd.r, rd.spillRelease, rd.replaySpill = nil, nil, 0
	sem := rd.sem
	rd.mu.Unlock()
	if r != nil {
		_ = r.Close()
	}
	if rel != nil {
		rel()
	}
	if sem != nil {
		// A statement that took the semaphore may be opening a reader or
		// waiting for its grant: the cancel above ends either, and an
		// open that finished sees the reader no longer allowed and closes
		// it before the semaphore is free. A statement whose rows are
		// still being read (QueryActive) was interrupted by the Close.
		sem <- struct{}{}
		<-sem
	}
}

// routeRead finds where a read of id runs now. With seg nil, open and
// err are the read's answer, as activeForRead gives them. A segment
// sealing, or retired, is read on its reader (reader true) once it is
// ready; a read waits on ctx while it is preparing or closing, and never
// goes to its frozen writer.
func (m *Manager) routeRead(ctx context.Context, id string) (seg *activeSegment, reader, open bool, err error) {
	for {
		if m.hooks.route != nil {
			m.hooks.route(id)
		}
		m.mu.Lock()
		if _, ok := m.active[id]; ok {
			m.mu.Unlock()
			if m.hooks.routeActive != nil {
				m.hooks.routeActive(id)
			}
			seg, open, err = m.activeForRead(id)
			if seg == nil && !open && err == nil && m.heldForReader(id) {
				// The seal took it from m.active between the two looks:
				// it is read on its reader now, not skipped.
				continue
			}
			return seg, false, open, err
		}
		s := m.sealing[id]
		if s == nil {
			s = m.sealUnresolved[id]
		}
		if s == nil {
			s = m.retired[id]
		}
		if s == nil {
			m.mu.Unlock()
			seg, open, err = m.activeForRead(id)
			return seg, false, open, err
		}
		if s.rstate == readerReady {
			m.mu.Unlock()
			return s, true, true, nil
		}
		ch := s.changedLocked()
		m.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, true, true, ctx.Err()
		}
	}
}

// heldForReader reports whether the manager holds id sealing, with an
// unresolved seal, or retired: read on its reader, not "not open".
func (m *Manager) heldForReader(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, sealing := m.sealing[id]
	_, unresolved := m.sealUnresolved[id]
	_, retired := m.retired[id]
	return sealing || unresolved || retired
}

// readActive runs a read of id where its rows are now: onWriter on the
// writer of an open segment, onReader on the reader of a sealing or
// retired one. A writer read refused because the seal froze it, and a
// reader read stopped because its reader closed, are routed again.
func (m *Manager) readActive(ctx context.Context, id string, onWriter func(*duckdb.Connection) error, onReader readerFunc) (bool, error) {
	sealing := false
	for {
		seg, reader, open, err := m.routeRead(ctx, id)
		if seg == nil {
			if sealing && !open && err == nil {
				m.observeSealingRead("closed")
			}
			return open, err
		}
		if !reader {
			err := onWriter(seg.conn)
			if errors.Is(err, duckdb.ErrFrozenRead) {
				if ctx.Err() != nil {
					return true, ctx.Err()
				}
				continue
			}
			if err != nil {
				return true, readError(seg, id, err)
			}
			return true, nil
		}
		sealing = true
		err = m.withReader(ctx, seg, onReader)
		if errors.Is(err, errReroute) && ctx.Err() == nil {
			continue
		}
		if errors.Is(err, errReroute) || errors.Is(err, duckdb.ErrReaderClosed) {
			err = ctx.Err()
		}
		if err != nil {
			m.observeSealingRead("error")
			return true, fmt.Errorf("querying sealing segment %s: %w", id, err)
		}
		m.observeSealingRead("ok")
		return true, nil
	}
}

func (m *Manager) observeSealingRead(outcome string) {
	if m.sealingObs != nil {
		m.sealingObs.ObserveSealingRead(outcome)
	}
}

// sealingThreadCount is a reader statement's thread cap.
func (m *Manager) sealingThreadCount() int {
	return max(1, m.sealingThreads)
}

// readerThreadBytes is a reader statement's bytes per thread.
func (m *Manager) readerThreadBytes() int64 {
	return limits.ReaderThreadBytes(m.eventSize)
}

// readerFunc is a statement on a sealing segment's reader. It runs
// under ctx, which ends when the caller's does or the reader closes.
// detach hands the statement's hold on the segment (its semaphore, its
// grant and the reader's limits) to the caller, who calls the func it
// returns once the statement's rows are closed; without it the hold
// ends when the func returns.
type readerFunc func(ctx context.Context, r *duckdb.Reader, detach func() func()) error

// withReader runs fn on s's reader: once the statement before it on s
// has ended, under a grant from the pool, with the reader's limits set
// to the grant and put back to the floor afterwards. The order is the
// segment ready, then its semaphore, then the grant, so a read holding a
// grant never waits on a semaphore. Every wait also ends when the
// reader closes, which routes the read again.
func (m *Manager) withReader(ctx context.Context, s *activeSegment, fn readerFunc) (err error) {
	rd := &s.rd
	rd.mu.Lock()
	octx := rd.ctx
	rd.mu.Unlock()
	if octx == nil || octx.Err() != nil {
		return errReroute
	}
	rctx, rcancel := context.WithCancel(ctx)
	stopWatch := context.AfterFunc(octx, rcancel)
	// held is undone in reverse when the statement ends, or by the
	// caller once it is detached.
	held := []func(){func() { stopWatch(); rcancel() }}
	undo := func() {
		for i := len(held) - 1; i >= 0; i-- {
			held[i]()
		}
	}
	detached := false
	defer func() {
		if !detached {
			undo()
		}
		if err != nil && ctx.Err() == nil && octx.Err() != nil {
			err = errReroute
		}
	}()
	start := time.Now()
	select {
	case rd.sem <- struct{}{}:
	case <-rctx.Done():
		return rctx.Err()
	}
	held = append(held, func() { <-rd.sem })
	if m.sealingObs != nil {
		m.sealingObs.ObserveSealingReadWait(time.Since(start))
	}
	m.mu.Lock()
	st, gate := s.rstate, m.sealingGate
	m.mu.Unlock()
	if st != readerReady {
		return errReroute
	}
	r, err := m.openSealingReader(rctx, s, gate)
	if err != nil {
		return err
	}
	g := SealingGrant{Threads: 1, Bytes: m.readerThreadBytes()}
	if gate != nil {
		g, err = gate.Acquire(rctx, m.readerThreadBytes(), m.sealingThreadCount())
		if err != nil {
			return err
		}
		if g.Release != nil {
			held = append(held, g.Release)
		}
	}
	if m.hooks.sealingGrant != nil {
		m.hooks.sealingGrant(s.id, g)
	}
	rd.mu.Lock()
	replay := rd.replaySpill
	rd.mu.Unlock()
	// The floor comes back before the grant goes, whatever part of the
	// Set below applied.
	held = append(held, func() {
		fctx := context.WithoutCancel(ctx)
		if r.Set(fctx, sealingReaderFloor, 1, -1) == nil {
			_ = r.Set(fctx, 0, 0, max(replay, r.SpillBytes()))
		}
	})
	// The replay's spill is its own: a statement's cap is that plus its
	// share, and never below what the folder holds, which DuckDB refuses.
	spill := max(g.SpillCap+replay, r.SpillBytes())
	if err := r.Set(rctx, g.Bytes, g.Threads, spill); err != nil {
		return readerErr(err)
	}
	detach := func() func() {
		detached = true
		var once sync.Once
		return func() { once.Do(undo) }
	}
	return readerErr(fn(rctx, r, detach))
}

// readerErr is errReroute for a statement its reader's close stopped.
func readerErr(err error) error {
	if errors.Is(err, duckdb.ErrReaderClosed) {
		return errReroute
	}
	return err
}

// openSealingReader is s's reader, opened on its first read. A reader
// that cannot open makes the read answer duckdb.ErrReaderUnavailable,
// logged once per seal; the next read tries again, unless the pool had
// no room for its WAL replay, which holds for the rest of the seal.
// Called holding s's semaphore.
func (m *Manager) openSealingReader(ctx context.Context, s *activeSegment, gate SealingReadGate) (*duckdb.Reader, error) {
	rd := &s.rd
	rd.mu.Lock()
	switch {
	case !rd.allowed:
		rd.mu.Unlock()
		return nil, errReroute
	case rd.r != nil:
		r := rd.r
		rd.mu.Unlock()
		return r, nil
	case rd.refused:
		rd.mu.Unlock()
		return nil, duckdb.ErrReaderUnavailable
	}
	rd.mu.Unlock()
	r, replay, release, err := m.newSealingReader(ctx, s, gate)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rd.mu.Lock()
		first := !rd.logged
		rd.logged = true
		if errors.Is(err, errReplayRefused) {
			rd.refused = true
		}
		rd.mu.Unlock()
		if first {
			m.logger.Warn("opening a sealing segment's reader failed; its rows are out of search until it opens",
				"id", s.id, "err", err)
		}
		return nil, fmt.Errorf("%w: %v", duckdb.ErrReaderUnavailable, err)
	}
	rd.mu.Lock()
	if !rd.allowed {
		rd.mu.Unlock()
		_ = r.Close()
		if release != nil {
			release()
		}
		return nil, errReroute
	}
	rd.r, rd.replaySpill, rd.spillRelease = r, replay, release
	rd.mu.Unlock()
	return r, nil
}

// errReplayRefused is a reader's open refused because the pool had no
// room for its WAL replay.
var errReplayRefused = errors.New("no room in memory_limits.sealed_reads to replay its WAL")

// newSealingReader opens a reader on s's files, in its own spill folder
// under the sealed reads' query-tmp. Files with a WAL left, when the
// checkpoint at freeze failed, are replayed as the reader attaches:
// under a no-wait replay grant that lasts only for the attach, after
// which the reader drops to its floor and the replayed rows spill. That
// spill is reserved against the statements' (release).
func (m *Manager) newSealingReader(ctx context.Context, s *activeSegment, gate SealingReadGate) (r *duckdb.Reader, replay int64, release func(), err error) {
	if m.hooks.openReader != nil {
		if err := m.hooks.openReader(s.id); err != nil {
			return nil, 0, nil, err
		}
	}
	base := filepath.Join(m.dataDir, "query-tmp")
	if err := os.MkdirAll(base, 0o755); err != nil {
		return nil, 0, nil, err
	}
	tmp, err := os.MkdirTemp(base, "sealing-"+s.id+"-")
	if err != nil {
		return nil, 0, nil, err
	}
	o := duckdb.ReaderOptions{
		TempDir: tmp, MemoryLimit: sealingReaderFloor, Threads: 1, MaxTempBytes: 0,
		Legacy:    s.conn.LegacyFiles(),
		LineLimit: m.readerThreadBytes(),
		OnHeldReads: func(open int, d time.Duration) {
			m.logger.Warn("closing a sealing segment's reader: reads still hold it open", "id", s.id, "open", open, "waited", d)
		},
	}
	wal := duckdb.WALBytesAt(s.conn.Path())
	if wal == 0 {
		r, err = duckdb.OpenReader(ctx, s.conn.Path(), o)
		if err != nil {
			_ = os.RemoveAll(tmp)
		}
		return r, 0, nil, err
	}
	// The replay holds about the WAL's bytes, beside the instance's own.
	need := wal + sealingReaderFloor
	if gate != nil {
		g, ok := gate.AcquireReplay(ctx, need, m.readerThreadBytes())
		if !ok {
			_ = os.RemoveAll(tmp)
			return nil, 0, nil, fmt.Errorf("%w (%d WAL bytes)", errReplayRefused, wal)
		}
		if g.Release != nil {
			defer g.Release()
		}
		o.MemoryLimit, o.MaxTempBytes = g.Bytes, g.SpillCap
	} else {
		o.MemoryLimit, o.MaxTempBytes = need, -1
	}
	r, err = duckdb.OpenReader(ctx, s.conn.Path(), o)
	if err != nil {
		_ = os.RemoveAll(tmp)
		return nil, 0, nil, err
	}
	if err := r.Set(ctx, sealingReaderFloor, 1, -1); err != nil {
		_ = r.Close()
		return nil, 0, nil, err
	}
	replay = r.SpillBytes()
	if err := r.Set(ctx, 0, 0, replay); err != nil {
		_ = r.Close()
		return nil, 0, nil, err
	}
	if gate != nil {
		release = gate.ReserveSpill(replay)
	}
	m.logger.Info("opened a sealing segment's reader over its WAL", "id", s.id, "wal_bytes", wal, "spilled_bytes", replay)
	return r, replay, release, nil
}

// LegacyFiles reports which of the two files of open or sealing segment
// id has the events table of before #143. known is false when the
// manager holds no such segment. A file's table never changes, so the
// answer holds for as long as the segment's files are read.
func (m *Manager) LegacyFiles(id string) (legacy [2]bool, known bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, held := range []map[string]*activeSegment{m.active, m.sealing, m.sealUnresolved, m.retired} {
		if s := held[id]; s != nil && s.conn != nil {
			return s.conn.LegacyFiles(), true
		}
	}
	return legacy, false
}

// QueryActive runs a SQL statement against the active segment with id.
// Returns (rows, true, nil) on success and (nil, false, nil) if the
// manager no longer holds the segment: callers fall back to a
// catalog-based lookup in that case (it has sealed).
//
// A segment that is sealing, or sealed and retired, is read through its
// read-only reader (#209), one statement at a time under a grant from
// the sealed-read pool; a read waits while the seal readies it. A
// reader that cannot open returns an error wrapping
// duckdb.ErrReaderUnavailable, which is ErrSegmentUnavailable as well.
//
// Each segment's DuckDB pool keeps three connections for readers next
// to the writer's and the checkpointer's, so concurrent reader queries
// don't wait on either.
//
// A segment whose reopen failed on a full disk, or was deferred for
// one, returns an error wrapping ErrSegmentUnavailable; callers skip it
// and report it (#144). A reopen in progress is waited for, up to
// duckdb's maxReopenWait, past which the error wraps
// ErrSegmentReopening; a reopen that failed for another reason returns
// an error wrapping duckdb.ErrBroken (#233). Errors do not name the
// segment's file; the log does.
func (m *Manager) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	var rows *sql.Rows
	open, err := m.readActive(ctx, id,
		func(c *duckdb.Connection) (err error) {
			rows, err = c.Query(ctx, sqlText, args...)
			return err
		},
		func(ctx context.Context, r *duckdb.Reader, detach func() func()) (err error) {
			// The rows keep the statement's hold until they are closed,
			// so the next statement on the segment, the floor and the
			// grant's release wait for them.
			rows, err = r.QueryThen(ctx, detach(), sqlText, args...)
			return err
		})
	if err != nil || !open {
		return nil, open, err
	}
	return rows, true, nil
}

// SealingRead reports whether a statement on the active segment id
// runs on its seal's reader: the segment is sealing or retired.
func (m *Manager) SealingRead(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, sealing := m.sealing[id]
	_, unresolved := m.sealUnresolved[id]
	_, retired := m.retired[id]
	return sealing || unresolved || retired
}

// OpenLimit is the memory_limit a statement on the active segment id
// runs under (#209): the writer's own while the segment is open, and the
// grant the next reader statement would be given while it is sealing or
// retired. ok is false for a segment the manager does not hold.
func (m *Manager) OpenLimit(ctx context.Context, id string) (int64, bool, error) {
	for {
		m.mu.Lock()
		_, sealing := m.sealing[id]
		_, unresolved := m.sealUnresolved[id]
		_, retired := m.retired[id]
		gate := m.sealingGate
		m.mu.Unlock()
		if sealing || unresolved || retired {
			// One thread's bytes: the least a grant gives, since the pool
			// may grant fewer threads than the cap (#209 review N3).
			b := m.readerThreadBytes()
			if gate != nil && m.sealedReadLimit > 0 {
				b = min(b, m.sealedReadLimit)
			}
			return b, true, nil
		}
		seg, open, err := m.activeForRead(id)
		if seg == nil && !open && err == nil && m.heldForReader(id) {
			continue
		}
		if seg == nil {
			return 0, open, err
		}
		rows, err := seg.conn.Query(ctx, "SELECT current_setting('memory_limit')::VARCHAR")
		if errors.Is(err, duckdb.ErrFrozenRead) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			return 0, true, readError(seg, id, err)
		}
		var v string
		if rows.Next() {
			err = rows.Scan(&v)
		}
		// Err before Close: closing the rows ends the statement's
		// context, which Err could then report.
		if err == nil {
			err = rows.Err()
		}
		if cerr := rows.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return 0, true, err
		}
		n, err := duckdb.ParseSettingSize(v)
		return n, true, err
	}
}

package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Bounded sealed reads (#173). Every read of a sealed Parquet runs on
// the request's own in-memory DuckDB, opened on its first sealed
// statement, with memory_limit and threads set before each statement
// from a grant out of the executor's pool (SetSealedReads). A statement
// whose one-thread need is over the pool is skipped as too large; one
// that runs out of memory anyway is retried once on one thread with
// the whole pool, when nothing was handed on.

// SealedReadOptions configures the pool. Limit 0 means no pool.
type SealedReadOptions struct {
	// Limit is memory_limits.sealed_reads, L_read, in bytes.
	Limit int64
	// EventSize is the expected event size (memory_limits' sizing,
	// for messages).
	EventSize int64
	// MaxThreads is the host's CPUs, rounded up: a statement's thread cap.
	MaxThreads int
	// Floor is the least an aggregation statement is given a thread
	// (limits.SealedReadFloor).
	Floor int64
	// TempDir is <data_dir>/query-tmp: each request's spill folder is
	// made in it. Empty: no spill folder.
	TempDir string
	// SpillBytes is S_spill, the spill every statement shares; 0 is
	// DefaultSpillBytes.
	SpillBytes int64
	// SpillAllowed reports whether the disk has room for S_spill above
	// the reserve. Nil allows it.
	SpillAllowed func() bool
	// FirstWait is how long a request's first statement waits for a
	// grant before ErrSealedReadsBusy; 0 is 30s.
	FirstWait time.Duration
	// Observer, when set, is told about waits, grants, skips and
	// out-of-memory errors.
	Observer SealedReadObserver
}

// DefaultSpillBytes is S_spill when the options leave it unset.
const DefaultSpillBytes = diskspace.QuerySpillBytes

// defaultFirstWait is how long a first statement waits for a grant.
const defaultFirstWait = 30 * time.Second

// SealedReadObserver is told about the pool (internal/metrics).
type SealedReadObserver interface {
	SealedReadWaited()
	SealedReadWait(d time.Duration)
	SealedReadGranted(bytes int64)
	SealedReadSkipped(reason string)
	SealedReadOutOfMemory(retried bool)
	FacetUnavailable(reason string)
	FacetApproximate()
}

// Errors of bounded sealed reads.
var (
	// ErrSealedReadsBusy: a request's first sealed statement waited 30s
	// for a grant while more than four other requests were queued ahead of it (503
	// sealed_reads_busy).
	ErrSealedReadsBusy = errors.New("sealed_reads_busy")
	// ErrSealedReadOutOfMemory: a statement ran out of memory within
	// its grant, after its retry (500 query_out_of_memory).
	ErrSealedReadOutOfMemory = errors.New("query_out_of_memory")
	// ErrSegmentTooLarge: a segment needs more than the whole pool to
	// read (422 segment_too_large for an export).
	ErrSegmentTooLarge = errors.New("segment_too_large")
)

// OutOfMemoryError is ErrSealedReadOutOfMemory with its segment.
type OutOfMemoryError struct {
	Segment  string
	Limit    int64 // L_read
	DiskFull bool  // the disk had no room to spill
}

func (e *OutOfMemoryError) Error() string {
	msg := fmt.Sprintf("the query needs more memory than memory_limits.sealed_reads (%s) allows on segment %s", formatDecimal(e.Limit), e.Segment)
	if e.DiskFull {
		msg = fmt.Sprintf("the query needs more memory than memory_limits.sealed_reads (%s) and the disk is too full to spill, on segment %s", formatDecimal(e.Limit), e.Segment)
	}
	return msg
}

func (e *OutOfMemoryError) Is(target error) bool { return target == ErrSealedReadOutOfMemory }

// TooLargeError is ErrSegmentTooLarge with what was too large.
type TooLargeError struct {
	Segments []TooLargeSegment
	Limit    int64
}

// TooLargeSegment is one segment skipped as too large.
type TooLargeSegment struct {
	ID string
	// Need is the statement's one-thread need, in bytes.
	Need int64
	// EventBytes is about how large its events are.
	EventBytes int64
}

func (e *TooLargeError) Error() string { return TooLargeMessage(e.Segments, e.Limit) }

func (e *TooLargeError) Is(target error) bool { return target == ErrSegmentTooLarge }

// TooLargeMessage is the text of a too-large warning or error.
func TooLargeMessage(segs []TooLargeSegment, limit int64) string {
	if len(segs) == 0 {
		return ""
	}
	ids := make([]string, len(segs))
	var need, ev int64
	for i, s := range segs {
		ids[i] = s.ID
		need = max(need, s.Need)
		ev = max(ev, s.EventBytes)
	}
	noun := "segment"
	if len(ids) > 1 {
		noun = "segments"
	}
	events := ""
	if ev > 0 {
		events = fmt.Sprintf(" (their events are about %s)", formatEventBytes(ev))
	}
	lim := ""
	if limit > 0 {
		lim = " (" + formatDecimal(limit) + ")"
	}
	return fmt.Sprintf("%s %s need about %s of memory to read%s, more than memory_limits.sealed_reads%s",
		noun, strings.Join(ids, ", "), formatDecimal(need), events, lim)
}

// formatDecimal formats bytes as DuckDB writes sizes: MB or GB.
func formatDecimal(n int64) string {
	if n >= 1e9 {
		return strings.TrimSuffix(fmt.Sprintf("%.1f", float64(n)/1e9), ".0") + "GB"
	}
	return fmt.Sprintf("%dMB", (n+999_999)/1_000_000)
}

func formatEventBytes(n int64) string {
	if n >= 1024 {
		return fmt.Sprintf("%dKB", (n+512)/1024)
	}
	return fmt.Sprintf("%dB", n)
}

// sealedReads is the executor's bounded-read state.
type sealedReads struct {
	opts SealedReadOptions
	pool *grantPool
	// matches is the match cache (#269).
	matches *matchCache
}

// SetSealedReads gives the executor its sealed-read pool. Without it
// (tests, other callers) sealed reads have no pool and no limit, as
// before #173. Startup removes what an earlier run left in TempDir; an
// error is one creating it again.
func (e *Executor) SetSealedReads(o SealedReadOptions) error {
	if o.Limit <= 0 {
		e.sealed = nil
		return nil
	}
	if o.SpillBytes <= 0 {
		o.SpillBytes = DefaultSpillBytes
	}
	if o.FirstWait <= 0 {
		o.FirstWait = defaultFirstWait
	}
	if o.MaxThreads <= 0 {
		o.MaxThreads = 1
	}
	if o.TempDir != "" {
		_ = os.RemoveAll(o.TempDir)
		if err := os.MkdirAll(o.TempDir, 0o755); err != nil {
			return fmt.Errorf("creating the sealed-read spill directory: %w", err)
		}
	}
	p := newGrantPool(o.Limit)
	p.obs = o.Observer
	e.sealed = &sealedReads{opts: o, pool: p, matches: newMatchCache(p, o.Limit)}
	return nil
}

// SealedReadLimit is L_read, 0 without a pool.
func (e *Executor) SealedReadLimit() int64 {
	if e.sealed == nil {
		return 0
	}
	return e.sealed.opts.Limit
}

// observer is the pool's observer, or nil.
func (e *Executor) observer() SealedReadObserver {
	if e.sealed == nil {
		return nil
	}
	return e.sealed.opts.Observer
}

// session is one request's sealed reader.
type session struct {
	e      *Executor
	mu     sync.Mutex
	conn   *duckdb.Connection
	queue  *poolQueue
	tmpDir string
	// granted is set once a statement of the request has had a grant:
	// later statements wait on the request's context alone.
	granted atomic.Bool
	// buildWaited is how long the request has waited on match-cache
	// builds of other requests, in nanoseconds (#269).
	buildWaited atomic.Int64
}

type sessionKey struct{}

// withSession returns ctx carrying a sealed reader for one request, and
// the function that closes it. A ctx that carries one keeps it, and the
// function does nothing.
func (e *Executor) withSession(ctx context.Context) (context.Context, func()) {
	if s, ok := ctx.Value(sessionKey{}).(*session); ok && s != nil && s.e == e {
		return ctx, func() {}
	}
	s := &session{e: e, queue: &poolQueue{}}
	return context.WithValue(ctx, sessionKey{}, s), s.close
}

func sessionFrom(ctx context.Context) *session {
	s, _ := ctx.Value(sessionKey{}).(*session)
	return s
}

func (s *session) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked()
}

// closeLocked closes the session's instance and removes its spill
// folder, with mu held; the next statement opens a new one.
func (s *session) closeLocked() {
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
	if s.tmpDir != "" {
		_ = os.RemoveAll(s.tmpDir)
		s.tmpDir = ""
	}
}

// reader opens the session's instance on first use. Called with mu held.
func (s *session) reader(ctx context.Context) (*duckdb.Connection, error) {
	if s.conn != nil {
		return s.conn, nil
	}
	sr := s.e.sealed
	if sr == nil {
		conn, err := duckdb.Open(ctx, "", "")
		if err != nil {
			return nil, fmt.Errorf("opening sealed reader: %w", err)
		}
		s.conn = conn
		return conn, nil
	}
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: duckdbBytes(sr.opts.Limit)})
	if err != nil {
		return nil, fmt.Errorf("opening sealed reader: %w", err)
	}
	if sr.opts.TempDir != "" {
		dir, err := os.MkdirTemp(sr.opts.TempDir, "read-")
		if err == nil {
			s.tmpDir = dir
			if _, err := conn.Conn().ExecContext(ctx, "SET temp_directory = '"+escapeSingleQuotes(filepath.Clean(dir))+"'"); err != nil {
				_ = conn.Close()
				return nil, fmt.Errorf("setting the spill folder: %w", err)
			}
		}
	}
	s.conn = conn
	return conn, nil
}

// duckdbBytes formats bytes for a DuckDB size setting, in KiB rounded up.
func duckdbBytes(n int64) string {
	return fmt.Sprintf("%dKiB", (n+1023)/1024)
}

// holdMode says how a sealed statement holds its segment.
type holdMode int

const (
	// holdStatement: the statement holds the segment after its grant
	// and re-reads its catalog row, skipping it once removed.
	holdStatement holdMode = iota
	// holdCaller: the caller holds the segment (an export).
	holdCaller
)

// stmtForm names a statement for the test hook.
type stmtForm string

const (
	formFullRow    stmtForm = "full_row"
	formKeys       stmtForm = "keys"
	formFetch      stmtForm = "fetch"
	formFacet      stmtForm = "facet"
	formFacets     stmtForm = "facets" // a request's facet statements on a segment, under one grant
	formApprox     stmtForm = "facet_approx"
	formCandidate  stmtForm = "facet_candidates"
	formHistogram  stmtForm = "histogram"
	formCount      stmtForm = "count"
	formExport     stmtForm = "export"
	formSample     stmtForm = "sample"
	formCountsFill stmtForm = "counts_fill" // #130
)

// sealedStmt is one statement on one sealed segment.
type sealedStmt struct {
	seg  catalog.Segment
	form stmtForm
	// agg marks an aggregation: at least the floor a thread. aggJSON
	// gives the floor only when the statement runs JSON over attributes
	// (a keys query with an unpromoted attribute filter, the sampler).
	agg     bool
	aggJSON bool
	// threadCap bounds the threads (1 for count and the sampler); 0 is
	// the host's CPUs.
	threadCap int
	// reads is the body columns the statement reads on a segment with
	// the given layout.
	reads func(Layout) readSet
	// stepReads, when set, is what each thread past the first decodes,
	// when that is less than reads (a full-row search decodes its select
	// list once, for the top rows); nil is reads.
	stepReads func(Layout) readSet
	hold      holdMode
	// sameFile, with holdStatement, skips the segment unless the
	// re-read row still names the file this key does (keys-first
	// search's fetch).
	sameFile string
	// wholePool runs the statement on one thread with the whole pool,
	// with no retry: the retry of a facet statement that ran out of
	// memory under a shared grant.
	wholePool bool
	// tried, when set, is told each try's grant and threads.
	tried func(grant int64, threads int)
	// limits, when set, is told each bounded try's memory_limit and
	// spill cap, in bytes, before run (a try without a pool is not).
	limits func(limit, spill int64)
	// granted, when set, runs after the grant and before the statement
	// with the segment as it is now, and may return a newer one or
	// errSegmentGone (an export's first hold).
	granted func(catalog.Segment) (catalog.Segment, error)
	// keep, when set, is offered a try's grant once its statement has
	// succeeded, with the segment still held, and reports whether it took
	// the grant over (the match cache keeping part of it, #269);
	// otherwise the grant is released.
	keep func(grant int64) bool
	// run runs the statement on conn and reports whether it handed
	// anything on; a failure after that is not retried.
	run func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (emitted bool, err error)
	// started, when set, reports whether the request has handed anything
	// on before the statement runs (an export's first byte), for a
	// failure the statement hook gives in its place.
	started func() bool
}

// StmtRecord is what the statement hook sees (tests).
type StmtRecord struct {
	Segment     string
	Form        string
	MemoryLimit int64 // the grant, bytes; 0 without a pool
	Limit       int64 // DuckDB's memory_limit: the grant, less a whole-pool retry's vectors
	Threads     int
	Need        int64
	Attempt     int
	Spill       int64 // max_temp_directory_size, bytes
}

// sealedStmtHook, when set, sees every sealed statement before it runs.
// Tests use it to record grants and force failures.
var sealedStmtHook func(StmtRecord) error

// errForcedOOM is what a test hook returns to make a statement run out
// of memory.
var errForcedOOM = errors.New("Out of Memory Error: forced by a test")

// isOOM reports whether err is DuckDB running out of memory.
func isOOM(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Out of Memory")
}

// runSealed runs st under the pool. A segment removed while the
// statement waited gives errSegmentGone; one too large for the pool a
// *TooLargeError; one that runs out of memory after its retry an
// *OutOfMemoryError.
//
// A statement on t threads is granted first + (t-1) × step: first is
// its one-thread need n (an aggregation's at least the floor), step what
// each further thread decodes: n, or for a full-row search the scan's
// need without the select list, which DuckDB decodes only for the top
// rows; a full-row search's first thread takes halfway between that and
// n. Whether a segment is too large is still judged by n.
// A statement that runs out of memory although nothing was handed on is
// retried once on one thread with the whole pool, waiting for it like
// any grant (the user's decision after the code review), unless its
// first try already had that.
func (e *Executor) runSealed(ctx context.Context, st sealedStmt) error {
	sess := sessionFrom(ctx)
	if sess == nil {
		var done func()
		ctx, done = e.withSession(ctx)
		defer done()
		sess = sessionFrom(ctx)
	}
	seg := st.seg
	attempt := 0
	retry := false
	if st.wholePool {
		attempt, retry = 1, true
	}
	for {
		f, err := e.footerOf(ctx, seg)
		if err != nil {
			return err
		}
		reads := st.reads(f.layout)
		n := f.need(reads)
		sr := e.sealed
		if sr == nil {
			return e.runUnbounded(ctx, sess, st, seg, f, n)
		}
		L := sr.opts.Limit
		if n > L {
			if o := sr.opts.Observer; o != nil {
				o.SealedReadSkipped("too_large")
			}
			return &TooLargeError{Segments: []TooLargeSegment{{ID: seg.ID, Need: n, EventBytes: f.eventBytes()}}, Limit: L}
		}
		first, step := n, n
		if st.stepReads != nil {
			// A full-row search decodes its select list only for the top
			// rows, so on two threads or more its first thread takes
			// halfway between the scan's need and n: the 32KB probe's
			// term search read at 704MiB on two threads where n is 656MiB
			// and the scan 463MiB. On one thread it takes n: step 0's 8KB
			// term search ran out at 128MB on one thread where halfway is
			// 127.5MiB (#173 review round 2).
			step = min(n, f.need(st.stepReads(f.layout)))
			first = (n + step) / 2
		}
		if st.agg || (st.aggJSON && reads.readsJSON()) {
			first = min(L, max(sr.opts.Floor, n))
		}
		threads := sr.opts.MaxThreads
		if st.threadCap > 0 {
			threads = min(threads, st.threadCap)
		}
		threads = max(min(threads, max(f.rowGroups, 1)), 1)
		if step > 0 {
			threads = min(threads, 1+int((L-first)/step))
		}
		// One thread is granted at least n (more than first only for a
		// full-row search).
		one := max(first, n)
		if retry {
			one, first, step, threads = L, L, 0, 1
		}
		maxWait := time.Duration(0)
		if !sess.granted.Load() {
			maxWait = sr.opts.FirstWait
		}
		t, err := sr.pool.acquireShape(ctx, sess.queue, one, first, step, threads, maxWait)
		if err != nil {
			if errors.Is(err, errPoolBusy) {
				return ErrSealedReadsBusy
			}
			return err
		}
		sess.granted.Store(true)
		grant := grantBytes(one, first, step, t)
		res := e.attemptSealed(ctx, sess, st, seg, f, grant, t, n, attempt)
		switch {
		case res.rewait:
			// The file changed while the statement waited and needs more
			// than its grant: wait again for the new need.
			seg = res.seg
			continue
		case res.err == nil:
			return nil
		case !isOOM(res.err):
			return res.err
		}
		cur := res.seg
		if attempt == 0 && !res.emitted && (grant != L || t != 1) {
			if o := sr.opts.Observer; o != nil {
				o.SealedReadOutOfMemory(true)
			}
			e.logger.Warn("sealed read ran out of memory; retrying on one thread with the whole pool",
				"segment", cur.ID, "memory_limit", grant, "threads", t, "need", n, "retry_memory_limit", L)
			attempt++
			retry = true
			seg = cur
			// The first statement's grant is gone; the retry waits on
			// the request's context.
			continue
		}
		if o := sr.opts.Observer; o != nil {
			o.SealedReadOutOfMemory(false)
		}
		e.logger.Warn("sealed read ran out of memory", "segment", cur.ID, "memory_limit", grant,
			"threads", t, "need", n, "message", f.chunks[colMessage], "raw", f.chunks[colRaw], "attributes", f.chunks[colAttributes])
		if res.emitted {
			return fmt.Errorf("segment %s: %w", cur.ID, &OutOfMemoryError{Segment: cur.ID, Limit: L, DiskFull: !e.spillAllowed()})
		}
		return &OutOfMemoryError{Segment: cur.ID, Limit: L, DiskFull: !e.spillAllowed()}
	}
}

// attemptResult is one try of a sealed statement.
type attemptResult struct {
	seg     catalog.Segment // the segment as the statement saw it
	emitted bool
	err     error
	// rewait: the segment's file changed under the id and needs more
	// than the grant; seg is the new row.
	rewait bool
}

// attemptSealed is one try of st with a grant already taken: it holds
// the segment (holdStatement), re-checks its row and file, runs the
// granted callback and the statement. The grant and the segment hold are
// released when it returns, a panic included (#173 review finding 1).
func (e *Executor) attemptSealed(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, grant int64, t int, n int64, attempt int) (res attemptResult) {
	sr := e.sealed
	release := func() {}
	defer func() {
		// The match cache keeps its bytes while the segment is still
		// held, so a removal waits for the entry and then drops it.
		if st.keep == nil || res.err != nil || res.rewait || !st.keep(grant) {
			sr.pool.release(grant)
		}
		release()
	}()
	res.seg = seg
	cur := seg
	if st.hold == holdStatement {
		release = e.acquireSegment(seg.ID)
		row, err := e.cat.GetSegment(ctx, seg.ID)
		if err != nil || !row.LocalPath.Valid || row.LocalPath.String == "" {
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				res.err = err
				return res
			}
			res.err = errSegmentGone
			return res
		}
		cur = row
		res.seg = cur
		key, kerr := footerKey(cur)
		if kerr != nil {
			if os.IsNotExist(kerr) {
				kerr = errSegmentGone
			}
			res.err = kerr
			return res
		}
		if st.sameFile != "" && key != st.sameFile {
			// Another file under the id: the keys came from the old
			// one, so the segment is skipped as removed.
			res.err = errSegmentGone
			return res
		}
		if key != f.key {
			nf, rewait, err := e.refooter(ctx, st, cur, grant, t)
			if err != nil || rewait {
				res.err, res.rewait = err, rewait
				return res
			}
			f = nf
		}
	}
	if st.granted != nil {
		c, err := st.granted(cur)
		if err != nil {
			res.err = err
			return res
		}
		cur = c
		res.seg = cur
		if st.hold == holdCaller {
			// The caller's hold came now: read the footer again if the
			// file under the id is not the one it was read from.
			if key, kerr := footerKey(cur); kerr == nil && key != f.key {
				nf, rewait, err := e.refooter(ctx, st, cur, grant, t)
				if err != nil || rewait {
					res.err, res.rewait = err, rewait
					return res
				}
				f = nf
			}
		}
	}
	if st.tried != nil {
		st.tried(grant, t)
	}
	res.emitted, res.err = e.execBounded(ctx, sess, st, cur, f, grant, t, n, attempt)
	return res
}

// refooter reads the footer of the file now under cur's id. rewait is
// set when that file needs more than grant on t threads.
func (e *Executor) refooter(ctx context.Context, st sealedStmt, cur catalog.Segment, grant int64, t int) (*footer, bool, error) {
	nf, err := e.footerOf(ctx, cur)
	if err != nil {
		return nil, false, err
	}
	if nn := nf.need(st.reads(nf.layout)); int64(t)*nn > grant {
		return nil, true, nil
	}
	return nf, false, nil
}

// spillAllowed reports whether statements may spill now.
func (e *Executor) spillAllowed() bool {
	if e.sealed == nil || e.sealed.opts.SpillAllowed == nil {
		return true
	}
	return e.sealed.opts.SpillAllowed()
}

// execBounded sets the statement's limits on the session's instance and
// runs it.
func (e *Executor) execBounded(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, grant int64, threads int, n int64, attempt int) (bool, error) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	db, err := sess.reader(ctx)
	if err != nil {
		return false, err
	}
	conn := db.Conn()
	sr := e.sealed
	spill := sr.opts.SpillBytes * grant / sr.opts.Limit
	if !e.spillAllowed() {
		spill = 0
	}
	// A retry with the whole pool leaves its string vectors, which DuckDB
	// allocates outside memory_limit, room within the pool.
	// Only when that still leaves more than the first try's need.
	limit := grant
	if attempt > 0 && threads == 1 && grant == sr.opts.Limit {
		if l := grant - f.vectors(st.reads(f.layout)); l > n {
			limit = l
		}
	}
	for _, q := range []string{
		"SET memory_limit = '" + duckdbBytes(limit) + "'",
		fmt.Sprintf("SET threads = %d", threads),
		"SET max_temp_directory_size = '" + duckdbBytes(spill) + "'",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return false, fmt.Errorf("setting sealed read limits: %w", err)
		}
	}
	if st.limits != nil {
		st.limits(limit, spill)
	}
	if sealedStmtHook != nil {
		if err := sealedStmtHook(StmtRecord{Segment: seg.ID, Form: string(st.form), MemoryLimit: grant, Limit: limit, Threads: threads, Need: n, Attempt: attempt, Spill: spill}); err != nil {
			return st.started != nil && st.started(), err
		}
	}
	return st.run(ctx, conn, seg, f)
}

// runUnbounded runs st without a pool, as before #173: the session's
// instance with no limit set.
func (e *Executor) runUnbounded(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, n int64) error {
	release := func() {}
	if st.hold == holdStatement {
		release = e.acquireSegment(seg.ID)
		row, err := e.cat.GetSegment(ctx, seg.ID)
		if err != nil || !row.LocalPath.Valid || row.LocalPath.String == "" {
			release()
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			return errSegmentGone
		}
		if st.sameFile != "" {
			if key, _ := footerKey(row); key != st.sameFile {
				release()
				return errSegmentGone
			}
		}
		seg = row
	}
	defer release()
	if st.granted != nil {
		c, err := st.granted(seg)
		if err != nil {
			return err
		}
		seg = c
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	db, err := sess.reader(ctx)
	if err != nil {
		return err
	}
	if sealedStmtHook != nil {
		if err := sealedStmtHook(StmtRecord{Segment: seg.ID, Form: string(st.form), Need: n}); err != nil {
			return err
		}
	}
	_, err = st.run(ctx, db.Conn(), seg, f)
	return err
}

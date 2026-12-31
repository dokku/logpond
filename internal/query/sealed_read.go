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
	Limit    int64 // L_read, or the open segment's memory limit
	DiskFull bool  // the disk had no room to spill
	// Open is set for a statement on an open segment (#394), which
	// runs under memory_limits.duckdb; Limit is 0 where that could not
	// be read.
	Open bool
	// Sealing is set with Open for a segment that was sealing, or was
	// gone, when the statement failed: its statement ran on the seal's
	// reader, whose memory memory_limits.duckdb does not set.
	Sealing bool
}

func (e *OutOfMemoryError) Error() string {
	if e.Open && e.Sealing {
		had := ""
		if e.Limit > 0 {
			had = "the " + formatDecimal(e.Limit) + " "
		}
		return fmt.Sprintf("the query needs more memory than %sa search gets on segment %s while it is sealed; try again once it is sealed, or narrow the search", had, e.Segment)
	}
	if e.Open {
		limit := ""
		if e.Limit > 0 {
			limit = " (" + formatDecimal(e.Limit) + ")"
		}
		return fmt.Sprintf("the query needs more memory than memory_limits.duckdb%s allows on the open segment %s; raise memory_limits.duckdb or narrow the search", limit, e.Segment)
	}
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
	// replaySpill is what sealing segments' readers hold spilled from
	// their WAL replays (#209), taken out of S_spill before it is shared.
	replaySpill atomic.Int64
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
	e.sealed.matches.log = e.logger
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
	// openRead is the open segment the request last ran a statement
	// on (openOOM).
	openRead atomic.Pointer[string]

	// The instance's parsed footers (#304), under mu. parsed maps each
	// file's path to the key it was parsed from; parsedBytes is the sum
	// of their parsed sizes, which res holds in the pool. gen counts the
	// instance's closes; closed is set once the request has ended.
	parsed      map[string]parsedFile
	parsedBytes int64
	gen         uint64
	closed      bool
	res         poolReservation
	// running is set, under mu, while a statement runs on the instance;
	// giveBackWanted when the pool asked for res and could not take the
	// lock (sessionGiveBack.go).
	running        atomic.Bool
	giveBackWanted atomic.Bool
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
	s.res.owner = s
	return context.WithValue(ctx, sessionKey{}, s), s.close
}

func sessionFrom(ctx context.Context) *session {
	s, _ := ctx.Value(sessionKey{}).(*session)
	return s
}

// close ends the request's reader: its instance, its reservation and
// its spill folder.
func (s *session) close() {
	s.mu.Lock()
	s.closed = true
	s.closeInstanceLocked("")
	if s.tmpDir != "" {
		_ = os.RemoveAll(s.tmpDir)
		s.tmpDir = ""
	}
	s.unlock()
}

// SealedDisabledOptimizers is the DuckDB planner passes every sealed
// read runs without, the executor's and logpond read's (#305).
const SealedDisabledOptimizers = "join_order,statistics_propagation"

// sealedDisabledOptimizersValue is what the executor sets; a test
// changes it to make the setting fail.
var sealedDisabledOptimizersValue = SealedDisabledOptimizers

// sealedOptimizersOff turns the passes off on sealed reads; tests turn
// it off to compare with main's plans.
var sealedOptimizersOff = true

// reader opens the session's instance on first use, with its footer
// cache on, the planner passes off and the request's spill folder, made on the first open and
// kept until the request ends. A setting that fails closes the instance
// it opened. Called with mu held.
func (s *session) reader(ctx context.Context) (*duckdb.Connection, error) {
	if s.conn != nil {
		return s.conn, nil
	}
	sr := s.e.sealed
	var conn *duckdb.Connection
	var err error
	if sr == nil {
		conn, err = duckdb.OpenWith(ctx, "", duckdb.OpenOptions{LazyFunctions: true})
	} else {
		conn, err = duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: duckdbBytes(sr.opts.Limit), LazyFunctions: true})
	}
	if err != nil {
		return nil, fmt.Errorf("opening sealed reader: %w", err)
	}
	// A file's footer is parsed once per instance (#304): the session
	// keeps the file's key and closes the instance when it changes.
	if _, err := conn.Conn().ExecContext(ctx, "SET parquet_metadata_cache = true"); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("turning the footer cache on: %w", err)
	}
	// file_row_number's statistics and offsets cost a loop over every
	// earlier row group in these two passes, so planning grew with the
	// square of a file's groups (#305). filter_pushdown stays on: the
	// scan's row-group pruning needs it.
	if sealedOptimizersOff {
		if _, err := conn.Conn().ExecContext(ctx, "SET disabled_optimizers = '"+sealedDisabledOptimizersValue+"'"); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("turning planner passes off: %w", err)
		}
	}
	if sr != nil && sr.opts.TempDir != "" {
		if s.tmpDir == "" {
			if dir, err := os.MkdirTemp(sr.opts.TempDir, "read-"); err == nil {
				s.tmpDir = dir
			}
		}
		if s.tmpDir != "" {
			if _, err := conn.Conn().ExecContext(ctx, "SET temp_directory = '"+escapeSingleQuotes(filepath.Clean(s.tmpDir))+"'"); err != nil {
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
	// noKeep: the statement's session ends after it, so its instance
	// keeps no footer it parses (#304).
	noKeep bool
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
	// buffered is set when run hands nothing on before it has ended, so
	// that a file in doubt is read again whatever started says (#425).
	buffered bool
	// where, when set, is exactly the WHERE the statement's SQL runs on
	// a file with the given layout. A file its rule rules out is not
	// read: skipped is called instead (#305).
	where func(Layout) (Compiled, error)
	// skipped, when set, leaves the state a run that found no row
	// leaves, for the file f.
	skipped func(f *footer)
	// failed is set once the file's data failed the statement, recast
	// once it was to run again with attributes cast (#425), and resplit
	// once it was to run again on a file that is not whole lines only
	// (#394).
	failed, recast, resplit bool
}

// ruleSkips turns skipping ruled-out files on; tests turn it off to
// compare with reading them.
var ruleSkips = true

// ruledOut reports whether st's WHERE rules out the file f describes.
func (st *sealedStmt) ruledOut(f *footer) bool {
	if !ruleSkips || st.where == nil || f.stats == nil {
		return false
	}
	w, err := st.where(f.layout)
	if err != nil {
		return false // the statement reports it
	}
	return w.RuledOut(f.stats)
}

// skip ends st on a ruled-out file as a run that found no row does.
func (st *sealedStmt) skip(f *footer) {
	if st.skipped != nil {
		st.skipped(f)
	}
}

// ruledOutNow reports whether st can skip seg's file f before its
// grant: the rule rules f out, and f is still the file under the id
// (and the one st's positions came from), so the statement would have
// read it. A file that changed is left to the statement, which reads
// the new one and checks its rule after the grant. It reads the row
// without holding the segment: nothing is read from the file, and an
// export already holds it (a second hold could wait on a remover that
// waits on the first).
func (e *Executor) ruledOutNow(ctx context.Context, st *sealedStmt, seg catalog.Segment, f *footer) bool {
	if !st.ruledOut(f) {
		return false
	}
	if e.cat == nil {
		return true
	}
	row, err := e.cat.GetSegment(ctx, seg.ID)
	if err != nil || !row.LocalPath.Valid || row.LocalPath.String == "" {
		return false
	}
	key, err := footerKey(row)
	if err != nil || key != f.key {
		return false
	}
	return st.sameFile == "" || st.sameFile == key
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
	// Footer is the file's footer on disk, bytes (#304).
	Footer int64
	// FooterState is "first" when the statement parses its file in its
	// instance, and empty when the file was parsed already (#304).
	FooterState string
	// Avail is what the pool had for the grant: free and held bytes, the
	// bytes given back for it included; 0 without a pool.
	Avail int64
	// The shape the grant was asked for: the first thread's bytes, each
	// further thread's, one thread's, and the most threads (#304).
	First, Step, One int64
	// Peak is the shape's one-thread boundary peak with the footer, 0
	// when it has none (#359).
	Peak       int64
	MaxThreads int
}

// sealedStmtHook, when set, sees every sealed statement before it runs.
// Tests use it to record grants and force failures.
var sealedStmtHook func(StmtRecord) error

// grantPeaks turns the boundary peak in grants on (#359); tests turn it
// off for the shapes from before it.
var grantPeaks = true

// StmtDone is what the statement-done hook sees (tests and the
// measurement harness): a sealed statement's form, threads, DuckDB
// memory_limit, try, time and error, after it ran. A request's shared
// facet queries are each reported with the form of the query (#359).
type StmtDone struct {
	Segment, Form string
	Threads       int
	Limit         int64
	Attempt       int
	Duration      time.Duration
	Err           error
}

// sealedStmtDoneHook, when set, sees every sealed statement after it
// ran, before its grant is released; a shared facet query is reported
// as it ends, with Threads and Limit 0.
var sealedStmtDoneHook func(StmtDone)

// oomLine is the first line of a DuckDB out-of-memory error, without its
// list of possible solutions, for the warnings.
func oomLine(err error) string {
	msg := err.Error()
	if i := strings.IndexByte(msg, '\n'); i >= 0 {
		msg = msg[:i]
	}
	return msg
}

// openQuery is e.active's QueryActive, noted on the request.
func (e *Executor) openQuery(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	if err := noteOpenRead(ctx, id); err != nil {
		return nil, false, err
	}
	return e.active.QueryActive(ctx, id, sqlText, args...)
}

// noteOpenRead notes on the request that a statement is about to run
// on the open segment id; its error is a test's.
func noteOpenRead(ctx context.Context, id string) error {
	if s := sessionFrom(ctx); s != nil {
		s.openRead.Store(&id)
	}
	if openStmtHook != nil {
		return openStmtHook(id)
	}
	return nil
}

// openStmtHook, when set, runs before every statement on an open
// segment but a facet's (tests).
var openStmtHook func(segment string) error

// openOOM names a request's out-of-memory error from a statement on an
// open segment (#394): a filter on raw builds each line it checks, and
// with messages large enough the open segment's memory limit does not
// hold them. A sealed statement's own is named by runSealed, and a
// facet's is the facet's alone (its values are left out), so what
// reaches a request's end unnamed came from the open segment the
// request last read. err goes to the log: its text holds SQL.
func (e *Executor) openOOM(ctx context.Context, err error) error {
	return e.openOOMOf(ctx, sessionFrom(ctx), err)
}

// openOOMOf is openOOM for the request whose session is s.
func (e *Executor) openOOMOf(ctx context.Context, s *session, err error) error {
	if !isOOM(err) || errors.Is(err, ErrSealedReadOutOfMemory) || s == nil || s.openRead.Load() == nil {
		return err
	}
	id := *s.openRead.Load()
	// The request's context may be over, and the segment may be gone.
	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	limit, open, lerr := e.openLimit(lctx, id)
	cancel()
	// A segment that is sealing reads on the seal's reader, under a
	// grant that follows the event size; one that is gone was sealed
	// since.
	sealing := lerr == nil && !open
	if s, ok := e.active.(activeSealer); ok && lerr == nil && open {
		sealing = s.SealingRead(id)
	}
	if lerr != nil || !open {
		limit = 0
	}
	e.logger.Warn("a statement on an open segment ran out of memory", "segment", id, "sealing", sealing, "memory_limit", limit, "error", oomLine(err))
	return &OutOfMemoryError{Segment: id, Limit: limit, Open: true, Sealing: sealing}
}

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
		// A file the statement's own WHERE rules out is not read: no
		// grant, no instance, and no too-large check (#305).
		if e.ruledOutNow(ctx, &st, seg, f) {
			st.skip(f)
			return nil
		}
		reads := st.reads(f.layout)
		n := f.need(reads)
		sr := e.sealed
		if sr == nil {
			emitted, err := e.runUnbounded(ctx, sess, st, seg, f, n)
			if st.again(err, emitted && !st.buffered) {
				continue
			}
			return readError(err)
		}
		L := sr.opts.Limit
		if f.tooLarge(n, L) {
			if o := sr.opts.Observer; o != nil {
				o.SealedReadSkipped("too_large")
			}
			return &TooLargeError{Segments: []TooLargeSegment{{ID: seg.ID, Need: f.readNeed(n), EventBytes: f.eventBytes()}}, Limit: L}
		}
		reserved := sess.shapeFooter(seg.LocalPath.String, f)
		shape := e.sealedShape(st, f, reads, n, retry)
		maxWait := time.Duration(0)
		if !sess.granted.Load() {
			maxWait = sr.opts.FirstWait
		}
		opts := acquireOpts{maxWait: maxWait, self: &sess.res}
		if reserved > 0 {
			// A request holding parsed footers never waits with them: it
			// is granted at once on as many threads as without them, or
			// drops them and waits like any statement (#304).
			opts.noWait = true
			opts.drop = shape
		}
		t, avail, err := sr.pool.acquireWith(ctx, sess.queue, shape, opts)
		if errors.Is(err, errPoolWouldWait) {
			sess.mu.Lock()
			sess.closeInstanceLocked(closeDrop)
			sess.unlock()
			continue
		}
		if err != nil {
			if errors.Is(err, errPoolBusy) {
				return ErrSealedReadsBusy
			}
			return err
		}
		sess.granted.Store(true)
		grant := shape.bytes(t)
		res := e.attemptSealed(ctx, sess, st, seg, f, grant, t, n, attempt, grantInfo{avail: avail, shape: shape})
		switch {
		case res.rewait:
			// The file changed while the statement waited and needs more
			// than its grant: wait again for the new need.
			seg = res.seg
			continue
		case res.err == nil:
			return nil
		case st.again(res.err, res.emitted && !st.buffered):
			// The file's data is in doubt, or attributes is cast now (#425).
			seg = res.seg
			continue
		case !isOOM(res.err) || errors.As(res.err, new(errReadAgain)):
			return readError(res.err)
		}
		cur := res.seg
		if attempt == 0 && !res.emitted && (grant != L || t != 1) {
			if o := sr.opts.Observer; o != nil {
				o.SealedReadOutOfMemory(true)
			}
			e.logger.Warn("sealed read ran out of memory; retrying on one thread with the whole pool",
				"segment", cur.ID, "memory_limit", grant, "threads", t, "need", n, "retry_memory_limit", L, "error", oomLine(res.err))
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
			"threads", t, "need", n, "message", f.chunks[colMessage], "raw", f.chunks[colRaw], "attributes", f.chunks[colAttributes],
			"error", oomLine(res.err))
		if res.emitted {
			return fmt.Errorf("segment %s: %w", cur.ID, &OutOfMemoryError{Segment: cur.ID, Limit: L, DiskFull: !e.spillAllowed()})
		}
		return &OutOfMemoryError{Segment: cur.ID, Limit: L, DiskFull: !e.spillAllowed()}
	}
}

// sealedShape is st's grant shape on f for need n, with the footer in
// its first thread (#304), or the whole pool on one thread for a retry.
func (e *Executor) sealedShape(st sealedStmt, f *footer, reads readSet, n int64, retry bool) poolShape {
	sr := e.sealed
	L := sr.opts.Limit
	if retry {
		return poolShape{one: L, first: L, step: 0, threads: 1}
	}
	// DuckDB reads the footer under memory_limit; its parsed copy is
	// outside it, and counted only once the request keeps it.
	F := f.footerBytes
	first, step := n+F, n
	if st.stepReads != nil {
		// A full-row search decodes its select list only for the top
		// rows, so on two threads or more its first thread takes
		// halfway between the scan's need and n: the 32KB probe's
		// term search read at 704MiB on two threads where n is 656MiB
		// and the scan 463MiB. On one thread it takes n: step 0's 8KB
		// term search ran out at 128MB on one thread where halfway is
		// 127.5MiB (#173 review round 2).
		step = min(n, f.need(st.stepReads(f.layout)))
		first = (n+step)/2 + F
	}
	if st.agg || (st.aggJSON && reads.readsJSON()) {
		first = min(L, max(sr.opts.Floor, n)+F)
	}
	threads := sr.opts.MaxThreads
	if st.threadCap > 0 {
		threads = min(threads, st.threadCap)
	}
	threads = max(min(threads, max(f.rowGroups, 1)), 1)
	if step > 0 {
		threads = max(min(threads, 1+int((L-first)/step)), 1)
	}
	// One thread is granted at least n and the footer (more than first
	// only for a full-row search).
	one := min(L, max(first, n+F))
	s := poolShape{one: one, first: first, step: step, threads: threads}
	// A filter statement whose boundary peak is over n is granted that
	// peak on one thread and the peak plus each further thread's need
	// less the base on more (#359). A full-row search's further threads
	// read message and raw only as filters (stepReads) but are left
	// without it: none ran out of memory in #322's or #359's runs.
	if p := f.peak(reads); p > 0 && grantPeaks {
		s.peak = min(L, p+F)
		for s.threads > 1 && s.bytes(s.threads) > L {
			s.threads--
		}
	}
	return s
}

// grantInfo is what the pool had for a grant and the shape it was
// granted for, for the statement record.
type grantInfo struct {
	avail int64
	shape poolShape
}

// attemptResult is one try of a sealed statement.
type attemptResult struct {
	seg     catalog.Segment // the segment as the statement saw it
	emitted bool
	err     error
	// rewait: the segment's file changed under the id and needs more
	// than the grant; seg is the new row.
	rewait bool
	// skipped: the file now under the id is ruled out (#305).
	skipped bool
}

// grantedHook, when set by a test, runs in a try once its grant is
// taken, before the segment's row is read again.
var grantedHook func(seg catalog.Segment)

// attemptSealed is one try of st with a grant already taken: it holds
// the segment (holdStatement), re-checks its row and file, runs the
// granted callback and the statement. The grant and the segment hold are
// released when it returns, a panic included (#173 review finding 1).
func (e *Executor) attemptSealed(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, grant int64, t int, n int64, attempt int, gi grantInfo) (res attemptResult) {
	sr := e.sealed
	release := func() {}
	defer func() {
		// The match cache keeps its bytes while the segment is still
		// held, so a removal waits for the entry and then drops it.
		if st.keep == nil || res.err != nil || res.rewait || res.skipped || !st.keep(grant) {
			sr.pool.release(grant)
		}
		release()
	}()
	res.seg = seg
	cur := seg
	if grantedHook != nil {
		grantedHook(seg)
	}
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
			nf, nn, rewait, err := e.refooter(ctx, st, cur, grant, t, attempt)
			if err != nil || rewait {
				res.err, res.rewait = err, rewait
				return res
			}
			f, n = nf, nn
			if st.ruledOut(f) {
				st.skip(f)
				res.skipped = true
				return res
			}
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
				nf, nn, rewait, err := e.refooter(ctx, st, cur, grant, t, attempt)
				if err != nil || rewait {
					res.err, res.rewait = err, rewait
					return res
				}
				f, n = nf, nn
				if st.ruledOut(f) {
					st.skip(f)
					res.skipped = true
					return res
				}
			}
		}
	}
	if st.tried != nil {
		st.tried(grant, t)
	}
	stat := statKey(cur.LocalPath.String)
	res.emitted, res.err = e.execBounded(ctx, sess, st, cur, f, grant, t, n, attempt, gi)
	res.err = e.judgeRead(ctx, sess, st, cur, f, stat, res.err)
	return res
}

// refooter reads the footer of the file now under cur's id, with its
// need. rewait is set when that file is too large or its shape needs
// more than grant on t threads.
func (e *Executor) refooter(ctx context.Context, st sealedStmt, cur catalog.Segment, grant int64, t int, attempt int) (*footer, int64, bool, error) {
	nf, err := e.footerOf(ctx, cur)
	if err != nil {
		return nil, 0, false, err
	}
	L := e.sealed.opts.Limit
	reads := st.reads(nf.layout)
	nn := nf.need(reads)
	if nf.tooLarge(nn, L) {
		return nil, 0, true, nil
	}
	retry := attempt > 0 && t == 1 && grant == L
	if s := e.sealedShape(st, nf, reads, nn, retry); s.bytes(t) > grant {
		return nil, 0, true, nil
	}
	return nf, nn, false, nil
}

// spillShare is a statement's share of the spill for a grant of grant
// bytes: S_spill, less what sealing readers' WAL replays hold (#209),
// in proportion to the grant's share of L_read; 0 when no spill is
// allowed.
func (e *Executor) spillShare(grant int64) int64 {
	sr := e.sealed
	if !e.spillAllowed() {
		return 0
	}
	return max(0, sr.opts.SpillBytes-sr.replaySpill.Load()) * grant / sr.opts.Limit
}

// spillAllowed reports whether statements may spill now.
func (e *Executor) spillAllowed() bool {
	if e.sealed == nil || e.sealed.opts.SpillAllowed == nil {
		return true
	}
	return e.sealed.opts.SpillAllowed()
}

// lineFunction gives the session's instance the function that rebuilds a
// line, when st filters on raw in a version 2 file (#394). The instance
// is opened without it: registering it costs every request, and only a
// filter on raw calls it. A filter's reads count its conditions
// (segmentWhere.reads), which the statement's memory is sized by too.
func lineFunction(ctx context.Context, db *duckdb.Connection, st sealedStmt, f *footer) error {
	if st.reads(f.layout)[colLines] == 0 {
		return nil
	}
	if err := db.Functions(ctx); err != nil {
		return fmt.Errorf("registering %s: %w", duckdb.MaskFunction, err)
	}
	return nil
}

// execBounded sets the statement's limits on the session's instance and
// runs it.
func (e *Executor) execBounded(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, grant int64, threads int, n int64, attempt int, gi grantInfo) (emitted bool, err error) {
	sess.mu.Lock()
	defer sess.unlock()
	path := seg.LocalPath.String
	parsed := sess.beforeRunLocked(path, f)
	db, err := sess.reader(ctx)
	if err != nil {
		return false, err
	}
	if err := lineFunction(ctx, db, st, f); err != nil {
		return false, err
	}
	conn := db.Conn()
	sr := e.sealed
	spill := e.spillShare(grant)
	limit := grant
	if threads == 1 && grant == sr.opts.Limit {
		limit = f.vectorRoom(limit, st.reads(f.layout), n)
	}
	for _, q := range []string{
		"SET memory_limit = '" + duckdbBytes(limit) + "'",
		fmt.Sprintf("SET threads = %d", threads),
		"SET max_temp_directory_size = '" + duckdbBytes(spill) + "'",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			sess.closeInstanceLocked(closeSetFailed)
			return false, fmt.Errorf("setting sealed read limits: %w", err)
		}
	}
	if st.limits != nil {
		st.limits(limit, spill)
	}
	gen := sess.gen
	if sealedStmtHook != nil {
		rec := StmtRecord{Segment: seg.ID, Form: string(st.form), MemoryLimit: grant, Limit: limit, Threads: threads, Need: n, Attempt: attempt, Spill: spill,
			Footer: f.footerBytes, Avail: gi.avail, First: gi.shape.first, Step: gi.shape.step, One: gi.shape.one, Peak: gi.shape.peak, MaxThreads: gi.shape.threads}
		if !parsed {
			rec.FooterState = "first"
		}
		if err := sealedStmtHook(rec); err != nil {
			sess.afterRunLocked(ctx, path, f, parsed, false, !st.noKeep, err, gen)
			return st.started != nil && st.started(), err
		}
	}
	start := time.Now()
	sess.runLocked(func() { emitted, err = st.run(ctx, conn, seg, f) })
	sess.afterRunLocked(ctx, path, f, parsed, true, !st.noKeep, err, gen)
	if sealedStmtDoneHook != nil {
		sealedStmtDoneHook(StmtDone{Segment: seg.ID, Form: string(st.form), Threads: threads, Limit: limit, Attempt: attempt, Duration: time.Since(start), Err: err})
	}
	return emitted, err
}

// runUnbounded runs st without a pool, as before #173: the session's
// instance with no limit set.
func (e *Executor) runUnbounded(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, n int64) (emitted bool, err error) {
	release := func() {}
	if st.hold == holdStatement {
		release = e.acquireSegment(seg.ID)
		row, err := e.cat.GetSegment(ctx, seg.ID)
		if err != nil || !row.LocalPath.Valid || row.LocalPath.String == "" {
			release()
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return false, err
			}
			return false, errSegmentGone
		}
		key, kerr := footerKey(row)
		if kerr != nil {
			release()
			if os.IsNotExist(kerr) {
				return false, errSegmentGone
			}
			return false, kerr
		}
		if st.sameFile != "" && key != st.sameFile {
			release()
			return false, errSegmentGone
		}
		seg = row
		if key != f.key {
			// Another file under the id since the footer was read: read
			// its footer, so f describes the file the statement reads.
			nf, err := e.footerOf(ctx, seg)
			if err != nil {
				release()
				return false, err
			}
			f, n = nf, nf.need(st.reads(nf.layout))
			if st.ruledOut(f) {
				release()
				st.skip(f)
				return false, nil
			}
		}
	}
	defer release()
	if st.granted != nil {
		c, err := st.granted(seg)
		if err != nil {
			return false, err
		}
		seg = c
	}
	stat := statKey(seg.LocalPath.String)
	emitted, err = e.execUnbounded(ctx, sess, st, seg, f, n)
	return emitted, e.judgeRead(ctx, sess, st, seg, f, stat, err)
}

// execUnbounded runs st on the session's instance without limits.
func (e *Executor) execUnbounded(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, n int64) (emitted bool, err error) {
	sess.mu.Lock()
	defer sess.unlock()
	path := seg.LocalPath.String
	parsed := sess.beforeRunLocked(path, f)
	if !parsed {
		if p := parsedFooterBytes(f.footerBytes); sess.parsedBytes > 0 && sess.parsedBytes+p > e.footerBudget() {
			sess.closeInstanceLocked(closeRecycle)
		}
	}
	db, err := sess.reader(ctx)
	if err != nil {
		return emitted, err
	}
	if err := lineFunction(ctx, db, st, f); err != nil {
		return emitted, err
	}
	gen := sess.gen
	if sealedStmtHook != nil {
		if err := sealedStmtHook(StmtRecord{Segment: seg.ID, Form: string(st.form), Need: n, Footer: f.footerBytes}); err != nil {
			sess.afterRunLocked(ctx, path, f, parsed, false, !st.noKeep, err, gen)
			return emitted, err
		}
	}
	sess.runLocked(func() { emitted, err = st.run(ctx, db.Conn(), seg, f) })
	sess.afterRunLocked(ctx, path, f, parsed, true, !st.noKeep, err, gen)
	return emitted, err
}

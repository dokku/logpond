package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Histograms from stored counts (#130). A sealed segment's events are
// counted per minute and level when it seals, or the first time a
// histogram needs them, and kept in the catalog. A histogram with no
// free text and either no filter or one on level alone, at whole-minute
// buckets, adds up those counts for the minutes wholly inside its range
// and reads a sealed file only for the minute at each end of the range
// that is partly inside it. The open segment is read as before, and so
// is every segment of any other histogram.

const (
	minuteMs = int64(60_000)
	minuteUs = int64(60_000_000)

	// maxRefusedFills bounds the fills remembered as refused.
	maxRefusedFills = 4096

	// Histogram paths a sealed segment takes, for the observer.
	HistogramPathCounts  = "counts"  // answered from stored counts
	HistogramPathFilled  = "filled"  // counted from its file, then stored
	HistogramPathScanned = "scanned" // read as before #130
	HistogramPathEdge    = "edge"    // an edge-minute statement beside counts
)

// HistogramObserver is told the path each sealed segment of a histogram
// took.
type HistogramObserver interface {
	ObserveHistogramSegment(path string)
}

// SetHistogramObserver sets the observer of histogram segment paths.
func (e *Executor) SetHistogramObserver(o HistogramObserver) {
	e.hcounts.mu.Lock()
	e.hcounts.obs = o
	e.hcounts.mu.Unlock()
}

// storedCountsOff turns stored counts off (tests compare both paths).
var storedCountsOff atomic.Bool

// maxLevelUnion bounds the level values one request evaluates its
// filter over; past it the request reads every segment as before.
var maxLevelUnion = 1024

// histCounts is the executor's stored-counts state.
type histCounts struct {
	mu           sync.Mutex
	obs          HistogramObserver
	fills        map[fillKey]*fillCall
	refused      map[fillKey]struct{}
	refusedOrder []fillKey
	levels       levelEval
	// fillCtx is the context fills run on, cancelled by close; running
	// fills are counted by fillWG, which close waits for.
	fillCtx    context.Context
	fillCancel context.CancelFunc
	fillWG     sync.WaitGroup
	closed     bool
}

// fillKey names one file of one segment: a re-import that keeps the
// file but corrects the row count is a different key.
type fillKey struct {
	id, sha string
	rows    int64
}

type fillCall struct {
	done chan struct{}
	sc   catalog.SegmentCounts
	err  error
	// granted is set when the fill's statement took a grant from the
	// sealed-read pool itself; a fill that started as granted but failed
	// before a grant leaves it unset.
	granted bool
	// waiters counts the requests that waited for it, under mu.
	waiters int
}

func (h *histCounts) observe(path string) {
	h.mu.Lock()
	o := h.obs
	h.mu.Unlock()
	if o != nil {
		o.ObserveHistogramSegment(path)
	}
}

// close drops what the stored-counts state holds: the level instance
// (for good) and the refused fills. It stops running fills and waits
// for them, and no fill starts after it.
func (h *histCounts) close() {
	h.levels.close()
	h.mu.Lock()
	h.refused, h.refusedOrder = nil, nil
	h.closed = true
	if h.fillCancel != nil {
		h.fillCancel()
	}
	h.mu.Unlock()
	h.fillWG.Wait()
}

func (h *histCounts) isRefused(k fillKey) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.refused[k]
	return ok
}

func (h *histCounts) refuse(k fillKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refused == nil {
		h.refused = map[fillKey]struct{}{}
	}
	if _, ok := h.refused[k]; ok {
		return
	}
	if len(h.refusedOrder) >= maxRefusedFills {
		delete(h.refused, h.refusedOrder[0])
		h.refusedOrder = h.refusedOrder[1:]
	}
	h.refused[k] = struct{}{}
	h.refusedOrder = append(h.refusedOrder, k)
}

// maxLevelFilterValues bounds the values a filter on level compares with
// when it is evaluated on the level instance; past it the request reads
// every segment as before. DuckDB plans a longer list for seconds or
// minutes without stopping when the request ends, and every other level
// histogram would wait for it (#406).
const maxLevelFilterValues = 1000

// levelEval is a small DuckDB instance of the executor's own, opened on
// first use, that takes nothing from the sealed-read pool. The executor
// has two: one evaluates a filter on level over level values (keep), the
// other checks timestamp values (firstBadTime), so a slow level filter
// never makes a timestamp check wait (#406). One caller uses an instance
// at a time; lock guards conn and closed.
type levelEval struct {
	slotOnce sync.Once
	slot     chan struct{}
	conn     *duckdb.Connection
	closed   bool
}

// lock takes the instance, or gives up when ctx ends (#406).
func (l *levelEval) lock(ctx context.Context) error {
	l.slotOnce.Do(func() { l.slot = make(chan struct{}, 1) })
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case l.slot <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *levelEval) unlock() { <-l.slot }

// dropLocked closes the instance, so the next caller opens a new one: a
// statement that failed or was interrupted may leave its connection
// unusable. The caller holds the lock.
func (l *levelEval) dropLocked() {
	if l.conn != nil {
		_ = l.conn.Close()
		l.conn = nil
	}
}

var errLevelEvalClosed = errors.New("level evaluation closed")

// levelEvalOpen, when set by a test, replaces the instance's open.
var levelEvalOpen func(ctx context.Context) (*duckdb.Connection, error)

// openLocked opens the instance if it is not open. The caller holds
// the lock.
func (l *levelEval) openLocked(ctx context.Context) error {
	if l.closed {
		return errLevelEvalClosed
	}
	if l.conn == nil {
		open := levelEvalOpen
		if open == nil {
			open = func(ctx context.Context) (*duckdb.Connection, error) {
				c, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "8MB"})
				if err != nil {
					return nil, err
				}
				if _, err := c.Conn().ExecContext(ctx, "SET threads = 1"); err != nil {
					_ = c.Close()
					return nil, err
				}
				return c, nil
			}
		}
		c, err := open(ctx)
		if err != nil {
			return fmt.Errorf("opening the small instance: %w", err)
		}
		l.conn = c
	}
	return nil
}

// keep reports, for each value, whether clause (a filter on level
// alone, compiled with no layout) keeps it.
func (l *levelEval) keep(ctx context.Context, clause Compiled, vals []sql.NullString) (_ []bool, err error) {
	if err := l.lock(ctx); err != nil {
		return nil, err
	}
	defer l.unlock()
	if err := l.openLocked(ctx); err != nil {
		return nil, err
	}
	out := make([]bool, len(vals))
	if len(vals) == 0 {
		return out, nil
	}
	rows := make([]string, len(vals))
	args := make([]any, 0, len(vals)+len(clause.Args))
	for i, v := range vals {
		param, arg := "?", any(nil)
		if v.Valid {
			param, arg = textParam(v.String)
		}
		rows[i] = fmt.Sprintf("(%d, CAST(%s AS VARCHAR))", i, param)
		args = append(args, arg)
	}
	args = append(args, clause.Args...)
	q := "SELECT i FROM (VALUES " + strings.Join(rows, ", ") + ") t(i, level) WHERE " + clause.SQL
	defer func() {
		if err != nil {
			l.dropLocked()
		}
	}()
	r, err := l.conn.Conn().QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	for r.Next() {
		var i int
		if err := r.Scan(&i); err != nil {
			return nil, err
		}
		if i >= 0 && i < len(out) {
			out[i] = true
		}
	}
	return out, r.Err()
}

func (l *levelEval) close() {
	_ = l.lock(context.Background()) // never ends
	defer l.unlock()
	l.closed = true
	l.dropLocked()
}

// levelOnly reports whether every leaf of n is on the core field level.
func levelOnly(n Node) bool {
	switch x := n.(type) {
	case Group:
		if len(x.Children) == 0 {
			return false
		}
		for _, c := range x.Children {
			if !levelOnly(c) {
				return false
			}
		}
		return true
	case Leaf:
		return x.Field == "level"
	}
	return false
}

// filterValues is how many values n's leaves compare with.
func filterValues(n Node) int {
	switch x := n.(type) {
	case Group:
		total := 0
		for _, c := range x.Children {
			total += filterValues(c)
		}
		return total
	case Leaf:
		if vals, ok := x.Value.([]any); ok {
			return len(vals)
		}
		return 1
	}
	return 0
}

// countsPlan is one histogram's use of stored counts.
type countsPlan struct {
	e      *Executor
	req    Request
	filter bool // the request has a filter on level
	clause Compiled
	fromUS int64
	toUS   int64
	ivMs   int64
	stored map[string]catalog.SegmentCounts
	kept   map[sql.NullString]bool
}

// newCountsPlan returns the plan for a histogram that may use stored
// counts, or nil when it reads every segment as before. from and to
// are the request's bounds and iv its interval, after Validate.
func (e *Executor) newCountsPlan(ctx context.Context, req Request, from, to time.Time, iv time.Duration, segs []catalog.Segment) *countsPlan {
	if storedCountsOff.Load() || e.cat == nil || len(SearchTerms(req.Search)) > 0 {
		return nil
	}
	if req.Filter != nil && (!levelOnly(req.Filter) || filterValues(req.Filter) > maxLevelFilterValues) {
		return nil
	}
	ivMs := iv.Milliseconds()
	if ivMs <= 0 || ivMs%minuteMs != 0 || from.Before(time.Unix(0, 0)) {
		return nil
	}
	// The driver binds a time to the microsecond, dropping the rest, so
	// the whole minutes are judged on the bounds DuckDB compares with.
	p := &countsPlan{
		e: e, req: req, filter: req.Filter != nil, ivMs: ivMs,
		fromUS: from.Truncate(time.Microsecond).UnixMicro(),
		toUS:   to.Truncate(time.Microsecond).UnixMicro(),
	}
	if p.fromUS/minuteUs == p.toUS/minuteUs {
		return nil
	}
	var ids []string
	for _, s := range segs {
		if s.State != catalog.StateActive && s.LocalPath.Valid {
			ids = append(ids, s.ID)
		}
	}
	if len(ids) > 0 {
		stored, err := e.cat.SegmentCountsFor(ctx, ids)
		if err != nil {
			e.logger.Debug("histogram: reading stored counts failed; reading the segments", "err", err)
			return nil
		}
		p.stored = stored
	}
	if p.filter {
		c, err := CompileWith(req.Filter, e.promotedSnapshot(), nil)
		if err != nil {
			return nil
		}
		p.clause = c
		p.kept = map[sql.NullString]bool{}
		var union []sql.NullString
		seen := map[sql.NullString]bool{}
		for _, s := range segs {
			sc, ok := p.stored[s.ID]
			if !ok || sc.Totals || !sc.ValidFor(s) {
				continue
			}
			for _, l := range sc.Levels {
				if !seen[l] {
					seen[l] = true
					union = append(union, l)
				}
			}
		}
		if len(union) > maxLevelUnion {
			return nil
		}
		if err := p.evaluate(ctx, union); err != nil {
			e.logger.Debug("histogram: evaluating the level filter failed; reading the segments", "err", err)
			return nil
		}
	}
	return p
}

// evaluate adds to kept whether the filter keeps each of vals.
func (p *countsPlan) evaluate(ctx context.Context, vals []sql.NullString) error {
	var todo []sql.NullString
	for _, v := range vals {
		if _, ok := p.kept[v]; !ok {
			todo = append(todo, v)
		}
	}
	if len(todo) == 0 {
		return nil
	}
	if len(p.kept)+len(todo) > maxLevelUnion {
		return errors.New("too many level values")
	}
	keep, err := p.e.hcounts.levels.keep(ctx, p.clause, todo)
	if err != nil {
		return err
	}
	for i, v := range todo {
		p.kept[v] = keep[i]
	}
	return nil
}

// segment answers sealed segment s from its stored counts, counting
// them first when it has none, and reads only its edge minutes. It
// reports false when s must be read as before.
func (p *countsPlan) segment(ctx context.Context, s catalog.Segment, add func(b, n int64)) (bool, error) {
	if s.State == catalog.StateActive || !s.LocalPath.Valid || s.LocalPath.String == "" ||
		s.TimeStart.Before(time.Unix(0, 0)) {
		return false, nil
	}
	path := HistogramPathCounts
	sc, ok := p.stored[s.ID]
	if !ok || !sc.ValidFor(s) {
		if !s.ParquetSHA256.Valid || s.ParquetSHA256.String == "" {
			return false, nil
		}
		var err error
		sc, err = p.e.fillCounts(ctx, s)
		if err != nil {
			// A fill that found the pool busy has already waited the
			// request's first wait: answer busy rather than wait again
			// to read the segment as before.
			if errors.Is(err, ErrSealedReadsBusy) {
				if sess := sessionFrom(ctx); sess == nil || !sess.granted.Load() {
					return true, err
				}
			}
			return false, nil
		}
		path = HistogramPathFilled
	} else if skipWrongColumns(UnavailableFrom(ctx), p.e.foundUnreadable(s)) {
		// Every other read leaves it out, so its counts are too (#425).
		return true, nil
	} else if s.State == catalog.StateRehydrated {
		// An older version stored counts for an imported file whose other
		// columns no search can read; it is skipped here too (#411).
		if _, err := p.e.footerOf(ctx, s); skipWrongColumns(UnavailableFrom(ctx), err) {
			return true, nil
		}
	}
	if p.filter && sc.Totals {
		return false, nil
	}
	var keep []bool
	if p.filter {
		if err := p.evaluate(ctx, sc.Levels); err != nil {
			return false, nil
		}
		keep = make([]bool, len(sc.Levels))
		for i, l := range sc.Levels {
			keep[i] = p.kept[l]
		}
	}
	startMin, endMin := int64(-1), int64(-1)
	if p.fromUS%minuteUs != 0 {
		startMin = p.fromUS / minuteUs
	}
	if (p.toUS+1)%minuteUs != 0 {
		endMin = p.toUS / minuteUs
	}
	var needStart, needEnd bool
	got := map[int64]int64{}
	for _, en := range sc.Entries {
		if keep != nil && (en.Level < 0 || !keep[en.Level]) {
			continue
		}
		ms := en.Minute * minuteUs
		switch {
		case ms >= p.fromUS && ms+minuteUs <= p.toUS+1:
			got[en.Minute*minuteMs/p.ivMs] += en.Count
		case en.Minute == startMin:
			needStart = true
		case en.Minute == endMin:
			needEnd = true
		}
	}
	p.e.hcounts.observe(path)
	if !needStart && !needEnd {
		for b, n := range got {
			add(b, n)
		}
		return true, nil
	}
	var parts []string
	var args []any
	var rules []*rule
	for _, c := range []struct {
		need bool
		c    Compiled
	}{
		{needStart, timeCmp(OpLt, time.UnixMicro((startMin+1)*minuteUs).UTC())},
		{needEnd, timeCmp(OpGte, time.UnixMicro(endMin*minuteUs).UTC())},
	} {
		if c.need {
			parts = append(parts, c.c.SQL)
			args = append(args, c.c.Args...)
			rules = append(rules, c.c.rule)
		}
	}
	from, to := p.req.From.UTC(), p.req.To.UTC()
	w, err := newSegmentWhere(p.req.Filter, p.e.promotedSnapshot(), []Compiled{
		timeSpan(from, to),
		{SQL: "(" + strings.Join(parts, " OR ") + ")", Args: args, rule: ruleOrOf(rules...)},
	}, "")
	if err != nil {
		return true, err
	}
	p.e.hcounts.observe(HistogramPathEdge)
	// The edges first: when the file cannot be read there, the segment is
	// left out whole, not but for its whole minutes (#425).
	if err := p.e.histogramSegmentWith(ctx, s, w, p.ivMs, func(b, n int64) { got[b] += n }, false); err != nil {
		return true, err
	}
	if p.e.foundUnreadable(s) != nil {
		return true, nil
	}
	for b, n := range got {
		add(b, n)
	}
	return true, nil
}

// fillCounts counts sealed segment s's file per minute and level and
// stores the counts while its row still names that file. Requests that
// meet the same file meanwhile wait for the one count, and it runs on
// in a session of its own when the request that started it goes away.
// A count whose total does not match the row is used but not stored,
// and the file is not counted again.
//
// The fill keeps the request's busy rule (#173): it starts as granted
// when the request that starts it has had a grant, so it waits rather
// than answering busy, and a request whose fill had a grant counts as
// granted, so its later statements are not first statements.
func (e *Executor) fillCounts(ctx context.Context, s catalog.Segment) (catalog.SegmentCounts, error) {
	h := &e.hcounts
	k := fillKey{id: s.ID, sha: strings.ToLower(s.ParquetSHA256.String), rows: s.RowCount}
	if h.isRefused(k) {
		return catalog.SegmentCounts{}, errors.New("counts refused before")
	}
	sess := sessionFrom(ctx)
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return catalog.SegmentCounts{}, errors.New("executor closed")
	}
	c := h.fills[k]
	if c == nil {
		c = &fillCall{done: make(chan struct{})}
		if h.fills == nil {
			h.fills = map[fillKey]*fillCall{}
		}
		if h.fillCtx == nil {
			h.fillCtx, h.fillCancel = context.WithCancel(context.Background())
		}
		h.fills[k] = c
		h.fillWG.Add(1)
		leaderGranted := sess != nil && sess.granted.Load()
		go e.runFill(h.fillCtx, s, k, c, leaderGranted)
	}
	c.waiters++
	h.mu.Unlock()
	select {
	case <-c.done:
		if c.granted && sess != nil {
			sess.granted.Store(true)
		}
		return c.sc, c.err
	case <-ctx.Done():
		return catalog.SegmentCounts{}, ctx.Err()
	}
}

// runFill runs one fill on a session of its own and hands its result to
// the waiting requests. A panic fails the fill, not the process.
func (e *Executor) runFill(ctx context.Context, s catalog.Segment, k fillKey, c *fillCall, granted bool) {
	h := &e.hcounts
	fctx, done := e.withSession(ctx)
	if fsess := sessionFrom(fctx); granted && fsess != nil {
		fsess.granted.Store(true)
	}
	defer func() {
		if r := recover(); r != nil {
			c.sc, c.err = catalog.SegmentCounts{}, fmt.Errorf("counting segment %s per minute panicked: %v", s.ID, r)
			e.logger.Error("histogram: counting a segment per minute panicked", "id", s.ID, "panic", r)
		}
		done()
		h.mu.Lock()
		delete(h.fills, k)
		h.mu.Unlock()
		close(c.done)
		h.fillWG.Done()
	}()
	if fillStartHook != nil {
		if err := fillStartHook(s.ID, granted); err != nil {
			c.err = err
			return
		}
	}
	c.sc, c.err = e.countFile(fctx, s, k, &c.granted)
}

// fillStmtHook, when set by a test, runs before a fill's statement.
var fillStmtHook func(id string)

// fillStartHook, when set by a test, runs when a fill starts, told
// whether it starts as granted; an error fails the fill.
var fillStartHook func(id string, granted bool) error

// countFile runs the fill's statement and stores its result. It sets
// *granted once the statement has its grant.
func (e *Executor) countFile(ctx context.Context, s catalog.Segment, k fillKey, granted *bool) (catalog.SegmentCounts, error) {
	var sc catalog.SegmentCounts
	var cur catalog.Segment
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formCountsFill, agg: true, noKeep: true,
		reads: func(Layout) readSet { return nil },
		granted: func(seg catalog.Segment) (catalog.Segment, error) {
			*granted = true
			return seg, nil
		},
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			if fillStmtHook != nil {
				fillStmtHook(seg.ID)
			}
			src := f.source(seg.LocalPath.String)
			r, err := conn.QueryContext(ctx, duckdb.MinuteCountsSQL(src))
			if err != nil {
				return false, err
			}
			defer r.Close()
			sc, err = duckdb.ScanMinuteCounts(r)
			cur = seg
			return false, err
		},
	})
	if err != nil {
		return catalog.SegmentCounts{}, err
	}
	sc.SHA, sc.Rows = cur.ParquetSHA256.String, cur.RowCount
	// Counts that do not add up to the row's count never will for this
	// file and row: remember them as refused. Any other refusal (the row
	// lost its file or changed meanwhile, as when an hour is archived
	// during the fill) is not remembered, so the hour is counted again
	// once it is back, rehydrated with the same file.
	if sc.Total() != cur.RowCount {
		e.hcounts.refuse(fillKey{id: cur.ID, sha: strings.ToLower(cur.ParquetSHA256.String), rows: cur.RowCount})
		return sc, nil
	}
	if _, err := e.cat.StoreSegmentCounts(ctx, cur.ID, sc); err != nil {
		e.logger.Debug("histogram: storing counted segment failed", "id", cur.ID, "err", err)
	}
	return sc, nil
}

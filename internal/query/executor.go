package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
)

// Default and ceiling for the user-facing limit (§7.3.4).
const (
	DefaultLimit = 100
	MaxLimit     = 1000
)

// SortableFields lists the columns acceptable in `sort` (§7.3.4).
var SortableFields = map[string]bool{
	"timestamp": true,
	"service":   true,
	"level":     true,
	"host":      true,
	"source":    true,
}

// SortKey is one entry in the `sort` array. Order is "asc" or "desc".
type SortKey struct {
	Field string `json:"field"`
	Order string `json:"order"`
}

// Request bundles the inputs to a query (post Form-A/B/C normalisation).
type Request struct {
	From         time.Time
	To           time.Time
	Filter       Node // canonical tree; may be nil
	Search       string
	Sort         []SortKey
	Limit        int
	Cursor       string
	MaxTimeRange time.Duration
	// MaxTermSortRange caps the range of a search that reads message or
	// raw and whose first sort key is not timestamp: such a search reads
	// every body in the range (#245). Zero leaves it uncapped.
	MaxTermSortRange time.Duration

	// Facets is the resolved list of facets to compute. Empty disables
	// facet aggregation; the API layer expands "all enabled" via the
	// registry before calling Run.
	Facets []FacetSpec
	// FacetSampleSize bounds the number of most-recent overlapping
	// segments aggregated for facet values (PRD §7.4.3, default 24).
	FacetSampleSize int

	// Form is the columns the page's rows are read with, and
	// DisplayLimit the bytes of message and raw each keeps; 0 keeps
	// them whole (#142). The zero Form reads every column whole.
	Form         Form
	DisplayLimit int64
}

// FacetSpec is the executor-side view of a facet definition. The API
// layer fills it in from facets.Definition before calling Run.
type FacetSpec struct {
	Name           string
	Field          string
	CardinalityCap int
}

// ResultEvent is a single row in the response.
type ResultEvent struct {
	Timestamp  time.Time
	Service    sql.NullString
	Level      sql.NullString
	Message    sql.NullString
	Host       sql.NullString
	Source     string
	Attributes string // raw JSON; caller decodes if needed
	Raw        string

	SegmentID string

	// ID names the event for GET /api/events/{id} while it is stored
	// (#142); Run sets it.
	ID string
	// MessageBytes and RawBytes are message's and raw's full lengths in
	// bytes, whatever the fetch read of them; RawBytes is 0 when raw
	// was not read (FormUI). Cut names the bodies a display limit cut.
	MessageBytes int64
	RawBytes     int64
	Cut          Cut

	// mint holds what an id is made of beyond the columns (#142).
	mint mintInfo

	// row tells the event apart from every other one in its segment
	// (#232). Run fills it in; the page's last event's goes into the
	// cursor.
	row rowPos
}

// rowPos is where an event is in its segment: in an open segment, its
// file (0 for A, 1 for B) and its rowid there; in a sealed Parquet, its
// file_row_number. Rows of an open segment never move while it is open,
// and a Parquet is never rewritten, so a position does not change while
// the segment stays in the same state.
type rowPos struct {
	kind byte // rowOpen or rowParquet; 0 when unknown
	file int64
	num  int64
}

const (
	rowOpen    = 'a'
	rowParquet = 'p'
)

// compareRows orders two positions in one segment: by file, then by
// rowid or row number.
func compareRows(a, b rowPos) int {
	if a.file != b.file {
		if a.file < b.file {
			return -1
		}
		return 1
	}
	switch {
	case a.num < b.num:
		return -1
	case a.num > b.num:
		return 1
	}
	return 0
}

// Stats mirrors §13.4's `stats` block. FacetDurationMs is an internal
// breakout not surfaced on the API; the metrics layer reads it to feed
// logpond_facet_compute_duration_seconds.
type Stats struct {
	RowsScanned     int64
	RowsReturned    int64
	SegmentsRead    int
	DurationMs      int64
	FacetDurationMs int64
}

// Response groups the executor output.
type Response struct {
	Events     []ResultEvent
	NextCursor string
	Stats      Stats
	Facets     map[string]FacetResult
	// Unavailable lists the segments skipped because they cannot be
	// read: open ones while the disk is full (#144), and those in
	// WrongColumns.
	Unavailable []string
	// WrongColumns gives, for the segments in Unavailable whose columns
	// searches cannot read, what is wrong with them (#411).
	WrongColumns map[string]string
	// TooLarge lists the sealed segments skipped because reading them
	// needs more than memory_limits.sealed_reads (#173).
	TooLarge []TooLargeSegment
}

// FacetResult is a single facet's contribution to the response, shaped
// to match §13.4's `facets.<name>` block.
type FacetResult struct {
	Values         []FacetValue
	CardinalityCap int
	Truncated      bool
	TruncatedCount int
	SampleSegments int
	// Approximate marks a facet computed from each segment's top values
	// (#173): the counts shown are exact, but a value may be missing.
	// DistinctEstimate is then a lower bound of the distinct values.
	Approximate      bool
	DistinctEstimate int64
	// Unavailable is set, with no values, for a facet that could not be
	// computed: FacetOutOfMemory, FacetNotSupported or FacetInvalidField.
	Unavailable string
}

// Why a facet is unavailable (#173).
const (
	FacetOutOfMemory  = "out_of_memory"
	FacetNotSupported = "not_supported"
	// FacetInvalidField is a facet whose field can't be searched: an
	// attribute path ParseQuery refuses, or a field that is neither a
	// core column nor an attributes path (#224).
	FacetInvalidField = "invalid_field"
)

// FacetValue is one (value, count) entry inside FacetResult.Values.
type FacetValue struct {
	Value string
	Count int64
}

// ActiveSegmentSource is the slice of segments.Manager used by the
// executor. Extracted as an interface to keep the package free of a
// direct dependency on the manager for tests.
type ActiveSegmentSource interface {
	QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error)
}

// activeTables is implemented by an ActiveSegmentSource that knows which
// of an open segment's two files has the events table of before #143
// (segments.Manager). known is false for a segment it does not hold.
type activeTables interface {
	LegacyFiles(id string) (legacy [2]bool, known bool)
}

// activeCounter is implemented by an ActiveSegmentSource that can run a
// count with insertion order off (segments.Manager), so the LIMIT of
// Count's statement runs on every thread the segment has and stops at
// its limit (#241). It answers as QueryActive does. Without it, Count
// reads the limited rows through QueryActive and counts them in Go.
type activeCounter interface {
	CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error)
}

// activeBounds is implemented by an ActiveSegmentSource that tracks the
// event times of the segments it holds (segments.Manager). Without it,
// active segments are selected by their catalog window.
type activeBounds interface {
	ActiveBounds(id string) (lo, hi time.Time, ok bool)
}

// activeLeaser is implemented by an ActiveSegmentSource that keeps a
// segment readable for a query across its seal (segments.Manager,
// #209): while the lease lasts, a segment whose seal commits stays
// readable through its reader, so the query reads the copy it chose.
type activeLeaser interface {
	Lease(id string) (release func(), ok bool)
}

// segmentsForHook, when set by a test, runs in segmentsFor between the
// catalog read and each active segment's lease.
var segmentsForHook func(id string)

// segmentsFor returns the segments a query over [from, to] reads, and
// the function that ends the query's hold on them, which the caller
// runs once it has read them. An active segment is selected by the
// event times its manager tracks, which take in late events stored in
// it, rather than its catalog window, and its TimeStart/TimeEnd in the
// result are those bounds (#210). Sealed segments' catalog rows already
// hold their events' min and max.
//
// Each active segment is leased (#209), so it is read from its frozen
// files through its seal and the switch to its Parquet. A segment whose
// lease fails is no longer held by the manager: its row is read again,
// and a segment that has sealed is read as the sealed segment it now
// is; one whose empty seal removed its row is dropped.
func (e *Executor) segmentsFor(ctx context.Context, from, to time.Time) ([]catalog.Segment, func(), error) {
	segs, err := e.cat.SegmentsForSearch(ctx, from, to)
	if err != nil {
		return nil, func() {}, err
	}
	b, _ := e.active.(activeBounds)
	l, _ := e.active.(activeLeaser)
	var releases []func()
	release := func() {
		for _, r := range releases {
			r()
		}
	}
	out := segs[:0]
	for _, s := range segs {
		if s.State == catalog.StateActive && l != nil {
			if segmentsForHook != nil {
				segmentsForHook(s.ID)
			}
			if rel, ok := l.Lease(s.ID); ok {
				releases = append(releases, rel)
			} else {
				row, err := e.cat.GetSegment(ctx, s.ID)
				switch {
				case errors.Is(err, sql.ErrNoRows):
					continue
				case err != nil:
					release()
					return nil, func() {}, err
				case row.State == catalog.StateLost:
					continue
				}
				s = row
			}
		}
		if s.State == catalog.StateActive && b != nil {
			if lo, hi, ok := b.ActiveBounds(s.ID); ok {
				s.TimeStart, s.TimeEnd = lo, hi
			}
		}
		if s.TimeStart.After(to) || s.TimeEnd.Before(from) {
			continue
		}
		out = append(out, s)
	}
	return out, release, nil
}

// Executor orchestrates a single query across active and sealed
// segments.
type Executor struct {
	cat    *catalog.Catalog
	active ActiveSegmentSource
	logger *slog.Logger

	busyMu sync.Mutex
	busy   map[string]int
	// removing holds the segments a remover holds (HoldForRemoval);
	// busyCond wakes the acquires that wait for one to finish.
	removing map[string]bool
	busyCond *sync.Cond

	promotedMu sync.Mutex
	promoted   *promote.Set

	// sealed is the sealed-read pool (#173); nil without one.
	sealed *sealedReads
	// footers caches sealed files' footers: layouts and chunk sizes.
	footers footerCache

	// hcounts is the histogram's stored-counts state (#130).
	hcounts histCounts
	// times checks the timestamp values of filters (#406).
	times levelEval
}

// NewExecutor constructs an Executor. The active source may be nil if
// the caller wants sealed-only queries (e.g., during a recovery test).
func NewExecutor(cat *catalog.Catalog, active ActiveSegmentSource, logger *slog.Logger) *Executor {
	if logger == nil {
		logger = slog.Default()
	}
	e := &Executor{cat: cat, active: active, logger: logger, busy: map[string]int{}, removing: map[string]bool{}}
	e.busyCond = sync.NewCond(&e.busyMu)
	return e
}

// acquireSegment increments the in-flight query refcount for id.
// release must be called exactly once per acquire. While a remover
// holds the segment (HoldForRemoval) it waits for the removal to end,
// which is a file removal and a catalog write; a caller that must see
// the removal reads the segment's catalog row after the acquire, as an
// export does (#230).
func (e *Executor) acquireSegment(id string) func() {
	e.busyMu.Lock()
	for e.removing[id] {
		e.busyCond.Wait()
	}
	e.busy[id]++
	e.busyMu.Unlock()
	return func() {
		e.busyMu.Lock()
		if e.busy[id] <= 1 {
			delete(e.busy, id)
		} else {
			e.busy[id]--
		}
		e.busyMu.Unlock()
	}
}

// IsSegmentBusy reports whether at least one query is currently reading
// the segment with the given id. The DELETE /api/rehydrated/:id handler
// uses this to return 409 segment_busy per PRD §13.11.
func (e *Executor) IsSegmentBusy(id string) bool {
	e.busyMu.Lock()
	defer e.busyMu.Unlock()
	return e.busy[id] > 0
}

// HoldForRemoval makes a remover's check that no query reads a segment
// and its removal one step (#230): retention, the TTL evictor, a
// rehydrated delete and a rehydrate that replaces a local copy. It
// refuses (ok false) while a query holds the segment or another remover
// does; otherwise new reads of the segment wait until release is
// called. Callers release with defer, since a leaked hold blocks every
// query of the segment. release may be called more than once.
func (e *Executor) HoldForRemoval(id string) (release func(), ok bool) {
	e.busyMu.Lock()
	defer e.busyMu.Unlock()
	if e.busy[id] > 0 || e.removing[id] {
		return nil, false
	}
	e.removing[id] = true
	// The file is going: its matches go now, and again on release, so a
	// statement that began before stores nothing (#269).
	e.forgetMatches(id)
	var once sync.Once
	return func() {
		once.Do(func() {
			e.forgetFooters(id)
			e.forgetMatches(id)
			e.busyMu.Lock()
			delete(e.removing, id)
			e.busyCond.Broadcast()
			e.busyMu.Unlock()
		})
	}, true
}

// Error codes returned by the executor. The HTTP handler maps these
// onto the §13.1 error envelope.
var (
	ErrInvalidTimeRange  = errors.New("invalid_time_range")
	ErrTimeRangeTooLarge = errors.New("time_range_too_large")
	ErrCursorInvalidated = errors.New("cursor_invalidated")
	ErrInvalidFilter     = errors.New("invalid_filter")
	ErrInvalidSort       = errors.New("invalid_sort")
)

// Run executes the query and returns the response.
//
// An open segment that cannot be read while the disk is full is skipped
// and listed in Response.Unavailable (#144).
//
// A sealed segment too large for memory_limits.sealed_reads is skipped
// and listed in Response.TooLarge (#173).
func (e *Executor) Run(ctx context.Context, req Request) (Response, error) {
	ctx, un := WithUnavailable(ctx)
	ctx, done := e.withSession(ctx)
	defer done()
	resp, err := e.run(ctx, req)
	err = e.openOOM(ctx, err)
	resp.Unavailable, resp.WrongColumns = un.IDs(), un.WrongColumns()
	resp.TooLarge = un.TooLarge()
	return resp, err
}

func (e *Executor) run(ctx context.Context, req Request) (Response, error) {
	start := time.Now()
	ctx = withFetchCols(ctx, fetchColsFor(req))
	if !req.To.After(req.From) {
		return Response{}, ErrInvalidTimeRange
	}
	if req.MaxTimeRange > 0 && req.To.Sub(req.From) > req.MaxTimeRange {
		return Response{}, ErrTimeRangeTooLarge
	}

	if err := e.checkRequest(ctx, req); err != nil {
		return Response{}, err
	}

	sortKeys := req.Sort
	if len(sortKeys) == 0 {
		sortKeys = []SortKey{{Field: "timestamp", Order: "desc"}}
	}
	for _, sk := range sortKeys {
		if !SortableFields[sk.Field] {
			return Response{}, fmt.Errorf("%w: %s", ErrInvalidSort, sk.Field)
		}
		if sk.Order != "asc" && sk.Order != "desc" {
			return Response{}, fmt.Errorf("%w: order=%q", ErrInvalidSort, sk.Order)
		}
	}

	limit := req.Limit
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}

	promoted := e.promotedSnapshot()
	timeC := timeSpan(req.From.UTC(), req.To.UTC())
	baseWhere, err := newSegmentWhere(req.Filter, promoted, []Compiled{timeC}, req.Search)
	if err != nil {
		return Response{}, err
	}
	if f := sortKeys[0].Field; f != "timestamp" && req.MaxTermSortRange > 0 &&
		req.To.Sub(req.From) > req.MaxTermSortRange && baseWhere.reads(nil).readsBody() {
		return Response{}, fmt.Errorf("%w: a search with a word term sorted on %s may span at most %s (query.max_term_sort_range); narrow the time range or sort on timestamp",
			ErrTimeRangeTooLarge, f, formatRange(req.MaxTermSortRange))
	}
	cursor, err := compileCursor(req.Cursor, sortKeys)
	if err != nil {
		return Response{}, err
	}

	segs, release, err := e.segmentsFor(ctx, req.From, req.To)
	defer release()
	if err != nil {
		return Response{}, fmt.Errorf("listing segments: %w", err)
	}
	if cursor != nil {
		ok := false
		for _, s := range segs {
			if s.ID == cursor.seg {
				ok = true
				break
			}
		}
		if !ok {
			return Response{}, ErrCursorInvalidated
		}
	}

	orderBy := orderBySQL(sortKeys)

	segs = orderSegments(segs, sortKeys)

	// The facets' jobs before the search, so the search's statement on
	// a sample segment can make their first pass there too (#269).
	var fr *facetRun
	if len(req.Facets) > 0 {
		fr, err = e.prepareFacets(selectFacetSample(segs, req.FacetSampleSize), promoted, req.Facets)
		if err != nil {
			return Response{}, fmt.Errorf("computing facets: %w", err)
		}
	}

	needed := limit + 1
	resp := Response{}
	resp.Events = make([]ResultEvent, 0, needed)

	// For a sort on timestamp, segments can overlap in time (late
	// events), so each one is read for a full page and the loop stops
	// only once the next segment cannot hold an event that beats the
	// page's last one (#210). For disjoint segments that is where it
	// stopped before. A segment's time range says nothing of the other
	// fields, so a sort whose first key is another reads every segment
	// for a full page; once it holds one, each later segment reads only
	// the rows that come before the page's last (#245).
	byTime := sortKeys[0].Field == "timestamp"
	desc := strings.EqualFold(sortKeys[0].Order, "desc")
	var bound *cursorState
	var rowsScanned int64
	var segsTouched int
	for i, s := range segs {
		var evs []ResultEvent
		var scanned int64
		folded := false
		if fr != nil {
			evs, scanned, folded, err = e.foldSegment(ctx, fr, s, baseWhere, promoted, cursor, bound, sortKeys, orderBy, needed)
			if err != nil {
				return Response{}, fmt.Errorf("segment %s: %w", s.ID, err)
			}
		}
		if !folded {
			evs, scanned, err = e.querySegment(ctx, s, baseWhere, cursor, bound, sortKeys, orderBy, needed)
			if err != nil {
				return Response{}, fmt.Errorf("segment %s: %w", s.ID, err)
			}
		}
		rowsScanned += scanned
		if len(evs) > 0 {
			segsTouched++
		}
		resp.Events = append(resp.Events, evs...)
		if len(resp.Events) < needed {
			continue
		}
		sortEvents(resp.Events, sortKeys)
		resp.Events = resp.Events[:needed]
		if !byTime {
			if b, ok := placeOf(resp.Events[needed-1], sortKeys); ok {
				bound = &b
			}
			continue
		}
		if i+1 < len(segs) {
			kth, next := resp.Events[needed-1].Timestamp, segs[i+1]
			if (desc && next.TimeEnd.Before(kth)) || (!desc && next.TimeStart.After(kth)) {
				break
			}
		}
	}

	sortEvents(resp.Events, sortKeys)

	if len(resp.Events) > limit {
		if c, ok := placeOf(resp.Events[limit-1], sortKeys); ok {
			resp.NextCursor = encodeCursor(c)
		}
		resp.Events = resp.Events[:limit]
	}
	display := req.DisplayLimit
	if req.Form == FormFull {
		display = 0
	}
	finishPage(resp.Events, display)

	var facetDurationMs int64
	if fr != nil {
		facetStart := time.Now()
		facets, err := e.finishFacets(ctx, fr, baseWhere, promoted)
		facetDurationMs = time.Since(facetStart).Milliseconds()
		if err != nil {
			return Response{}, fmt.Errorf("computing facets: %w", err)
		}
		resp.Facets = facets
	}

	resp.Stats = Stats{
		RowsScanned:     rowsScanned,
		RowsReturned:    int64(len(resp.Events)),
		SegmentsRead:    segsTouched,
		DurationMs:      time.Since(start).Milliseconds(),
		FacetDurationMs: facetDurationMs,
	}
	return resp, nil
}

// Count executes the request as a count-only query, returning (count,
// exact, segmentsRead, durationMs). When the matched row count reaches
// or exceeds limitGuard, the call short-circuits and reports exact=false
// (PRD §13.5).
func (e *Executor) Count(ctx context.Context, req Request, limitGuard int) (int64, bool, int, int64, error) {
	ctx, done := e.withSession(ctx)
	defer done()
	n, exact, segs, ms, err := e.count(ctx, req, limitGuard)
	return n, exact, segs, ms, e.openOOM(ctx, err)
}

func (e *Executor) count(ctx context.Context, req Request, limitGuard int) (int64, bool, int, int64, error) {
	start := time.Now()
	if !req.To.After(req.From) {
		return 0, false, 0, 0, ErrInvalidTimeRange
	}
	if req.MaxTimeRange > 0 && req.To.Sub(req.From) > req.MaxTimeRange {
		return 0, false, 0, 0, ErrTimeRangeTooLarge
	}
	if err := e.checkRequest(ctx, req); err != nil {
		return 0, false, 0, 0, err
	}

	timeC := timeSpan(req.From.UTC(), req.To.UTC())
	where, err := newSegmentWhere(req.Filter, e.promotedSnapshot(), []Compiled{timeC}, req.Search)
	if err != nil {
		return 0, false, 0, 0, err
	}

	segs, release, err := e.segmentsFor(ctx, req.From, req.To)
	defer release()
	if err != nil {
		return 0, false, 0, 0, fmt.Errorf("listing segments: %w", err)
	}

	if limitGuard <= 0 {
		limitGuard = 10001
	}

	var total int64
	segsTouched := 0
	for _, s := range segs {
		if total >= int64(limitGuard) {
			break
		}
		remaining := int64(limitGuard) - total
		n, err := e.countSegment(ctx, s, where, remaining)
		if err != nil {
			return 0, false, 0, 0, fmt.Errorf("counting segment %s: %w", s.ID, err)
		}
		if n > 0 {
			segsTouched++
		}
		total += n
	}
	exact := total < int64(limitGuard)
	if !exact {
		total = int64(limitGuard) - 1
	}
	return total, exact, segsTouched, time.Since(start).Milliseconds(), nil
}

func (e *Executor) countSegment(ctx context.Context, s catalog.Segment, w *segmentWhere, limit int64) (int64, error) {
	whereSQL := func(where Compiled) string {
		if where.SQL == "" {
			return ""
		}
		return " WHERE " + where.SQL
	}
	// SELECT 1 ... LIMIT N gives the count cheap early termination. On an
	// open segment it runs with insertion order off where the source can
	// (activeCounter): with it on, DuckDB runs the LIMIT on one thread
	// above 10,000 rows, and at 10,000 or less reads every row (#241).
	if s.State == catalog.StateActive {
		release := e.acquireSegment(s.ID)
		defer release()
		if e.active == nil {
			return 0, nil
		}
		where, err := w.forLayout(openLayout)
		if err != nil {
			return 0, err
		}
		openSrc := openLayout.Masked("events", where)
		sqlText := fmt.Sprintf(`SELECT 1 FROM %s%s LIMIT %d`, openSrc, whereSQL(where), limit)
		if counter, ok := e.active.(activeCounter); ok {
			if err := noteOpenRead(ctx, s.ID); err != nil {
				return 0, err
			}
			n, open, err := counter.CountActive(ctx, s.ID, `SELECT count(*) FROM (`+sqlText+`)`, where.Args...)
			if err != nil {
				if skipUnavailable(ctx, s.ID, err) {
					return 0, nil
				}
				return 0, err
			}
			if !open {
				return 0, nil
			}
			return n, nil
		}
		rows, open, err := e.openQuery(ctx, s.ID, sqlText, where.Args...)
		if err != nil {
			if skipUnavailable(ctx, s.ID, err) {
				return 0, nil
			}
			return 0, err
		}
		if !open {
			return 0, nil
		}
		defer rows.Close()
		return drainCount(rows)
	}
	if !s.LocalPath.Valid {
		return 0, nil
	}
	if n, used, err := e.matchCount(ctx, s, w, limit); used || err != nil {
		return n, err
	}
	var n int64
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formCount, agg: true, threadCap: 1,
		reads: w.reads, where: w.forLayout,
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			where, err := w.forLayout(f.layout)
			if err != nil {
				return false, err
			}
			from, args := f.layout.filtered(f.source(seg.LocalPath.String), where)
			rows, err := conn.QueryContext(ctx, fmt.Sprintf(`SELECT 1 FROM %s LIMIT %d`, from, limit), args...)
			if err != nil {
				return false, err
			}
			defer rows.Close()
			n, err = drainCount(rows)
			return false, err
		},
	})
	if err != nil {
		if skipSealed(ctx, err) {
			return 0, nil
		}
		return 0, err
	}
	return n, nil
}

func drainCount(rows *sql.Rows) (int64, error) {
	var n int64
	var sink int
	for rows.Next() {
		if err := rows.Scan(&sink); err != nil {
			return n, err
		}
		n++
	}
	return n, rows.Err()
}

// selectFacetSample picks the N most-recent overlapping segments per
// §7.4.3. Segments without a queryable backing (no local_path, not
// active) are skipped so we don't issue read_parquet against nothing.
func selectFacetSample(segs []catalog.Segment, n int) []catalog.Segment {
	if n <= 0 {
		n = 24
	}
	candidates := make([]catalog.Segment, 0, len(segs))
	for _, s := range segs {
		if s.State == catalog.StateActive || s.LocalPath.Valid {
			candidates = append(candidates, s)
		}
	}
	// Most recent by the newest event a segment can hold, so one whose
	// range an old late event widened still counts as recent (#210).
	sort.SliceStable(candidates, func(i, j int) bool {
		if !candidates[i].TimeEnd.Equal(candidates[j].TimeEnd) {
			return candidates[i].TimeEnd.After(candidates[j].TimeEnd)
		}
		return candidates[i].ID > candidates[j].ID
	})
	if len(candidates) > n {
		candidates = candidates[:n]
	}
	return candidates
}

func facetFieldExpr(field string) (string, error) {
	if strings.HasPrefix(field, AttributePrefix) {
		return attrTextSQL(field[len(AttributePrefix):])
	}
	if !CoreColumns[field] {
		return "", fmt.Errorf("unknown facet field %q", field)
	}
	return quoteIdent(field), nil
}

func buildFacetResult(spec FacetSpec, counts map[string]int64, sampleHit int) FacetResult {
	values := make([]FacetValue, 0, len(counts))
	for v, c := range counts {
		values = append(values, FacetValue{Value: v, Count: c})
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].Count != values[j].Count {
			return values[i].Count > values[j].Count
		}
		return values[i].Value < values[j].Value
	})
	total := len(values)
	cap := spec.CardinalityCap
	if cap <= 0 {
		cap = 50
	}
	truncated := total > cap
	if truncated {
		values = values[:cap]
	}
	res := FacetResult{
		Values:         values,
		CardinalityCap: cap,
		Truncated:      truncated,
		SampleSegments: sampleHit,
	}
	if truncated {
		res.TruncatedCount = total
	}
	return res
}

// querySegment reads the first limit rows of segment s that match w,
// come after cursor and before bound (either may be nil), in the order
// sortKeys give, ties broken by the row's position in the segment
// (#232).
func (e *Executor) querySegment(ctx context.Context, s catalog.Segment, w *segmentWhere, cursor, bound *cursorState, sortKeys []SortKey, orderBy string, limit int) ([]ResultEvent, int64, error) {
	desc := strings.EqualFold(sortKeys[0].Order, "desc")
	places := func(kind byte) Compiled {
		return CombineAnd(cursor.clause(s.ID, kind), bound.beforeClause(s.ID, kind))
	}
	if s.State == catalog.StateActive {
		release := e.acquireSegment(s.ID)
		defer release()
		if e.active == nil {
			return nil, 0, nil
		}
		where, err := w.forLayout(openLayout)
		if err != nil {
			return nil, 0, err
		}
		where = CombineAnd(where, places(rowOpen))
		return e.queryActive(ctx, s.ID, where, sortKeys, limit)
	}
	if !s.LocalPath.Valid {
		return nil, 0, nil
	}
	if len(sortKeys) == 1 && sortKeys[0].Field == "timestamp" && bound == nil {
		evs, n, used, err := e.matchSearch(ctx, s, w, cursor, desc, places(rowParquet), orderBy+", "+parquetRowOrder(desc), limit)
		if err != nil && skipSealed(ctx, err) {
			return nil, 0, nil
		}
		if used || err != nil {
			return evs, n, err
		}
	}
	evs, n, err := e.querySealed(ctx, s, w, places(rowParquet), orderBy+", "+parquetRowOrder(desc), limit)
	if err != nil && skipSealed(ctx, err) {
		return nil, 0, nil
	}
	return evs, n, err
}

// parquetRowOrder is the ORDER BY term that breaks ties inside a sealed
// segment: the row's position in the Parquet, in the direction of the
// first sort key (#232).
func parquetRowOrder(desc bool) string {
	if desc {
		return "file_row_number DESC"
	}
	return "file_row_number ASC"
}

// parquetSource is the table function that reads a sealed segment's
// Parquet with each row's position in it, file_row_number.
func parquetSource(path string) string {
	return fmt.Sprintf("read_parquet('%s', file_row_number = true)", escapeSingleQuotes(path))
}

// source is what a statement reads f's file at path from, and positions
// the same with each row's position, as parquetSource. A column of the
// wrong type is cast, and a missing one is NULL, for every statement
// alike (see judgeColumns).
func (f *footer) source(path string) string {
	return f.casted(fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(path)))
}

func (f *footer) positions(path string) string { return f.casted(parquetSource(path)) }

func (f *footer) casted(src string) string {
	if len(f.casts) == 0 && len(f.adds) == 0 {
		return src
	}
	cols := "*"
	if len(f.casts) > 0 {
		cols += " REPLACE (" + strings.Join(f.casts, ", ") + ")"
	}
	return "(SELECT " + strings.Join(append([]string{cols}, f.adds...), ", ") + " FROM " + src + ")"
}

// attributesColumn reads attributes as text. Segments sealed since #86
// store it with the Parquet JSON logical type, which the driver would
// decode into a map; the cast returns the stored JSON text unchanged and
// is a no-op on VARCHAR (active segments, older sealed segments).
const attributesColumn = `CAST(attributes AS VARCHAR) AS attributes`

// queryActive returns the first limit rows of an open segment that
// match where, in the order sortKeys give. It picks them by their keys
// first (activeKeys), then reads those rows by rowid (fetchActivePage):
// sorting whole rows carried every column into the top-N, and with wide
// events that ran DuckDB out of memory (#217).
//
// A segment that is not open, or not readable while the disk is full,
// gives no rows, whichever of the two queries finds it so. A row the
// keys query found and the fetch did not is read again once; a second
// miss is an error, since rows are never removed from an open segment.
func (e *Executor) queryActive(ctx context.Context, id string, where Compiled, sortKeys []SortKey, limit int) ([]ResultEvent, int64, error) {
	for attempt := 0; ; attempt++ {
		keys, open, err := e.activeKeys(ctx, id, where, sortKeys, limit, nil)
		if err != nil {
			if skipUnavailable(ctx, id, err) {
				return nil, 0, nil
			}
			return nil, 0, err
		}
		if !open {
			return nil, 0, nil
		}
		afterKeys(id, keys)
		rks, err := rowKeysOf(id, keys)
		if err != nil {
			return nil, 0, err
		}
		out := make([]ResultEvent, 0, len(keys))
		var missing *rowKey
		for start := 0; start < len(rks) && missing == nil; start += activeExportPage {
			evs, miss, open, err := e.fetchActivePage(ctx, id, StreamAll, rks[start:min(start+activeExportPage, len(rks))])
			if err != nil {
				if skipUnavailable(ctx, id, err) {
					return nil, 0, nil
				}
				return nil, 0, err
			}
			if !open {
				return nil, 0, nil
			}
			missing = miss
			out = append(out, evs...)
		}
		if missing == nil {
			return out, int64(len(out)), nil
		}
		if attempt == 0 {
			continue
		}
		e.logger.Error("a row of an open segment went missing between its key and its fetch",
			"segment", id, "file", missing.file, "rowid", missing.row)
		return nil, 0, fmt.Errorf("row %d of file %d went missing", missing.row, missing.file)
	}
}

// formatRange writes d as the config does: whole days as "7d",
// otherwise Go's form ("24h0m0s" as "24h").
func formatRange(d time.Duration) string {
	if d%(24*time.Hour) == 0 && d >= 48*time.Hour {
		return fmt.Sprintf("%dd", d/(24*time.Hour))
	}
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// nullableField reports whether a sortable field can be NULL: timestamp
// and source never are, so their SQL stays as it was before #245.
func nullableField(field string) bool {
	return field == "service" || field == "level" || field == "host"
}

// orderBySQL converts SortKey list to a SQL ORDER BY clause body.
func orderBySQL(keys []SortKey) string {
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		dir := "ASC"
		if strings.EqualFold(k.Order, "desc") {
			dir = "DESC"
		}
		if nullableField(k.Field) {
			// NULL last in both directions, as compareEvents has it
			// (#245).
			dir += " NULLS LAST"
		}
		parts = append(parts, quoteIdent(k.Field)+" "+dir)
	}
	return strings.Join(parts, ", ")
}

func sortEvents(evs []ResultEvent, keys []SortKey) {
	sort.SliceStable(evs, func(i, j int) bool {
		return compareEvents(evs[i], evs[j], keys) < 0
	})
}

// compareEvents orders two events by keys, NULL after every value in
// both directions as SQL's NULLS LAST has it (#245), then, so that no
// two events tie, by segment id and then position in the segment, both
// in the direction of the first key (#232). Each segment's query breaks
// ties the same way.
func compareEvents(a, b ResultEvent, keys []SortKey) int {
	for _, k := range keys {
		cmp, nulls := compareField(a, b, k.Field)
		if cmp == 0 {
			continue
		}
		if !nulls && strings.EqualFold(k.Order, "desc") {
			return -cmp
		}
		return cmp
	}
	cmp := strings.Compare(a.SegmentID, b.SegmentID)
	if cmp == 0 {
		cmp = compareRows(a.row, b.row)
	}
	if len(keys) > 0 && strings.EqualFold(keys[0].Order, "desc") {
		return -cmp
	}
	return cmp
}

// compareField compares a and b on field. nulls is true when exactly one
// of them is NULL; cmp then puts the NULL last whatever the direction.
func compareField(a, b ResultEvent, field string) (cmp int, nulls bool) {
	switch field {
	case "timestamp":
		return a.Timestamp.Compare(b.Timestamp), false
	case "service":
		return compareNullable(a.Service, b.Service)
	case "level":
		return compareNullable(a.Level, b.Level)
	case "host":
		return compareNullable(a.Host, b.Host)
	case "source":
		return strings.Compare(a.Source, b.Source), false
	}
	return 0, false
}

// compareNullable compares two nullable strings, NULL last.
func compareNullable(a, b sql.NullString) (int, bool) {
	switch {
	case a.Valid && b.Valid:
		return strings.Compare(a.String, b.String), false
	case a.Valid == b.Valid:
		return 0, false
	case a.Valid:
		return -1, true
	}
	return 1, true
}

// orderSegments sorts the catalog list so that querying segments in
// this order yields results in the requested sort order without needing
// a global re-sort across a huge set. Newest first is by the newest
// event a segment can hold (TimeEnd), oldest first by the oldest
// (TimeStart), which is what lets Run stop early when segments overlap
// in time (#210).
func orderSegments(segs []catalog.Segment, keys []SortKey) []catalog.Segment {
	desc := len(keys) > 0 && strings.EqualFold(keys[0].Order, "desc") && keys[0].Field == "timestamp"
	asc := len(keys) > 0 && !strings.EqualFold(keys[0].Order, "desc") && keys[0].Field == "timestamp"
	out := make([]catalog.Segment, len(segs))
	copy(out, segs)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if desc {
			if !a.TimeEnd.Equal(b.TimeEnd) {
				return a.TimeEnd.After(b.TimeEnd)
			}
			if !a.TimeStart.Equal(b.TimeStart) {
				return a.TimeStart.After(b.TimeStart)
			}
			return a.ID > b.ID
		}
		if asc {
			if !a.TimeStart.Equal(b.TimeStart) {
				return a.TimeStart.Before(b.TimeStart)
			}
			if !a.TimeEnd.Equal(b.TimeEnd) {
				return a.TimeEnd.Before(b.TimeEnd)
			}
			return a.ID < b.ID
		}
		return false
	})
	return out
}

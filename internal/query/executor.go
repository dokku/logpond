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
	"github.com/dokku/logpond/internal/storage/duckdb"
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

	// Facets is the resolved list of facets to compute. Empty disables
	// facet aggregation; the API layer expands "all enabled" via the
	// registry before calling Run.
	Facets []FacetSpec
	// FacetSampleSize bounds the number of most-recent overlapping
	// segments aggregated for facet values (PRD §7.4.3, default 24).
	FacetSampleSize int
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
	// Unavailable lists the open segments skipped because they cannot
	// be read while the disk is full (#144).
	Unavailable []string
}

// FacetResult is a single facet's contribution to the response, shaped
// to match §13.4's `facets.<name>` block.
type FacetResult struct {
	Values         []FacetValue
	CardinalityCap int
	Truncated      bool
	TruncatedCount int
	SampleSegments int
}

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

// activeBounds is implemented by an ActiveSegmentSource that tracks the
// event times of the segments it holds (segments.Manager). Without it,
// active segments are selected by their catalog window.
type activeBounds interface {
	ActiveBounds(id string) (lo, hi time.Time, ok bool)
}

// segmentsFor returns the segments a query over [from, to] reads. An
// active segment is selected by the event times its manager tracks,
// which take in late events stored in it, rather than its catalog
// window, and its TimeStart/TimeEnd in the result are those bounds
// (#210). Sealed segments' catalog rows already hold their events' min
// and max.
func (e *Executor) segmentsFor(ctx context.Context, from, to time.Time) ([]catalog.Segment, error) {
	segs, err := e.cat.SegmentsForSearch(ctx, from, to)
	if err != nil {
		return nil, err
	}
	b, _ := e.active.(activeBounds)
	out := segs[:0]
	for _, s := range segs {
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
	return out, nil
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

	layoutMu sync.Mutex
	layouts  map[string]Layout // sealed segment path|sha256 -> promoted columns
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
	var once sync.Once
	return func() {
		once.Do(func() {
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
func (e *Executor) Run(ctx context.Context, req Request) (Response, error) {
	ctx, un := WithUnavailable(ctx)
	resp, err := e.run(ctx, req)
	resp.Unavailable = un.IDs()
	return resp, err
}

func (e *Executor) run(ctx context.Context, req Request) (Response, error) {
	start := time.Now()
	if !req.To.After(req.From) {
		return Response{}, ErrInvalidTimeRange
	}
	if req.MaxTimeRange > 0 && req.To.Sub(req.From) > req.MaxTimeRange {
		return Response{}, ErrTimeRangeTooLarge
	}

	if req.Filter != nil {
		if err := Validate(req.Filter); err != nil {
			if IsFilterTooDeep(err) {
				return Response{}, err
			}
			return Response{}, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
		}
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
	searchC := CompileSearch(req.Search)
	timeC := Compiled{
		SQL:  `"timestamp" >= ? AND "timestamp" <= ?`,
		Args: []any{req.From.UTC(), req.To.UTC()},
	}
	baseWhere, err := newSegmentWhere(req.Filter, promoted, []Compiled{timeC}, searchC)
	if err != nil {
		return Response{}, err
	}
	cursor, err := compileCursor(req.Cursor, sortKeys)
	if err != nil {
		return Response{}, err
	}

	segs, err := e.segmentsFor(ctx, req.From, req.To)
	if err != nil {
		return Response{}, fmt.Errorf("listing segments: %w", err)
	}
	if cursor != nil {
		ok := false
		for _, s := range segs {
			if s.ID == cursor.SegmentID {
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

	needed := limit + 1
	resp := Response{}
	resp.Events = make([]ResultEvent, 0, needed)

	// For a sort on timestamp, segments can overlap in time (late
	// events), so each one is read for a full page and the loop stops
	// only once the next segment cannot hold an event that beats the
	// page's last one (#210). For disjoint segments that is where it
	// stopped before. Other sorts keep the approximate merge.
	byTime := sortKeys[0].Field == "timestamp"
	desc := strings.EqualFold(sortKeys[0].Order, "desc")
	var rowsScanned int64
	var segsTouched int
	for i, s := range segs {
		if len(resp.Events) >= needed && !byTime {
			break
		}
		batchLimit := needed - len(resp.Events)
		if byTime {
			batchLimit = needed
		}
		evs, scanned, err := e.querySegment(ctx, s, baseWhere, cursor, sortKeys, orderBy, batchLimit)
		if err != nil {
			return Response{}, fmt.Errorf("segment %s: %w", s.ID, err)
		}
		rowsScanned += scanned
		if len(evs) > 0 {
			segsTouched++
		}
		resp.Events = append(resp.Events, evs...)
		if !byTime || len(resp.Events) < needed {
			continue
		}
		sortEvents(resp.Events, sortKeys)
		resp.Events = resp.Events[:needed]
		if i+1 < len(segs) {
			kth, next := resp.Events[needed-1].Timestamp, segs[i+1]
			if (desc && next.TimeEnd.Before(kth)) || (!desc && next.TimeStart.After(kth)) {
				break
			}
		}
	}

	sortEvents(resp.Events, sortKeys)

	if len(resp.Events) > limit {
		// A cursor moves only a single sort on timestamp: it is refused
		// with more than one sort key and ignored on another field, so
		// none is offered for those (#232, #245).
		if len(sortKeys) == 1 && sortKeys[0].Field == "timestamp" {
			if c, ok := cursorAfter(resp.Events[limit-1], sortKeys); ok {
				resp.NextCursor = encodeCursor(c)
			}
		}
		resp.Events = resp.Events[:limit]
	}

	var facetDurationMs int64
	if len(req.Facets) > 0 {
		sample := selectFacetSample(segs, req.FacetSampleSize)
		facetStart := time.Now()
		facets, err := e.computeFacets(ctx, sample, baseWhere, promoted, req.Facets)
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
	start := time.Now()
	if !req.To.After(req.From) {
		return 0, false, 0, 0, ErrInvalidTimeRange
	}
	if req.MaxTimeRange > 0 && req.To.Sub(req.From) > req.MaxTimeRange {
		return 0, false, 0, 0, ErrTimeRangeTooLarge
	}
	if req.Filter != nil {
		if err := Validate(req.Filter); err != nil {
			if IsFilterTooDeep(err) {
				return 0, false, 0, 0, err
			}
			return 0, false, 0, 0, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
		}
	}

	timeC := Compiled{
		SQL:  `"timestamp" >= ? AND "timestamp" <= ?`,
		Args: []any{req.From.UTC(), req.To.UTC()},
	}
	where, err := newSegmentWhere(req.Filter, e.promotedSnapshot(), []Compiled{timeC}, CompileSearch(req.Search))
	if err != nil {
		return 0, false, 0, 0, err
	}

	segs, err := e.segmentsFor(ctx, req.From, req.To)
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
	release := e.acquireSegment(s.ID)
	defer release()
	whereSQL := func(where Compiled) string {
		if where.SQL == "" {
			return ""
		}
		return " WHERE " + where.SQL
	}
	// SELECT 1 ... LIMIT N + COUNT in Go gives the executor cheap early
	// termination without DuckDB-specific tricks.
	if s.State == catalog.StateActive {
		if e.active == nil {
			return 0, nil
		}
		where, err := w.forLayout(nil)
		if err != nil {
			return 0, err
		}
		sqlText := fmt.Sprintf(`SELECT 1 FROM events%s LIMIT %d`, whereSQL(where), limit)
		rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText, where.Args...)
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
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		return 0, fmt.Errorf("opening sealed reader: %w", err)
	}
	defer conn.Close()
	where, err := e.sealedWhere(ctx, conn, s, w)
	if err != nil {
		return 0, err
	}
	src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(s.LocalPath.String))
	sqlText := fmt.Sprintf(`SELECT 1 FROM %s%s LIMIT %d`, src, whereSQL(where), limit)
	rows, err := conn.DB().QueryContext(ctx, sqlText, where.Args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	return drainCount(rows)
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

func (e *Executor) computeFacets(ctx context.Context, sample []catalog.Segment, base *segmentWhere, promoted promote.Snapshot, specs []FacetSpec) (map[string]FacetResult, error) {
	out := make(map[string]FacetResult, len(specs))
	for _, spec := range specs {
		if _, _, err := facetExpr(spec.Field, promoted, nil); err != nil {
			return nil, err
		}
		// Aggregate full GROUP BY across the sample, then truncate in Go.
		// We cap the per-segment scan to limit memory blowup on
		// pathological cardinalities; the extra+1 lets us tell whether
		// we exceeded the truncation threshold.
		counts := map[string]int64{}
		sampleHit := 0
		for _, s := range sample {
			rows, err := e.queryFacetSegment(ctx, s, spec.Field, promoted, base)
			if err != nil {
				return nil, fmt.Errorf("facet %s segment %s: %w", spec.Name, s.ID, err)
			}
			any := false
			for _, r := range rows {
				counts[r.Value] += r.Count
				any = true
			}
			if any {
				sampleHit++
			}
		}
		fr := buildFacetResult(spec, counts, sampleHit)
		out[spec.Name] = fr
	}
	return out, nil
}

type facetRow struct {
	Value string
	Count int64
}

func (e *Executor) queryFacetSegment(ctx context.Context, s catalog.Segment, field string, promoted promote.Snapshot, w *segmentWhere) ([]facetRow, error) {
	release := e.acquireSegment(s.ID)
	defer release()

	// sqlFor groups the field's values on one segment. NULL values are
	// filtered out so "(none)" doesn't bloat the facet list; callers can
	// still query the field's absence via the explicit exists predicate.
	// Values are grouped first and rendered as text after, so a
	// promoted number renders once per distinct value.
	sqlFor := func(src string, layout Layout) (string, []any, error) {
		value, render, err := facetExpr(field, promoted, layout)
		if err != nil {
			return "", nil, err
		}
		base, err := w.forLayout(layout)
		if err != nil {
			return "", nil, err
		}
		whereSQL := ""
		if base.SQL != "" {
			whereSQL = " WHERE " + base.SQL
		}
		// Concatenated rather than formatted: the WHERE clause can hold
		// a literal %.
		sqlText := "SELECT " + render("pv") + " AS v, c FROM (SELECT pv, COUNT(*) AS c FROM (SELECT " +
			value + " AS pv FROM " + src + whereSQL + ") WHERE pv IS NOT NULL GROUP BY pv) ORDER BY c DESC"
		return sqlText, base.Args, nil
	}

	var rows *sql.Rows
	if s.State == catalog.StateActive {
		if e.active == nil {
			return nil, nil
		}
		sqlText, args, err := sqlFor("events", nil)
		if err != nil {
			return nil, err
		}
		r, open, err := e.active.QueryActive(ctx, s.ID, sqlText, args...)
		if err != nil {
			if skipUnavailable(ctx, s.ID, err) {
				return nil, nil
			}
			return nil, err
		}
		if !open {
			return nil, nil
		}
		rows = r
	} else {
		if !s.LocalPath.Valid {
			return nil, nil
		}
		conn, err := duckdb.Open(ctx, "", "")
		if err != nil {
			return nil, fmt.Errorf("opening sealed reader: %w", err)
		}
		defer conn.Close()
		var layout Layout
		if _, ok := promoted.Lookup(field); ok || w.needsLayout() {
			if layout, err = e.sealedLayout(ctx, conn, s); err != nil {
				return nil, err
			}
		}
		src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(s.LocalPath.String))
		sqlText, args, err := sqlFor(src, layout)
		if err != nil {
			return nil, err
		}
		r, err := conn.DB().QueryContext(ctx, sqlText, args...)
		if err != nil {
			return nil, err
		}
		rows = r
	}
	defer rows.Close()
	var out []facetRow
	for rows.Next() {
		var v sql.NullString
		var c int64
		if err := rows.Scan(&v, &c); err != nil {
			return nil, fmt.Errorf("scanning facet row: %w", err)
		}
		if !v.Valid {
			continue
		}
		out = append(out, facetRow{Value: v.String, Count: c})
	}
	return out, rows.Err()
}

func facetFieldExpr(field string) (string, error) {
	if strings.HasPrefix(field, AttributePrefix) {
		path := field[len(AttributePrefix):]
		return fmt.Sprintf("json_extract_string(attributes, '$.%s')", escapeSingleQuotes(path)), nil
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

// querySegment reads the first limit rows of segment s that match w and
// come after cursor (which may be nil), in the order sortKeys give, ties
// broken by the row's position in the segment (#232).
func (e *Executor) querySegment(ctx context.Context, s catalog.Segment, w *segmentWhere, cursor *cursorState, sortKeys []SortKey, orderBy string, limit int) ([]ResultEvent, int64, error) {
	release := e.acquireSegment(s.ID)
	defer release()
	desc := strings.EqualFold(sortKeys[0].Order, "desc")
	if s.State == catalog.StateActive {
		if e.active == nil {
			return nil, 0, nil
		}
		where, err := w.forLayout(nil)
		if err != nil {
			return nil, 0, err
		}
		where = andCompiled(where, cursor.clause(s.ID, rowOpen, desc))
		return e.queryActive(ctx, s.ID, where, sortKeys, limit)
	}
	if !s.LocalPath.Valid {
		return nil, 0, nil
	}
	return e.querySealed(ctx, s, w, cursor.clause(s.ID, rowParquet, desc), orderBy+", "+parquetRowOrder(desc), limit)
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

// andCompiled joins two clauses with AND; either may be empty.
func andCompiled(a, b Compiled) Compiled {
	switch {
	case b.SQL == "":
		return a
	case a.SQL == "":
		return b
	}
	return Compiled{
		SQL:  "(" + a.SQL + ") AND (" + b.SQL + ")",
		Args: append(append([]any(nil), a.Args...), b.Args...),
	}
}

// sealedWhere returns w's clause for sealed segment s, reading the
// segment's promoted columns through conn when the clause needs them.
func (e *Executor) sealedWhere(ctx context.Context, conn *duckdb.Connection, s catalog.Segment, w *segmentWhere) (Compiled, error) {
	if !w.needsLayout() {
		return w.forLayout(nil)
	}
	layout, err := e.sealedLayout(ctx, conn, s)
	if err != nil {
		return Compiled{}, err
	}
	return w.forLayout(layout)
}

// attributesColumn reads attributes as text. Segments sealed since #86
// store it with the Parquet JSON logical type, which the driver would
// decode into a map; the cast returns the stored JSON text unchanged and
// is a no-op on VARCHAR (active segments, older sealed segments).
const attributesColumn = `CAST(attributes AS VARCHAR) AS attributes`

const selectColumns = `"timestamp", service, level, message, host, source, ` + attributesColumn + `, raw`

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

func (e *Executor) querySealed(ctx context.Context, s catalog.Segment, w *segmentWhere, cursorC Compiled, orderBy string, limit int) ([]ResultEvent, int64, error) {
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		return nil, 0, fmt.Errorf("opening sealed reader: %w", err)
	}
	defer conn.Close()
	where, err := e.sealedWhere(ctx, conn, s, w)
	if err != nil {
		return nil, 0, err
	}
	where = andCompiled(where, cursorC)

	sqlText := "SELECT " + selectColumns + ", file_row_number FROM " + parquetSource(s.LocalPath.String)
	if where.SQL != "" {
		sqlText += " WHERE " + where.SQL
	}
	sqlText += " ORDER BY " + orderBy + fmt.Sprintf(" LIMIT %d", limit)

	rows, err := conn.DB().QueryContext(ctx, sqlText, where.Args...)
	if err != nil {
		return nil, 0, fmt.Errorf("querying sealed: %w", err)
	}
	defer rows.Close()
	return scanEvents(rows, s.ID)
}

// scanEvents reads the rows of a sealed segment's query: the event's
// columns, then its file_row_number.
func scanEvents(rows *sql.Rows, segmentID string) ([]ResultEvent, int64, error) {
	var out []ResultEvent
	var n int64
	for rows.Next() {
		var ev ResultEvent
		var attrs sql.NullString
		var raw sql.NullString
		if err := rows.Scan(
			&ev.Timestamp,
			&ev.Service,
			&ev.Level,
			&ev.Message,
			&ev.Host,
			&ev.Source,
			&attrs,
			&raw,
			&ev.row.num,
		); err != nil {
			return nil, n, fmt.Errorf("scan: %w", err)
		}
		if attrs.Valid {
			ev.Attributes = attrs.String
		} else {
			ev.Attributes = "{}"
		}
		if raw.Valid {
			ev.Raw = raw.String
		}
		ev.SegmentID = segmentID
		ev.row.kind = rowParquet
		ev.Timestamp = ev.Timestamp.UTC()
		out = append(out, ev)
		n++
	}
	if err := rows.Err(); err != nil {
		return out, n, err
	}
	return out, n, nil
}

// orderBySQL converts SortKey list to a SQL ORDER BY clause body.
func orderBySQL(keys []SortKey) string {
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		dir := "ASC"
		if strings.EqualFold(k.Order, "desc") {
			dir = "DESC"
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

// compareEvents orders two events by keys, then, so that no two events
// tie, by segment id and then position in the segment, both in the
// direction of the first key (#232). Each segment's query breaks ties
// the same way.
func compareEvents(a, b ResultEvent, keys []SortKey) int {
	for _, k := range keys {
		cmp := compareField(a, b, k.Field)
		if cmp == 0 {
			continue
		}
		if strings.EqualFold(k.Order, "desc") {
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

func compareField(a, b ResultEvent, field string) int {
	switch field {
	case "timestamp":
		switch {
		case a.Timestamp.Before(b.Timestamp):
			return -1
		case a.Timestamp.After(b.Timestamp):
			return 1
		}
		return 0
	case "service":
		return strings.Compare(a.Service.String, b.Service.String)
	case "level":
		return strings.Compare(a.Level.String, b.Level.String)
	case "host":
		return strings.Compare(a.Host.String, b.Host.String)
	case "source":
		return strings.Compare(a.Source, b.Source)
	}
	return 0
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

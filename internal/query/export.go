package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// ExportMaxRows is the hard row cap on one export (PRD §7.12.6,
// §13.27).
const ExportMaxRows = 10000

// StreamColumns selects which columns Stream reads.
type StreamColumns int

const (
	// StreamAll reads every column of a ResultEvent.
	StreamAll StreamColumns = iota
	// StreamAttributes reads only the timestamp and attributes, for a
	// cheap first pass (the CSV export collects its attribute columns
	// this way).
	StreamAttributes
)

// ErrSegmentSealing is the error of an export that cannot read an open
// segment because of its seal. Since #209 an open segment is read
// through its seal and the switch to its Parquet, so this is left for
// a sealing segment whose reader cannot open, and for an export still
// reading a segment 15 minutes after its seal committed. Its rows
// cannot be read then, so the export fails, to be retried, rather than
// leave them out (#217, #230).
var ErrSegmentSealing = errors.New("segment is sealing")

// errSealedDuringExport is the error of an export whose open segment
// the segment manager stopped holding during the export: its seal
// finished more than 15 minutes ago (#209).
func errSealedDuringExport(id string) error {
	return fmt.Errorf("segment %s finished sealing during the export; retry the export: %w", id, ErrSegmentSealing)
}

// errSealingAtStart is the error of an export that starts while an open
// segment in its range cannot be read because of its seal.
func errSealingAtStart(id string) error {
	return fmt.Errorf("segment %s is sealing and cannot be read now; retry the export once the seal has finished: %w", id, ErrSegmentSealing)
}

// exportReadErr is the error of an export's failed read of the open
// segment id: ErrSegmentSealing for a sealing segment whose reader
// cannot open (#209), else err.
func exportReadErr(id string, err error) error {
	if errors.Is(err, duckdb.ErrReaderUnavailable) {
		return errSealingAtStart(id)
	}
	return fmt.Errorf("segment %s: %w", id, err)
}

var (
	// activeExportPage is how many rows one fetch by rowid reads from an
	// open segment: at 32KB events about 16MB of message and raw text.
	activeExportPage = 256
	// exportStreamRun is the shortest run of consecutive export rows
	// from one sealed segment that is read with a query of its own and
	// streamed; shorter runs, where segments alternate, are read in
	// buffered windows.
	exportStreamRun = 256
	// exportWindowBytes bounds a buffered window by the estimated size
	// of its rows.
	exportWindowBytes int64 = 16 << 20
)

const (
	// exportInMax is the most positions one IN list holds.
	exportInMax = 1024
	// Row size estimates for windows and streamed sub-runs: at least
	// exportMinRowBytes, at most exportWindowBytes (a window holds at
	// least one row), and the default until a query has read some of a
	// segment's rows. At the default a window holds 256 rows, the
	// open-segment page.
	exportMinRowBytes     = 512
	exportDefaultRowBytes = 64 << 10
)

// Stream exports req: it hands each of the first req.Limit matching rows
// to fn in the request's order (no MaxLimit clamp; a Limit of zero or
// less reads nothing). Cursor and Facets are ignored. It is
// PrepareExport, Export.Stream and Export.Close in one call. The return
// value is the number of rows handed to fn.
func (e *Executor) Stream(ctx context.Context, req Request, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	x, err := e.PrepareExport(ctx, req)
	if err != nil {
		return 0, err
	}
	defer x.Close()
	return x.Stream(ctx, cols, fn)
}

// Export is an export prepared by PrepareExport: a snapshot of the
// segments in its range (#217) and the keys of the rows it holds,
// chosen across segments in the request's order (#230). Its Stream
// fetches those rows and may be called more than once (the CSV export's
// passes); each call reads the same rows. Close releases the segments it
// holds and must be called.
//
// For a sort on timestamp, the order is exactly the order search pages
// give (#232), across segments whose time ranges overlap. Other sorts,
// reachable only from Go, keep the order of each segment read in turn;
// search pages merge them across segments since #245, exports do not.
type Export struct {
	e        *Executor
	req      Request
	sortKeys []SortKey
	desc     bool
	where    *segmentWhere

	snap      snapshot
	legacy    bool
	segs      []*exportSegment
	keys      []exportKey
	truncated bool

	// sess is the export's sealed reader (#173), closed by Close.
	sess      *session
	closeSess func()
	// started is set once a row has been handed on: a statement that
	// runs out of memory after that is not retried.
	started   bool
	closeOnce sync.Once
}

// withSess is ctx carrying the export's sealed reader.
func (x *Export) withSess(ctx context.Context) context.Context {
	if x.sess == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionKey{}, x.sess)
}

// exportSegment is a segment with keys in an Export.
type exportSegment struct {
	ss    snapSegment
	open  bool
	where Compiled
	// release ends the export's hold on the segment; nil once released.
	release func()
	// unsorted is set for a Parquet whose rows are not in timestamp
	// order (an import or a sideload): its rows are fetched by IN lists.
	unsorted bool
	// rowBytes estimates a row's size for buffered windows; 0 until
	// first needed.
	rowBytes int64
	// attrBytes estimates a row's timestamp and attributes for the CSV's
	// first pass; 0 until first needed.
	attrBytes int64
}

// exportKey is one row of an export: its timestamp, its segment (an
// index into Export.segs) and its position there (file and rowid in an
// open segment, file_row_number in a Parquet).
type exportKey struct {
	ts   time.Time
	seg  int32
	file int32
	num  int64
}

// PrepareExport validates req, takes its snapshot and chooses the rows
// the export holds, before any of them is read: for each segment that
// can still hold one of the first req.Limit+1 rows in the request's
// order, the keys of its first rows, merged across segments. Errors here
// come before a response is started: an open segment sealing when the
// export starts or during this step is ErrSegmentSealing.
func (e *Executor) PrepareExport(ctx context.Context, req Request) (_ *Export, err error) {
	var sess *session
	defer func() { err = e.openOOMOf(ctx, sess, err) }()
	sortKeys, w, err := e.exportRequest(ctx, req)
	if err != nil {
		return nil, err
	}
	x := &Export{e: e, req: req, sortKeys: sortKeys, where: w, desc: strings.EqualFold(sortKeys[0].Order, "desc")}
	if req.Limit <= 0 {
		return x, nil
	}
	sctx, done := e.withSession(context.WithoutCancel(ctx))
	x.sess, x.closeSess = sessionFrom(sctx), done
	sess = x.sess
	ctx = x.withSess(ctx)
	if err := e.takeSnapshot(ctx, req, &x.snap); err != nil {
		x.Close()
		return nil, err
	}
	if len(sortKeys) != 1 || sortKeys[0].Field != "timestamp" {
		x.legacy = true
		// The legacy path reads each sealed segment's full rows: every
		// one must fit before the first byte (#173).
		if err := x.precheckLegacy(ctx); err != nil {
			x.Close()
			return nil, err
		}
		return x, nil
	}
	ok := false
	defer func() {
		// Also on a panic, so no segment stays held.
		if !ok {
			x.Close()
		}
	}()
	if err := x.chooseKeys(ctx); err != nil {
		return nil, err
	}
	if err := x.precheckFetch(ctx); err != nil {
		return nil, err
	}
	ok = true
	return x, nil
}

// precheckFetch fails the export before its first byte when a sealed
// segment it keeps rows of is too large to fetch them from (#173). The
// keys statements were checked as they ran.
func (x *Export) precheckFetch(ctx context.Context) error {
	limit := x.e.SealedReadLimit()
	if limit <= 0 {
		return nil
	}
	used := make([]bool, len(x.segs))
	for _, k := range x.keys {
		used[k.seg] = true
	}
	var too []TooLargeSegment
	for i, s := range x.segs {
		if !used[i] || s.open {
			continue
		}
		f, err := x.e.footerOf(ctx, s.ss.seg)
		if err != nil {
			return fmt.Errorf("segment %s: %w", s.ss.seg.ID, err)
		}
		// A fetch adds the export's filter when its rows are not
		// contiguous, so it reads what the filter reads too (#173 review
		// finding 2).
		if n := f.need(fetchReads().union(x.where.reads(f.layout))); f.tooLarge(n, limit) {
			too = append(too, TooLargeSegment{ID: s.ss.seg.ID, Need: f.readNeed(n), EventBytes: f.eventBytes()})
		}
	}
	if len(too) > 0 {
		return &TooLargeError{Segments: too, Limit: limit}
	}
	return nil
}

// precheckLegacy is precheckFetch for the legacy path: every sealed
// segment of the snapshot, read whole.
func (x *Export) precheckLegacy(ctx context.Context) error {
	limit := x.e.SealedReadLimit()
	var too []TooLargeSegment
	segs := x.snap.segs
	x.snap.segs = make([]snapSegment, 0, len(segs))
	for _, ss := range segs {
		if x.skipWrongColumns(ctx, ss.seg) {
			continue
		}
		x.snap.segs = append(x.snap.segs, ss)
		if limit <= 0 || ss.seg.State == catalog.StateActive || !ss.seg.LocalPath.Valid {
			continue
		}
		f, err := x.e.footerOf(ctx, ss.seg)
		if errors.Is(err, errSegmentGone) {
			continue
		}
		if err != nil {
			return fmt.Errorf("segment %s: %w", ss.seg.ID, err)
		}
		if n := f.need(x.where.reads(f.layout).union(fetchReads())); f.tooLarge(n, limit) {
			too = append(too, TooLargeSegment{ID: ss.seg.ID, Need: f.readNeed(n), EventBytes: f.eventBytes()})
		}
	}
	if len(too) > 0 {
		return &TooLargeError{Segments: too, Limit: limit}
	}
	return nil
}

// Truncated reports whether more rows matched than the export holds.
// It is false for a sort that is not on timestamp.
func (x *Export) Truncated() bool { return x.truncated }

// skipWrongColumns leaves out a sealed segment whose columns cannot be
// read (#411), naming it in Skipped.
func (x *Export) skipWrongColumns(ctx context.Context, seg catalog.Segment) bool {
	if seg.State == catalog.StateActive || !seg.LocalPath.Valid {
		return false
	}
	if _, err := x.e.footerOf(ctx, seg); !skipWrongColumns(nil, err) {
		return false
	}
	x.snap.skipped = append(x.snap.skipped, seg.ID)
	return true
}

// Skipped names the segments in the range that the export left out: the
// open ones the segment manager does not hold, for example one whose
// recovery waits for disk space, and those whose columns cannot be read
// (#411).
func (x *Export) Skipped() []string { return x.snap.skipped }

// Close releases the segments the export holds and its reader. It may
// be called more than once.
func (x *Export) Close() {
	x.closeOnce.Do(func() {
		for _, s := range x.segs {
			s.free()
		}
		if x.closeSess != nil {
			x.closeSess()
		}
		if x.snap.release != nil {
			x.snap.release()
		}
	})
}

func (s *exportSegment) free() {
	if s.release != nil {
		s.release()
		s.release = nil
	}
}

// exportRequest validates req as Stream did, and compiles its where.
func (e *Executor) exportRequest(ctx context.Context, req Request) ([]SortKey, *segmentWhere, error) {
	if !req.To.After(req.From) {
		return nil, nil, ErrInvalidTimeRange
	}
	if req.MaxTimeRange > 0 && req.To.Sub(req.From) > req.MaxTimeRange {
		return nil, nil, ErrTimeRangeTooLarge
	}
	if err := e.checkRequest(ctx, req); err != nil {
		return nil, nil, err
	}
	sortKeys := req.Sort
	if len(sortKeys) == 0 {
		sortKeys = []SortKey{{Field: "timestamp", Order: "desc"}}
	}
	for _, sk := range sortKeys {
		if !SortableFields[sk.Field] {
			return nil, nil, fmt.Errorf("%w: %s", ErrInvalidSort, sk.Field)
		}
		if sk.Order != "asc" && sk.Order != "desc" {
			return nil, nil, fmt.Errorf("%w: order=%q", ErrInvalidSort, sk.Order)
		}
	}
	timeC := timeSpan(req.From.UTC(), req.To.UTC())
	w, err := newSegmentWhere(req.Filter, e.promotedSnapshot(), []Compiled{timeC}, req.Search)
	if err != nil {
		return nil, nil, err
	}
	return sortKeys, w, nil
}

// chooseKeys is the keys step. Segments are walked in the order Run
// walks them (#210), each read for the first n keys, at or past the
// current last key once n are held, and merged in; the walk stops when
// the next segment cannot hold a row that beats the last key. Both
// conditions keep ties: equal timestamps are decided by segment id and
// position (compareEvents).
func (x *Export) chooseKeys(ctx context.Context) error {
	n := x.req.Limit + 1
	segs := make([]catalog.Segment, len(x.snap.segs))
	byID := make(map[string]snapSegment, len(x.snap.segs))
	for i, ss := range x.snap.segs {
		segs[i] = ss.seg
		byID[ss.seg.ID] = ss
	}
	for _, s := range orderSegments(segs, x.sortKeys) {
		var bound *time.Time
		if len(x.keys) >= n {
			kth := x.keys[n-1].ts
			if (x.desc && s.TimeEnd.Before(kth)) || (!x.desc && s.TimeStart.After(kth)) {
				break
			}
			bound = &kth
		}
		if err := x.addSegment(ctx, byID[s.ID], n, bound); err != nil {
			return err
		}
	}
	if len(x.keys) > x.req.Limit {
		x.truncated = true
		x.keys = x.keys[:x.req.Limit]
	}
	x.releaseUnused()
	return nil
}

// releaseUnused releases the segments with no key left.
func (x *Export) releaseUnused() {
	used := make([]bool, len(x.segs))
	for _, k := range x.keys {
		used[k.seg] = true
	}
	for i, s := range x.segs {
		if !used[i] {
			s.free()
		}
	}
}

// addSegment reads one segment's keys and merges them in. The segment
// is held from before its keys query to the export's end, unless none
// of its keys is kept.
func (x *Export) addSegment(ctx context.Context, ss snapSegment, n int, bound *time.Time) error {
	e := x.e
	id := ss.seg.ID
	open := ss.seg.State == catalog.StateActive
	if open && (e.active == nil || !ss.marked) {
		return nil
	}
	if !open && !ss.seg.LocalPath.Valid || x.skipWrongColumns(ctx, ss.seg) {
		return nil
	}
	s := &exportSegment{ss: ss, open: open}
	if open {
		s.release = e.acquireSegment(id)
	}
	idx := int32(len(x.segs))
	keys, err := x.segmentKeys(ctx, s, idx, n, bound)
	if err != nil || len(keys) == 0 {
		s.free()
		if errors.Is(err, errSkipSegment) {
			return nil
		}
		return err
	}
	x.segs = append(x.segs, s)
	x.merge(keys, n)
	kept := false
	for _, k := range x.keys {
		if k.seg == idx {
			kept = true
			break
		}
	}
	if !kept {
		s.free()
	}
	return nil
}

// errSkipSegment is segmentKeys' answer for a segment the export leaves
// out: an open one unavailable since before the export started (#144),
// or a sealed one whose local file was removed before the export held
// it.
var errSkipSegment = errors.New("skip segment")

// segmentKeys reads the first n keys of one segment, at or past bound
// when set, in the export's order.
func (x *Export) segmentKeys(ctx context.Context, s *exportSegment, idx int32, n int, bound *time.Time) ([]exportKey, error) {
	e := x.e
	id := s.ss.seg.ID
	op := OpGte
	if !x.desc {
		op = OpLte
	}
	var boundC Compiled
	if bound != nil {
		boundC = timeCmp(op, bound.UTC())
	}
	if s.open {
		where, err := x.where.forLayout(openLayout)
		if err != nil {
			return nil, err
		}
		s.where = where
		raw, open, err := e.activeKeys(ctx, id, CombineAnd(where, boundC), x.sortKeys, n, &s.ss.marks)
		exportQueryHook("keys", id)
		if err != nil {
			if skipForExport(ctx, id, err) {
				return nil, errSkipSegment
			}
			return nil, exportReadErr(id, err)
		}
		if !open {
			return nil, errSealedDuringExport(id)
		}
		afterKeys(id, raw)
		out := make([]exportKey, 0, len(raw))
		for _, k := range raw {
			ts, ok := k[0].(time.Time)
			f, ok1 := asInt64(k[len(k)-2])
			r, ok2 := asInt64(k[len(k)-1])
			if !ok || !ok1 || !ok2 {
				return nil, fmt.Errorf("segment %s: unexpected row key %v", id, k)
			}
			out = append(out, exportKey{ts: ts.UTC(), seg: idx, file: int32(f), num: r})
		}
		return out, nil
	}

	dir := "ASC"
	if x.desc {
		dir = "DESC"
	}
	var out []exportKey
	err := e.runSealed(ctx, sealedStmt{
		seg: s.ss.seg, form: formKeys, hold: holdCaller, aggJSON: true,
		reads: x.where.reads,
		where: func(l Layout) (Compiled, error) {
			where, err := x.where.forLayout(l)
			return CombineAnd(where, boundC), err
		},
		// A run with no rows leaves the segment's where set and no keys.
		skipped: func(f *footer) {
			if where, err := x.where.forLayout(f.layout); err == nil {
				s.where = where
			}
		},
		// The export holds the segment from its keys statement's grant
		// to its end (#230). A remover may have changed or removed the
		// segment's file before then: read from where it is now, or
		// leave it out once it has none, as if removed before the
		// snapshot.
		granted: func(cur catalog.Segment) (catalog.Segment, error) {
			if s.release == nil { // once, though a retry calls this again
				s.release = e.acquireSegment(id)
			}
			row, err := e.cat.GetSegment(ctx, id)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return cur, errSkipSegment
				}
				return cur, fmt.Errorf("segment %s: %w", id, err)
			}
			if !row.LocalPath.Valid || row.LocalPath.String == "" {
				return cur, errSkipSegment
			}
			s.ss.seg.LocalPath = row.LocalPath
			s.ss.seg.ParquetSHA256 = row.ParquetSHA256
			return s.ss.seg, nil
		},
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			where, err := x.where.forLayout(f.layout)
			if err != nil {
				return false, fmt.Errorf("segment %s: %w", id, err)
			}
			s.where = where
			where = CombineAnd(where, boundC)
			from, args := f.layout.filtered(f.positions(seg.LocalPath.String), where)
			q := `SELECT "timestamp", file_row_number FROM ` + from
			q += ` ORDER BY "timestamp" ` + dir + `, file_row_number ` + dir + fmt.Sprintf(" LIMIT %d", n)
			rows, err := conn.QueryContext(ctx, q, args...)
			exportQueryHook("keys", id)
			if err != nil {
				return false, fmt.Errorf("segment %s: reading keys: %w", id, err)
			}
			defer rows.Close()
			out, s.unsorted = nil, false // it may run again
			for rows.Next() {
				k := exportKey{seg: idx}
				if err := rows.Scan(&k.ts, &k.num); err != nil {
					return false, fmt.Errorf("segment %s: scan: %w", id, err)
				}
				k.ts = k.ts.UTC()
				// In a Parquet sorted by timestamp, as seals write them, the
				// positions follow the order; one that does not is read by
				// position lists.
				if l := len(out); l > 0 && ((x.desc && k.num > out[l-1].num) || (!x.desc && k.num < out[l-1].num)) {
					s.unsorted = true
				}
				out = append(out, k)
			}
			if err := rows.Err(); err != nil {
				return false, fmt.Errorf("segment %s: reading keys: %w", id, err)
			}
			return false, nil
		},
	})
	if errors.Is(err, errSegmentGone) {
		return nil, errSkipSegment
	}
	if skipWrongColumns(nil, err) {
		// Its data cannot be read (#425).
		x.snap.skipped = append(x.snap.skipped, id)
		return nil, errSkipSegment
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// compareKeys orders two keys as compareEvents orders their rows.
func (x *Export) compareKeys(a, b *exportKey) int {
	return compareEvents(x.event(a), x.event(b), x.sortKeys)
}

// event is a key as a ResultEvent with only what compareEvents reads.
func (x *Export) event(k *exportKey) ResultEvent {
	kind := byte(rowParquet)
	if x.segs[k.seg].open {
		kind = rowOpen
	}
	return ResultEvent{Timestamp: k.ts, SegmentID: x.segs[k.seg].ss.seg.ID, row: rowPos{kind: kind, file: int64(k.file), num: k.num}}
}

// merge merges add, one segment's keys in order, into x.keys and keeps
// the first n.
func (x *Export) merge(add []exportKey, n int) {
	out := make([]exportKey, 0, min(n, len(x.keys)+len(add)))
	i, j := 0, 0
	for len(out) < n && (i < len(x.keys) || j < len(add)) {
		if j >= len(add) || (i < len(x.keys) && x.compareKeys(&x.keys[i], &add[j]) <= 0) {
			out = append(out, x.keys[i])
			i++
		} else {
			out = append(out, add[j])
			j++
		}
	}
	x.keys = out
}

// Stream hands the export's rows to fn in order, and returns how many it
// handed. An error from fn stops it and is returned.
//
// A run of at least exportStreamRun consecutive rows from one sealed
// segment is read by one query and streamed. Shorter runs, where
// segments alternate, are read in windows of about exportWindowBytes,
// one query per segment a window, and handed on from memory. An open
// segment's rows are read in pages by rowid, each query closed before
// its rows reach fn: its rows hold the segment's database until they
// close, and a reopen waits for that (#204, #217).
func (x *Export) Stream(ctx context.Context, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	if x.req.Limit <= 0 {
		return 0, nil
	}
	ctx = x.withSess(ctx)
	n, err := x.stream(ctx, cols, fn)
	return n, x.e.openOOM(ctx, err)
}

func (x *Export) stream(ctx context.Context, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	if x.legacy {
		return x.streamLegacy(ctx, cols, fn)
	}
	sent := 0
	emit := func(ev ResultEvent) error {
		x.started = true
		if err := fn(ev); err != nil {
			return err
		}
		sent++
		return nil
	}
	var window []int
	var windowBytes int64
	flush := func() error {
		if len(window) == 0 {
			return nil
		}
		err := x.fetchWindow(ctx, cols, window, emit)
		window, windowBytes = window[:0], 0
		return err
	}
	for i := 0; i < len(x.keys); {
		j := i + 1
		for j < len(x.keys) && x.keys[j].seg == x.keys[i].seg {
			j++
		}
		s := x.segs[x.keys[i].seg]
		if j-i >= exportStreamRun && !s.unsorted {
			if err := flush(); err != nil {
				return sent, err
			}
			if err := x.streamRun(ctx, cols, s, x.keys[i:j], emit); err != nil {
				return sent, err
			}
			i = j
			continue
		}
		est := x.rowBytes(s)
		for k := i; k < j; k++ {
			if len(window) > 0 && windowBytes+est > exportWindowBytes {
				if err := flush(); err != nil {
					return sent, err
				}
				// The window just read may have corrected the estimate.
				est = x.rowBytes(s)
			}
			window = append(window, k)
			windowBytes += est
		}
		i = j
	}
	return sent, flush()
}

// EachAttributes hands fn the timestamp and attributes of every row the
// export holds, in no particular order: one query per sealed segment,
// pages of an open one. It is the CSV export's first pass, which only
// collects attribute names.
func (x *Export) EachAttributes(ctx context.Context, fn func(ResultEvent) error) error {
	if x.req.Limit <= 0 {
		return nil
	}
	ctx = x.withSess(ctx)
	return x.e.openOOM(ctx, x.eachAttributes(ctx, fn))
}

func (x *Export) eachAttributes(ctx context.Context, fn func(ResultEvent) error) error {
	if x.legacy {
		_, err := x.streamLegacy(ctx, StreamAttributes, fn)
		return err
	}
	bySeg := make([][]exportKey, len(x.segs))
	for _, k := range x.keys {
		bySeg[k.seg] = append(bySeg[k.seg], k)
	}
	for i, keys := range bySeg {
		if len(keys) == 0 {
			continue
		}
		if err := x.fetchGroup(ctx, StreamAttributes, x.segs[i], keys, func(_ exportKey, ev ResultEvent) error { return fn(ev) }); err != nil {
			return err
		}
	}
	return nil
}

// columnsFor is the select list for cols on a segment with the given
// layout: a storedRow's, whole.
func columnsFor(cols StreamColumns, layout Layout) string {
	if cols == StreamAttributes {
		return attributesOnlyList
	}
	return fetchCols{}.list(false, layout)
}

// missingRow is the error of a key whose row a fetch did not find.
func missingRow(id string, k exportKey) error {
	return fmt.Errorf("segment %s: row %d of file %d went missing during the export", id, k.num, k.file)
}

// streamRun reads one segment's run of consecutive export rows and
// hands them to emit in order.
func (x *Export) streamRun(ctx context.Context, cols StreamColumns, s *exportSegment, keys []exportKey, emit func(ResultEvent) error) error {
	if s.open {
		for start := 0; start < len(keys); start += activeExportPage {
			page := keys[start:min(start+activeExportPage, len(keys))]
			evs, err := x.fetchOpen(ctx, cols, s, page)
			if err != nil {
				return err
			}
			for _, ev := range evs {
				if err := emit(ev); err != nil {
					return err
				}
			}
		}
		return nil
	}
	// A run is read in sub-runs of about a window's bytes, so DuckDB
	// never sorts more than that of the segment's rows at once. A
	// sub-run stops once its rows' actual bytes pass the window (#173),
	// and the next starts from the next key with the corrected estimate.
	for start := 0; start < len(keys); {
		end := min(start+x.rowsPerSubRun(s), len(keys))
		buf, err := x.readSubRun(ctx, cols, s, keys[start:end])
		if err != nil {
			return err
		}
		for _, ev := range buf {
			if err := emit(ev); err != nil {
				return err
			}
		}
		start += len(buf)
	}
	return nil
}

// readSubRun reads keys' rows from the front, in order, until their
// decoded bytes pass exportSubRunBytes; at least one row. The rows are
// buffered and the statement's grant released before they are handed
// on (#173), so a stalled client holds no grant.
func (x *Export) readSubRun(ctx context.Context, cols StreamColumns, s *exportSegment, keys []exportKey) ([]ResultEvent, error) {
	id := s.ss.seg.ID
	var buf []ResultEvent
	err := x.e.runSealed(ctx, sealedStmt{
		seg: s.ss.seg, form: formExport, hold: holdCaller, started: func() bool { return x.started }, buffered: true,
		reads: func(l Layout) readSet { return exportReads(cols).union(x.where.reads(l)) },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			buf = buf[:0]
			lo, hi := keys[0].num, keys[0].num
			for _, k := range keys {
				lo, hi = min(lo, k.num), max(hi, k.num)
			}
			// The clause again only where other rows lie between the keys.
			where := rowsBetween(lo, hi, Compiled{})
			if hi-lo+1 != int64(len(keys)) {
				where = rowsBetween(lo, hi, s.where)
			}
			from, args := f.layout.filtered(f.positions(seg.LocalPath.String), where)
			q := "SELECT " + columnsFor(cols, f.layout) + ", file_row_number FROM " + from
			q += " ORDER BY " + parquetRowOrder(x.desc)
			rows, err := conn.QueryContext(ctx, q, args...)
			exportQueryHook("fetch", id)
			if err != nil {
				return x.started, fmt.Errorf("segment %s: reading rows: %w", id, err)
			}
			defer rows.Close()
			next, extras := 0, 0
			var bytes int64
			errFull := errors.New("window full")
			err = scanRows(rows, id, cols, func(ev ResultEvent, frn int64) error {
				switch {
				case next < len(keys) && frn == keys[next].num:
					ev.row = rowPos{kind: rowParquet, num: frn}
					next++
					bytes += rowSize(ev)
					buf = append(buf, ev)
					if bytes > exportSubRunBytes() && next < len(keys) {
						return errFull
					}
					return nil
				case next >= len(keys) || (x.desc && frn > keys[next].num) || (!x.desc && frn < keys[next].num):
					// A matching row that is not one of the export's: only in a
					// Parquet that is not sorted by timestamp.
					extras++
					return nil
				}
				return missingRow(id, keys[next])
			})
			if errors.Is(err, errFull) {
				err = nil
			} else if err == nil && next < len(keys) {
				err = missingRow(id, keys[next])
			}
			if err != nil {
				return x.started, err
			}
			if extras > len(keys) {
				s.unsorted = true
			}
			if cols == StreamAll && len(buf) > 0 {
				s.rowBytes = clampRowBytes(bytes / int64(len(buf)))
			}
			return x.started, nil
		},
	})
	return buf, err
}

// exportReads is what an export fetch of cols reads.
func exportReads(cols StreamColumns) readSet {
	if cols == StreamAttributes {
		return readSet{colAttributes: readSelect}
	}
	return fetchReads()
}

// fetchWindow reads the rows of the keys at idxs, a window of short
// runs, one query per segment, and hands them to emit in order.
func (x *Export) fetchWindow(ctx context.Context, cols StreamColumns, idxs []int, emit func(ResultEvent) error) error {
	bySeg := map[int32][]exportKey{}
	var order []int32
	for _, i := range idxs {
		k := x.keys[i]
		if _, ok := bySeg[k.seg]; !ok {
			order = append(order, k.seg)
		}
		bySeg[k.seg] = append(bySeg[k.seg], k)
	}
	type pos struct {
		seg  int32
		file int32
		num  int64
	}
	got := make(map[pos]ResultEvent, len(idxs))
	for _, si := range order {
		s := x.segs[si]
		var bytes int64
		err := x.fetchGroup(ctx, cols, s, bySeg[si], func(k exportKey, ev ResultEvent) error {
			got[pos{si, k.file, k.num}] = ev
			bytes += rowSize(ev)
			return nil
		})
		if err != nil {
			return err
		}
		if cols == StreamAll {
			s.rowBytes = clampRowBytes(bytes / int64(len(bySeg[si])))
		}
	}
	for _, i := range idxs {
		k := x.keys[i]
		if err := emit(got[pos{k.seg, k.file, k.num}]); err != nil {
			return err
		}
	}
	return nil
}

// fetchGroup reads the rows of keys, all of segment s, and hands each
// with its key to each, in no particular order. Every key must have its
// row.
func (x *Export) fetchGroup(ctx context.Context, cols StreamColumns, s *exportSegment, keys []exportKey, each func(exportKey, ResultEvent) error) error {
	if s.open {
		page := activeExportPage
		if cols == StreamAttributes {
			page = exportInMax
		}
		for start := 0; start < len(keys); start += page {
			part := keys[start:min(start+page, len(keys))]
			evs, err := x.fetchOpen(ctx, cols, s, part)
			if err != nil {
				return err
			}
			for i, ev := range evs {
				if err := each(part[i], ev); err != nil {
					return err
				}
			}
		}
		return nil
	}
	// Rows are buffered inside the grant and handed on after its
	// release. A buffered window's keys are already about
	// exportWindowBytes and are read by one statement; the CSV's first
	// pass reads a segment's keys in groups of about exportWindowBytes of
	// attributes by its estimate, corrected after each group.
	type got struct {
		k  exportKey
		ev ResultEvent
	}
	var buf []got
	for start := 0; start < len(keys); {
		size := len(keys)
		if cols == StreamAttributes {
			size = int(max(1, exportWindowBytes/x.attrRowBytes(s)))
		}
		part := keys[start:min(start+size, len(keys))]
		start += len(part)
		err := x.e.runSealed(ctx, sealedStmt{
			seg: s.ss.seg, form: formExport, hold: holdCaller, started: func() bool { return x.started }, buffered: true,
			reads: func(l Layout) readSet { return exportReads(cols).union(x.where.reads(l)) },
			run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
				buf = buf[:0]
				return x.started, x.fetchGroupSealed(ctx, conn, cols, s, seg.LocalPath.String, f, part, func(k exportKey, ev ResultEvent) error {
					buf = append(buf, got{k, ev})
					return nil
				})
			},
		})
		if err != nil {
			return err
		}
		var bytes int64
		for _, g := range buf {
			bytes += attrRowSize(g.ev)
			if err := each(g.k, g.ev); err != nil {
				return err
			}
		}
		if cols == StreamAttributes && len(buf) > 0 {
			s.attrBytes = clampRowBytes(bytes / int64(len(buf)))
		}
		clear(buf)
	}
	return nil
}

// attrRowBytes is segment s's estimate of a row's timestamp and
// attributes, exportDefaultRowBytes until a group has been read.
func (x *Export) attrRowBytes(s *exportSegment) int64 {
	if s.attrBytes <= 0 {
		s.attrBytes = exportDefaultRowBytes
	}
	return s.attrBytes
}

// attrRowSize is about how many bytes the CSV's first pass holds of ev.
func attrRowSize(ev ResultEvent) int64 { return int64(len(ev.Attributes) + 64) }

// fetchGroupSealed is fetchGroup's statements on a sealed segment, on
// conn.
func (x *Export) fetchGroupSealed(ctx context.Context, conn *sql.Conn, cols StreamColumns, s *exportSegment, path string, f *footer, keys []exportKey, each func(exportKey, ResultEvent) error) error {
	id := s.ss.seg.ID
	run := func(sqlText string, args []any, want map[int64]exportKey) (int, error) {
		rows, err := conn.QueryContext(ctx, sqlText, args...)
		exportQueryHook("fetch", id)
		if err != nil {
			return 0, fmt.Errorf("segment %s: reading rows: %w", id, err)
		}
		defer rows.Close()
		extras := 0
		err = scanRows(rows, id, cols, func(ev ResultEvent, frn int64) error {
			k, ok := want[frn]
			if !ok {
				extras++
				return nil
			}
			delete(want, frn)
			ev.row = rowPos{kind: rowParquet, num: frn}
			return each(k, ev)
		})
		if err != nil {
			return extras, err
		}
		for _, k := range want {
			return extras, missingRow(id, k)
		}
		return extras, nil
	}
	if !s.unsorted {
		want := make(map[int64]exportKey, len(keys))
		lo, hi := keys[0].num, keys[0].num
		for _, k := range keys {
			want[k.num] = k
			lo, hi = min(lo, k.num), max(hi, k.num)
		}
		where := rowsBetween(lo, hi, Compiled{})
		if hi-lo+1 != int64(len(keys)) {
			where = rowsBetween(lo, hi, s.where)
		}
		from, args := f.layout.filtered(f.positions(path), where)
		q := "SELECT " + columnsFor(cols, f.layout) + ", file_row_number FROM " + from
		extras, err := run(q, args, want)
		if extras > len(keys) {
			s.unsorted = true
		}
		return err
	}
	for start := 0; start < len(keys); start += exportInMax {
		part := keys[start:min(start+exportInMax, len(keys))]
		want := make(map[int64]exportKey, len(part))
		args := make([]any, len(part))
		for i, k := range part {
			want[k.num] = k
			args[i] = k.num
		}
		q := "SELECT " + columnsFor(cols, f.layout) + ", file_row_number FROM " + f.positions(path) +
			" WHERE file_row_number IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(part)), ", ") + ")"
		if _, err := run(q, args, want); err != nil {
			return err
		}
	}
	return nil
}

// fetchOpen reads keys' rows from open segment s, in keys' order.
func (x *Export) fetchOpen(ctx context.Context, cols StreamColumns, s *exportSegment, keys []exportKey) ([]ResultEvent, error) {
	id := s.ss.seg.ID
	rks := make([]rowKey, len(keys))
	for i, k := range keys {
		rks[i] = rowKey{int64(k.file), k.num}
	}
	evs, missing, open, err := x.e.fetchActivePage(ctx, id, cols, rks)
	exportQueryHook("fetch", id)
	if err != nil {
		return nil, exportReadErr(id, err)
	}
	if !open {
		return nil, errSealedDuringExport(id)
	}
	if missing != nil {
		return nil, fmt.Errorf("segment %s: row %d of file %d went missing during the export", id, missing.row, missing.file)
	}
	return evs, nil
}

// rowBytes is segment s's row size estimate for windows and streamed
// sub-runs: the average bytes of its rows in the last query that read
// them all, clamped, and exportDefaultRowBytes until one has. A Parquet footer's sizes are
// not used: dictionary-encoded text (repeated log lines) decodes to
// many times its encoded size, so a window sized from them could hold
// far more than exportWindowBytes.
func (x *Export) rowBytes(s *exportSegment) int64 {
	if s.rowBytes <= 0 {
		s.rowBytes = exportDefaultRowBytes
	}
	return s.rowBytes
}

func clampRowBytes(n int64) int64 {
	return min(max(n, exportMinRowBytes), max(exportWindowBytes, exportMinRowBytes))
}

// exportSubRunBytes bounds the rows a streamed run buffers while it
// holds its grant (#173): a window, so a streamed run reads as few
// statements as a buffered window does (the user's decision after the
// droplet runs; the export's Go heap is about a window more than main's).
func exportSubRunBytes() int64 { return max(exportWindowBytes, 1) }

// rowsPerSubRun is how many rows of s fit exportSubRunBytes by its
// row size estimate; at least one.
func (x *Export) rowsPerSubRun(s *exportSegment) int {
	return int(max(1, exportSubRunBytes()/x.rowBytes(s)))
}

// rowSize is about how many bytes ev holds.
func rowSize(ev ResultEvent) int64 {
	return int64(len(ev.Message.String) + len(ev.Raw) + len(ev.Attributes) + len(ev.Service.String) +
		len(ev.Level.String) + len(ev.Host.String) + len(ev.Source) + 64)
}

// streamLegacy is the export for a sort not on timestamp: each segment
// read in turn, in catalog order, sorted on its own. Search pages merge
// such sorts across segments (#245); this export does not.
func (x *Export) streamLegacy(ctx context.Context, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	ctx = x.withSess(ctx)
	segs := make([]catalog.Segment, len(x.snap.segs))
	byID := make(map[string]snapSegment, len(x.snap.segs))
	for i, ss := range x.snap.segs {
		segs[i] = ss.seg
		byID[ss.seg.ID] = ss
	}
	orderBy := orderBySQL(x.sortKeys)
	sent := 0
	for _, s := range orderSegments(segs, x.sortKeys) {
		if sent >= x.req.Limit {
			break
		}
		n, err := x.e.streamSegment(ctx, byID[s.ID], x.where, x.sortKeys, orderBy, x.req.Limit-sent, cols, fn)
		sent += n
		if err != nil {
			return sent, err
		}
	}
	return sent, nil
}

// streamSegment hands a sealed segment's rows to fn from inside the
// statement's grant: a Go caller that stalls in fn holds the grant. Only
// Go callers reach it (the legacy, non-timestamp export; #173 review
// nit 10), and the HTTP export never sorts by another field.
func (e *Executor) streamSegment(ctx context.Context, ss snapSegment, w *segmentWhere, sortKeys []SortKey, orderBy string, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	s := ss.seg
	if s.State == catalog.StateActive {
		release := e.acquireSegment(s.ID)
		defer release()
		if e.active == nil || !ss.marked {
			return 0, nil
		}
		return e.streamActive(ctx, s.ID, w, sortKeys, ss.marks, limit, cols, fn)
	}
	if !s.LocalPath.Valid {
		return 0, nil
	}
	n := 0
	st := sealedStmt{
		seg: s, form: formExport, where: w.forLayout,
		reads: func(l Layout) readSet { return w.reads(l).union(exportReads(cols)) },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			where, err := w.forLayout(f.layout)
			if err != nil {
				return false, err
			}
			from, args := f.layout.filtered(f.positions(seg.LocalPath.String), where)
			// Ties go in the order Run pages them in (#232).
			desc := strings.EqualFold(sortKeys[0].Order, "desc")
			tail := " ORDER BY " + orderBy + ", " + parquetRowOrder(desc) + fmt.Sprintf(" LIMIT %d", limit)
			rows, err := conn.QueryContext(ctx, "SELECT "+columnsFor(cols, f.layout)+" FROM "+from+tail, args...)
			if err != nil {
				return n > 0, fmt.Errorf("segment %s: querying sealed: %w", seg.ID, err)
			}
			defer rows.Close()
			got, err := scanStream(rows, seg.ID, cols, fn)
			n += got
			return n > 0, err
		},
	}
	err := e.runSealed(ctx, st)
	if n > 0 && IsDataError(err) {
		// Rows were handed on, so the file was not read again to be sure.
		// Do it without them, for the next export to leave it out (#425).
		sent := n
		fn, st.buffered = func(ResultEvent) error { return nil }, true
		if ferr := e.runSealed(ctx, st); skipWrongColumns(nil, ferr) {
			err = ferr
		}
		n = sent
	}
	if errors.Is(err, errSegmentGone) {
		return n, nil
	}
	return n, err
}

// scanStream hands each row of rows to fn, as Stream does.
func scanStream(rows *sql.Rows, segmentID string, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	n := 0
	row := storedRow{attrsOnly: cols == StreamAttributes}
	for rows.Next() {
		if err := rows.Scan(row.dest()...); err != nil {
			return n, fmt.Errorf("segment %s: scan: %w", segmentID, err)
		}
		if err := fn(row.event(segmentID)); err != nil {
			return n, err
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return n, fmt.Errorf("segment %s: %w", segmentID, err)
	}
	return n, nil
}

// snapshot is what an export reads: the segments in its range when it
// started and, for each open one, the last rowid of each of its two
// files then (#217). Rows are only ever appended to an open segment and
// a row keeps its rowid while the segment is open, so the rows at or
// under the marks are exactly the rows written before the export
// started. It covers ingestion only: a segment removed later (retention,
// a rehydrated delete) before the export holds it is left out.
type snapshot struct {
	segs []snapSegment
	// release ends the leases segmentsFor took on its open segments
	// (#209); Close runs it.
	release func()
	// skipped names the open segments left out because the segment
	// manager does not hold them (#230).
	skipped []string
}

// snapSegment is one segment of a snapshot.
type snapSegment struct {
	seg catalog.Segment
	// marked is set for an open segment whose marks were taken. An open
	// segment without them was unreadable while the disk is full when
	// the snapshot was taken, and is not read.
	marked bool
	marks  [2]int64
}

// takeSnapshot fills snap for req: the segments in range, and the marks
// of each open one. An open segment's bounds are widened to the rows
// under its marks, which a late event written after the segment list
// was read can reach. An open segment is leased (#209): one that is
// sealing gives its marks from its reader, and its keys stay valid
// there through the switch to its Parquet. One whose seal finished
// before its lease is read as the sealed segment it now is. A sealing
// segment whose reader cannot open is ErrSegmentSealing.
func (e *Executor) takeSnapshot(ctx context.Context, req Request, snap *snapshot) error {
	segs, release, err := e.segmentsFor(ctx, req.From, req.To)
	snap.release = release
	if err != nil {
		return fmt.Errorf("listing segments: %w", err)
	}
	snap.segs = make([]snapSegment, 0, len(segs))
	for _, s := range segs {
		ss := snapSegment{seg: s}
		if s.State == catalog.StateActive && e.active != nil {
			marks, open, err := e.activeMarks(ctx, s.ID)
			switch {
			case err != nil:
				if !skipForExport(ctx, s.ID, err) {
					return exportReadErr(s.ID, err)
				}
			case open:
				ss.marked, ss.marks = true, marks
				// The manager widens a segment's bounds before it writes
				// rows, so bounds read after the marks cover every row
				// under them.
				if b, ok := e.active.(activeBounds); ok {
					if lo, hi, ok := b.ActiveBounds(s.ID); ok {
						if lo.Before(ss.seg.TimeStart) {
							ss.seg.TimeStart = lo
						}
						if hi.After(ss.seg.TimeEnd) {
							ss.seg.TimeEnd = hi
						}
					}
				}
			default:
				cur, err := e.cat.GetSegment(ctx, s.ID)
				if errors.Is(err, sql.ErrNoRows) {
					// An empty segment's seal removes its row.
					continue
				}
				if err != nil {
					return fmt.Errorf("segment %s: %w", s.ID, err)
				}
				if cur.State == catalog.StateActive {
					// The manager still has bounds for a segment it holds
					// but cannot read now: its rows can be read once that
					// ends. One it does not hold at all (recovery
					// deferred on a full disk) is left out and named, as
					// a search leaves it out.
					if b, ok := e.active.(activeBounds); ok {
						if _, _, ok := b.ActiveBounds(s.ID); ok {
							return errSealingAtStart(s.ID)
						}
					}
					snap.skipped = append(snap.skipped, s.ID)
					continue
				}
				if cur.TimeStart.After(req.To) || cur.TimeEnd.Before(req.From) {
					continue
				}
				ss.seg = cur
			}
		}
		snap.segs = append(snap.segs, ss)
	}
	return nil
}

// marksSQL reads the last rowid of each of an open segment's files, -1
// for an empty one.
var marksSQL = fmt.Sprintf(`SELECT (SELECT COALESCE(max(rowid), -1) FROM %s.main.events), (SELECT COALESCE(max(rowid), -1) FROM %s.main.events)`,
	quoteIdent(duckdb.CatalogA), quoteIdent(duckdb.CatalogB))

// activeMarks reads an open segment's marks; open is false when it is
// no longer open, or sealing.
func (e *Executor) activeMarks(ctx context.Context, id string) ([2]int64, bool, error) {
	var marks [2]int64
	rows, open, err := e.openQuery(ctx, id, marksSQL)
	if err != nil || !open {
		return marks, open, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return marks, true, err
		}
		return marks, true, fmt.Errorf("reading the marks of segment %s: no row", id)
	}
	if err := rows.Scan(&marks[0], &marks[1]); err != nil {
		return marks, true, fmt.Errorf("reading the marks of segment %s: %w", id, err)
	}
	return marks, true, rows.Err()
}

// streamActive is streamSegment for an open segment, read up to its
// marks. The rows of a query hold the segment's database until they
// close, and a reopen waits for that (#204), so they must never be open
// while fn writes to a client that may be slow.
//
// So one query picks the rows by their keys alone: the sort keys, then
// the row's file and rowid (duckdb.KeyedEventsView), a total order.
// The rows are then fetched by rowid, activeExportPage at a time, each
// fetch closed before its rows reach fn. A rowid never changes while the
// segment is open, so the fetch is exact.
func (e *Executor) streamActive(ctx context.Context, id string, w *segmentWhere, sortKeys []SortKey, marks [2]int64, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	where, err := w.forLayout(openLayout)
	if err != nil {
		return 0, err
	}
	keys, open, err := e.activeKeys(ctx, id, where, sortKeys, limit, &marks)
	if err != nil {
		if skipForExport(ctx, id, err) {
			return 0, nil
		}
		return 0, exportReadErr(id, err)
	}
	if !open {
		return 0, errSealedDuringExport(id)
	}
	afterKeys(id, keys)
	rks, err := rowKeysOf(id, keys)
	if err != nil {
		return 0, err
	}
	n := 0
	for start := 0; start < len(rks); start += activeExportPage {
		evs, missing, open, err := e.fetchActivePage(ctx, id, cols, rks[start:min(start+activeExportPage, len(rks))])
		if err != nil {
			return n, exportReadErr(id, err)
		}
		if !open {
			return n, errSealedDuringExport(id)
		}
		if missing != nil {
			return n, fmt.Errorf("segment %s: row %d of file %d went missing during the export", id, missing.row, missing.file)
		}
		for _, ev := range evs {
			if err := fn(ev); err != nil {
				return n, err
			}
			n++
		}
	}
	return n, nil
}

// afterActiveKeys, when set by a test, runs between an open segment's
// keys query and its fetches, and may change the keys. It is an
// unsynchronized package variable: tests that set it must not run in
// parallel.
var afterActiveKeys func(id string, keys [][]any)

func afterKeys(id string, keys [][]any) {
	if afterActiveKeys != nil {
		afterActiveKeys(id, keys)
	}
}

// exportQueries, when set by a test, is told of each keys ("keys") and
// row ("fetch") query an export runs, with the segment's id. It is an
// unsynchronized package variable, like afterActiveKeys.
var exportQueries func(kind, id string)

func exportQueryHook(kind, id string) {
	if exportQueries != nil {
		exportQueries(kind, id)
	}
}

// activeKeys returns the keys of the first limit rows of an open
// segment that match where, in the order sortKeys give, then file and
// rowid in the direction of the first sort key (#232): each key is the
// sort key values, the file and the rowid. With marks, only rows at or
// under them are read. open is false when the segment is no longer
// open, or sealing.
func (e *Executor) activeKeys(ctx context.Context, id string, where Compiled, sortKeys []SortKey, limit int, marks *[2]int64) ([][]any, bool, error) {
	tie := "asc"
	if strings.EqualFold(sortKeys[0].Order, "desc") {
		tie = "desc"
	}
	keys := append(append([]SortKey(nil), sortKeys...),
		SortKey{Field: duckdb.KeyFileColumn, Order: tie},
		SortKey{Field: duckdb.KeyRowColumn, Order: tie})
	order := make([]string, len(keys))
	keyCols := make([]string, len(keys))
	for i, k := range keys {
		dir := "ASC"
		if k.Order == "desc" {
			dir = "DESC"
		}
		order[i] = quoteIdent(k.Field) + " " + dir + " NULLS LAST"
		keyCols[i] = fmt.Sprintf("%s AS lp_k%d", quoteIdent(k.Field), i)
	}
	var conds []string
	var args []any
	if where.SQL != "" {
		conds = append(conds, "("+where.SQL+")")
		args = append(args, where.Args...)
	}
	if marks != nil {
		file, row := quoteIdent(duckdb.KeyFileColumn), quoteIdent(duckdb.KeyRowColumn)
		conds = append(conds, fmt.Sprintf("((%s = 0 AND %s <= ?) OR (%s = 1 AND %s <= ?))", file, row, file, row))
		args = append(args, marks[0], marks[1])
	}
	src := openLayout.Masked(duckdb.KeyedEventsView, where)
	sqlText := "SELECT " + strings.Join(keyCols, ", ") + " FROM " + src
	if len(conds) > 0 {
		sqlText += " WHERE " + strings.Join(conds, " AND ")
	}
	sqlText += " ORDER BY " + strings.Join(order, ", ") + fmt.Sprintf(" LIMIT %d", limit)
	rows, open, err := e.openQuery(ctx, id, sqlText, args...)
	if err != nil || !open {
		return nil, open, err
	}
	defer rows.Close()
	out, err := scanKeys(rows, id, len(keys))
	return out, true, err
}

// scanKeys reads the keys of rows: the sort keys, then the file and the
// rowid.
func scanKeys(rows *sql.Rows, segmentID string, nKeys int) ([][]any, error) {
	var out [][]any
	for rows.Next() {
		k := make([]any, nKeys)
		dest := make([]any, nKeys)
		for i := range k {
			dest[i] = &k[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("segment %s: scan: %w", segmentID, err)
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("segment %s: %w", segmentID, err)
	}
	return out, nil
}

// rowKey is a row of an open segment: its file and its rowid there.
type rowKey struct{ file, row int64 }

// rowKeysOf takes the file and rowid, the last two values, of each of
// an open segment's keys.
func rowKeysOf(id string, keys [][]any) ([]rowKey, error) {
	out := make([]rowKey, len(keys))
	for i, k := range keys {
		f, ok1 := asInt64(k[len(k)-2])
		r, ok2 := asInt64(k[len(k)-1])
		if !ok1 || !ok2 {
			return nil, fmt.Errorf("segment %s: unexpected row key %v", id, k[len(k)-2:])
		}
		out[i] = rowKey{f, r}
	}
	return out, nil
}

// fetchActivePage reads the rows at keys from the segment's files, and
// returns them in keys' order. open is false when the segment is no
// longer open, or sealing. missing is the first key whose row was not
// found, when one was not. With StreamAll, a search's page reads the
// columns its request's form asks for (#142).
func (e *Executor) fetchActivePage(ctx context.Context, segmentID string, cols StreamColumns, keys []rowKey) ([]ResultEvent, *rowKey, bool, error) {
	fc := fetchColsOf(ctx)
	columnsOf := func(layout Layout) string {
		if cols == StreamAll {
			return fc.list(true, layout)
		}
		return columnsFor(cols, layout)
	}
	// Rows are read from a file's own table with the columns it has, the
	// statement of before #143 for a file from before it: a view costs
	// each fetch its binding, and the projection of an old file more.
	// Without the files' tables known, from the file's view.
	var legacy [2]bool
	known := false
	if src, ok := e.active.(activeTables); ok {
		legacy, known = src.LegacyFiles(segmentID)
	}
	cats := [2]string{duckdb.CatalogA, duckdb.CatalogB}
	ids := [2][]any{}
	for _, k := range keys {
		if k.file != 0 && k.file != 1 {
			return nil, nil, true, fmt.Errorf("segment %s: unexpected file %d", segmentID, k.file)
		}
		ids[k.file] = append(ids[k.file], k.row)
	}
	got := make(map[rowKey]ResultEvent, len(keys))
	for f, list := range ids {
		if len(list) == 0 {
			continue
		}
		marks := strings.TrimSuffix(strings.Repeat("?, ", len(list)), ", ")
		// The file's view reads a file from before #143 as version 2
		// rows too.
		sqlText := "SELECT " + columnsOf(openLayout) + ", " + duckdb.KeyRowColumn + " FROM " + duckdb.FileEventsView(f) + " WHERE " + duckdb.KeyRowColumn + " IN (" + marks + ")"
		if known {
			layout := openLayout
			if legacy[f] {
				layout = nil
			}
			sqlText = "SELECT " + columnsOf(layout) + ", rowid FROM " + quoteIdent(cats[f]) + ".main.events WHERE rowid IN (" + marks + ")"
		}
		rows, open, err := e.openQuery(ctx, segmentID, sqlText, list...)
		if err != nil || !open {
			return nil, nil, open, err
		}
		each := func(ev ResultEvent, rowid int64) error {
			ev.row = rowPos{kind: rowOpen, file: int64(f), num: rowid}
			got[rowKey{int64(f), rowid}] = ev
			return nil
		}
		if cols == StreamAll {
			err = scanFetched(rows, segmentID, fc, each)
		} else {
			err = scanRows(rows, segmentID, cols, each)
		}
		_ = rows.Close()
		if err != nil {
			return nil, nil, true, err
		}
	}
	out := make([]ResultEvent, 0, len(keys))
	for _, rk := range keys {
		ev, ok := got[rk]
		if !ok {
			return nil, &rk, true, nil
		}
		out = append(out, ev)
	}
	return out, nil, true, nil
}

// asInt64 converts an integer DuckDB returned into an int64.
func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case int:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		return int64(x), true
	}
	return 0, false
}

// scanRows hands each row of a fetch to fn with its position (rowid or
// file_row_number), the column after the event's. An error from fn
// stops it and is returned.
func scanRows(rows *sql.Rows, segmentID string, cols StreamColumns, fn func(ResultEvent, int64) error) error {
	return scanStored(rows, segmentID, fetchCols{}, cols == StreamAttributes, fn)
}

package query

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// ExportMaxRows is the hard row cap on one export (PRD §7.12.6,
// §13.27). Rows of a sealed segment are streamed, so the Go side holds
// one row at a time; an active segment's are read a page at a time (see
// streamActive). The cap also bounds the per-segment ORDER BY ... LIMIT
// that DuckDB keeps in memory while it picks the rows (see
// IMPLEMENTATION-NOTES, #47).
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

// Stream runs req like Run, but hands each matching row to fn as it is
// read instead of collecting the page, and stops after req.Limit rows
// (no MaxLimit clamp; a Limit of zero or less reads nothing). Cursor and
// Facets are ignored. Segments are read in the same order Run reads
// them, each one sorted by the request's sort, so the rows come out in
// that order except where segments overlap in time. fn returning an
// error stops the stream and Stream returns that error. The return
// value is the number of rows handed to fn.
//
// Stream reads a snapshot taken before its first row (req.Snapshot): the
// segments in range then, and for each open one the rows written by
// then (#217). Rows written to an open segment later are not exported,
// and nor is a segment that opens later. An open segment that starts
// sealing after the snapshot fails the export (errSealedDuringExport);
// one already sealing when the snapshot is taken is skipped, as Run
// skips it, since its rows cannot be read until the seal ends (#209).
func (e *Executor) Stream(ctx context.Context, req Request, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	if !req.To.After(req.From) {
		return 0, ErrInvalidTimeRange
	}
	if req.MaxTimeRange > 0 && req.To.Sub(req.From) > req.MaxTimeRange {
		return 0, ErrTimeRangeTooLarge
	}
	if req.Filter != nil {
		if err := Validate(req.Filter); err != nil {
			if IsFilterTooDeep(err) {
				return 0, err
			}
			return 0, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
		}
	}
	sortKeys := req.Sort
	if len(sortKeys) == 0 {
		sortKeys = []SortKey{{Field: "timestamp", Order: "desc"}}
	}
	for _, sk := range sortKeys {
		if !SortableFields[sk.Field] {
			return 0, fmt.Errorf("%w: %s", ErrInvalidSort, sk.Field)
		}
		if sk.Order != "asc" && sk.Order != "desc" {
			return 0, fmt.Errorf("%w: order=%q", ErrInvalidSort, sk.Order)
		}
	}
	if req.Limit <= 0 {
		return 0, nil
	}

	timeC := Compiled{
		SQL:  `"timestamp" >= ? AND "timestamp" <= ?`,
		Args: []any{req.From.UTC(), req.To.UTC()},
	}
	where, err := newSegmentWhere(req.Filter, e.promotedSnapshot(), []Compiled{timeC}, CompileSearch(req.Search))
	if err != nil {
		return 0, err
	}
	orderBy := orderBySQL(sortKeys)

	snap := req.Snapshot
	if snap == nil {
		snap = &Snapshot{}
	}
	if !snap.taken {
		if err := e.takeSnapshot(ctx, req, snap); err != nil {
			return 0, err
		}
	}
	segs := make([]catalog.Segment, len(snap.segs))
	byID := make(map[string]snapSegment, len(snap.segs))
	for i, ss := range snap.segs {
		segs[i] = ss.seg
		byID[ss.seg.ID] = ss
	}
	segs = orderSegments(segs, sortKeys)

	sent := 0
	for _, s := range segs {
		if sent >= req.Limit {
			break
		}
		n, err := e.streamSegment(ctx, byID[s.ID], where, sortKeys, orderBy, req.Limit-sent, cols, fn)
		sent += n
		if err != nil {
			return sent, err
		}
	}
	return sent, nil
}

func (e *Executor) streamSegment(ctx context.Context, ss snapSegment, w *segmentWhere, sortKeys []SortKey, orderBy string, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	s := ss.seg
	release := e.acquireSegment(s.ID)
	defer release()

	columns := selectColumns
	if cols == StreamAttributes {
		columns = `"timestamp", ` + attributesColumn
	}
	tailFor := func(where Compiled) string {
		tail := ""
		if where.SQL != "" {
			tail = " WHERE " + where.SQL
		}
		// Ties go in the order Run pages them in (#232).
		desc := strings.EqualFold(sortKeys[0].Order, "desc")
		return tail + " ORDER BY " + orderBy + ", " + parquetRowOrder(desc) + fmt.Sprintf(" LIMIT %d", limit)
	}

	if s.State == catalog.StateActive {
		if e.active == nil || !ss.marked {
			return 0, nil
		}
		return e.streamActive(ctx, s.ID, w, sortKeys, ss.marks, limit, cols, fn)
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
	rows, err := conn.DB().QueryContext(ctx, "SELECT "+columns+" FROM "+parquetSource(s.LocalPath.String)+tailFor(where), where.Args...)
	if err != nil {
		return 0, fmt.Errorf("segment %s: querying sealed: %w", s.ID, err)
	}
	defer rows.Close()
	return scanStream(rows, s.ID, cols, fn)
}

// scanStream hands each row of rows to fn, as Stream does.
func scanStream(rows *sql.Rows, segmentID string, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	n := 0
	for rows.Next() {
		var ev ResultEvent
		var attrs, raw sql.NullString
		var err error
		if cols == StreamAttributes {
			err = rows.Scan(&ev.Timestamp, &attrs)
		} else {
			err = rows.Scan(&ev.Timestamp, &ev.Service, &ev.Level, &ev.Message, &ev.Host, &ev.Source, &attrs, &raw)
		}
		if err != nil {
			return n, fmt.Errorf("segment %s: scan: %w", segmentID, err)
		}
		ev.Attributes = "{}"
		if attrs.Valid {
			ev.Attributes = attrs.String
		}
		ev.Raw = raw.String
		ev.SegmentID = segmentID
		ev.Timestamp = ev.Timestamp.UTC()
		if err := fn(ev); err != nil {
			return n, err
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return n, fmt.Errorf("segment %s: %w", segmentID, err)
	}
	return n, nil
}

// Snapshot is what an export reads (Request.Snapshot): the segments in
// its range when it started and, for each open one, the last rowid of
// each of its two files then (#217). Rows are only ever appended to an
// open segment and a row keeps its rowid while the segment is open, so
// the rows at or under the marks are exactly the rows written before
// the export started. The zero value is an empty snapshot that the
// first Stream given it fills.
type Snapshot struct {
	taken bool
	segs  []snapSegment
}

// snapSegment is one segment of a Snapshot.
type snapSegment struct {
	seg catalog.Segment
	// marked is set for an open segment whose marks were taken. An open
	// segment without them was sealing, or unreadable while the disk is
	// full, when the snapshot was taken, and is not read.
	marked bool
	marks  [2]int64
}

// takeSnapshot fills snap for req: the segments in range, and the marks
// of each open one.
func (e *Executor) takeSnapshot(ctx context.Context, req Request, snap *Snapshot) error {
	segs, err := e.segmentsFor(ctx, req.From, req.To)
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
					return fmt.Errorf("segment %s: %w", s.ID, err)
				}
			case open:
				ss.marked, ss.marks = true, marks
			}
		}
		snap.segs = append(snap.segs, ss)
	}
	snap.taken = true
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
	rows, open, err := e.active.QueryActive(ctx, id, marksSQL)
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

// activeExportPage is how many rows one fetch by rowid reads: at 32KB
// events about 16MB of message and raw text.
var activeExportPage = 256

// streamActive is streamSegment for an open segment, read up to its
// marks. The rows of a query hold the segment's database until they
// close, and a reopen waits for that (#204), so they must never be open
// while fn writes to a client that may be slow; copying them all first
// held up to the row cap in memory, 783MB at 32KB events.
//
// So one query picks the rows by their keys alone: the sort keys, then
// the row's file and rowid (duckdb.KeyedEventsView), a total order, so
// the export comes out in exactly the order one query would give.
// Sorting whole rows carries every column into the sort and runs out of
// memory on segments of wide events. The rows are then fetched by rowid,
// activeExportPage at a time, each fetch closed before its rows reach
// fn. A rowid never changes while the segment is open, so the fetch is
// exact.
func (e *Executor) streamActive(ctx context.Context, id string, w *segmentWhere, sortKeys []SortKey, marks [2]int64, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	where, err := w.forLayout(nil)
	if err != nil {
		return 0, err
	}
	keys, open, err := e.activeKeys(ctx, id, where, sortKeys, limit, &marks)
	if err != nil {
		if skipForExport(ctx, id, err) {
			return 0, nil
		}
		return 0, fmt.Errorf("segment %s: %w", id, err)
	}
	if !open {
		return 0, errSealedDuringExport(id)
	}
	afterKeys(id, keys)
	n := 0
	for start := 0; start < len(keys); start += activeExportPage {
		evs, missing, open, err := e.fetchActivePage(ctx, id, cols, keys[start:min(start+activeExportPage, len(keys))])
		if err != nil {
			return n, fmt.Errorf("segment %s: %w", id, err)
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

// errSealedDuringExport is the error of an export whose open segment
// started sealing after the export started. Its rows are not readable
// until the seal ends, so the export is failed rather than ended short.
func errSealedDuringExport(id string) error {
	return fmt.Errorf("segment %s started sealing during the export; retry the export once the seal has finished", id)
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
	sqlText := "SELECT " + strings.Join(keyCols, ", ") + " FROM " + duckdb.KeyedEventsView
	if len(conds) > 0 {
		sqlText += " WHERE " + strings.Join(conds, " AND ")
	}
	sqlText += " ORDER BY " + strings.Join(order, ", ") + fmt.Sprintf(" LIMIT %d", limit)
	rows, open, err := e.active.QueryActive(ctx, id, sqlText, args...)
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

// fetchActivePage reads the rows whose keys are pageKeys (the file and
// rowid are the last two values of each) from the segment's files, and
// returns them in pageKeys' order. open is false when the segment is no
// longer open, or sealing. missing is the first key whose row was not
// found, when one was not.
func (e *Executor) fetchActivePage(ctx context.Context, segmentID string, cols StreamColumns, pageKeys [][]any) ([]ResultEvent, *rowKey, bool, error) {
	columns := selectColumns
	if cols == StreamAttributes {
		columns = `"timestamp", ` + attributesColumn
	}
	ids := [2][]any{}
	order := make([]rowKey, len(pageKeys))
	for i, k := range pageKeys {
		f, ok1 := asInt64(k[len(k)-2])
		r, ok2 := asInt64(k[len(k)-1])
		if !ok1 || !ok2 {
			return nil, nil, true, fmt.Errorf("segment %s: unexpected row key %v", segmentID, k[len(k)-2:])
		}
		if f != 0 && f != 1 {
			return nil, nil, true, fmt.Errorf("segment %s: unexpected file %d", segmentID, f)
		}
		order[i] = rowKey{f, r}
		ids[f] = append(ids[f], r)
	}
	got := make(map[rowKey]ResultEvent, len(pageKeys))
	cats := [2]string{duckdb.CatalogA, duckdb.CatalogB}
	for f, list := range ids {
		if len(list) == 0 {
			continue
		}
		marks := strings.TrimSuffix(strings.Repeat("?, ", len(list)), ", ")
		sqlText := "SELECT " + columns + ", rowid FROM " + quoteIdent(cats[f]) + ".main.events WHERE rowid IN (" + marks + ")"
		rows, open, err := e.active.QueryActive(ctx, segmentID, sqlText, list...)
		if err != nil || !open {
			return nil, nil, open, err
		}
		err = scanRows(rows, segmentID, cols, func(ev ResultEvent, rowid int64) {
			ev.row = rowPos{kind: rowOpen, file: int64(f), num: rowid}
			got[rowKey{int64(f), rowid}] = ev
		})
		_ = rows.Close()
		if err != nil {
			return nil, nil, true, err
		}
	}
	out := make([]ResultEvent, 0, len(order))
	for _, rk := range order {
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

// scanRows hands each row of a fetch by rowid to fn, with its rowid,
// the column after the event's.
func scanRows(rows *sql.Rows, segmentID string, cols StreamColumns, fn func(ResultEvent, int64)) error {
	for rows.Next() {
		var ev ResultEvent
		var attrs, raw sql.NullString
		var rowid int64
		dest := []any{&ev.Timestamp, &attrs, &rowid}
		if cols != StreamAttributes {
			dest = []any{&ev.Timestamp, &ev.Service, &ev.Level, &ev.Message, &ev.Host, &ev.Source, &attrs, &raw, &rowid}
		}
		if err := rows.Scan(dest...); err != nil {
			return fmt.Errorf("segment %s: scan: %w", segmentID, err)
		}
		ev.Attributes = "{}"
		if attrs.Valid {
			ev.Attributes = attrs.String
		}
		ev.Raw = raw.String
		ev.SegmentID = segmentID
		ev.Timestamp = ev.Timestamp.UTC()
		fn(ev, rowid)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("segment %s: %w", segmentID, err)
	}
	return nil
}

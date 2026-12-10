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

	segs, err := e.cat.SegmentsInRange(ctx, req.From, req.To)
	if err != nil {
		return 0, fmt.Errorf("listing segments: %w", err)
	}
	segs = orderSegments(segs, sortKeys)

	sent := 0
	for _, s := range segs {
		if sent >= req.Limit {
			break
		}
		n, err := e.streamSegment(ctx, s, where, sortKeys, orderBy, req.Limit-sent, cols, fn)
		sent += n
		if err != nil {
			return sent, err
		}
	}
	return sent, nil
}

func (e *Executor) streamSegment(ctx context.Context, s catalog.Segment, w *segmentWhere, sortKeys []SortKey, orderBy string, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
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
		return tail + " ORDER BY " + orderBy + fmt.Sprintf(" LIMIT %d", limit)
	}

	if s.State == catalog.StateActive {
		if e.active == nil {
			return 0, nil
		}
		return e.streamActive(ctx, s, w, sortKeys, limit, cols, fn)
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
	rows, err := conn.DB().QueryContext(ctx, "SELECT "+columns+" FROM "+src+tailFor(where), where.Args...)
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

// activeExportPage is how many rows one page of an active segment's
// export reads: at 32KB events about 16MB of message and raw text.
var activeExportPage = 256

// streamActive is streamSegment for an active segment. The rows of a
// query hold the segment's database until they close, and a reopen
// waits for that (#204), so they must never be open while fn writes to
// a client that may be slow; copying them all first held up to the row
// cap in memory, 783MB at 32KB events. So the rows are read a page at a
// time, each page closed before its rows reach fn. Pages follow one
// another by keyset on the sort keys, then the row's file and rowid
// (duckdb.KeyedEventsView), a total order, so the export comes out in
// exactly the order one query would give, with no row twice or missed,
// while the segment takes writes.
func (e *Executor) streamActive(ctx context.Context, s catalog.Segment, w *segmentWhere, sortKeys []SortKey, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	where, err := w.forLayout(nil)
	if err != nil {
		return 0, err
	}
	columns := selectColumns
	if cols == StreamAttributes {
		columns = `"timestamp", ` + attributesColumn
	}
	keys := append(append([]SortKey(nil), sortKeys...),
		SortKey{Field: duckdb.KeyFileColumn, Order: "asc"},
		SortKey{Field: duckdb.KeyRowColumn, Order: "asc"})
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
	var last []any
	n := 0
	for n < limit {
		page := min(activeExportPage, limit-n)
		var conds []string
		var args []any
		if where.SQL != "" {
			conds = append(conds, "("+where.SQL+")")
			args = append(args, where.Args...)
		}
		if last != nil {
			cond, kargs := keysetAfter(keys, last)
			conds = append(conds, cond)
			args = append(args, kargs...)
		}
		sqlText := "SELECT " + columns + ", " + strings.Join(keyCols, ", ") + " FROM " + duckdb.KeyedEventsView
		if len(conds) > 0 {
			sqlText += " WHERE " + strings.Join(conds, " AND ")
		}
		sqlText += " ORDER BY " + strings.Join(order, ", ") + fmt.Sprintf(" LIMIT %d", page)
		rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText, args...)
		if err != nil {
			return n, fmt.Errorf("segment %s: %w", s.ID, err)
		}
		if !open {
			if n == 0 {
				return 0, nil
			}
			return n, fmt.Errorf("segment %s: sealed during the export; export again", s.ID)
		}
		evs, lastKeys, err := scanPage(rows, s.ID, cols, len(keys))
		_ = rows.Close()
		if err != nil {
			return n, err
		}
		for _, ev := range evs {
			if err := fn(ev); err != nil {
				return n, err
			}
			n++
		}
		if len(evs) < page {
			break
		}
		last = lastKeys
	}
	return n, nil
}

// keysetAfter is the condition that a row comes after the row whose
// key values are last, in the order keys give with NULLS LAST.
func keysetAfter(keys []SortKey, last []any) (string, []any) {
	var ors []string
	var args []any
	for i, k := range keys {
		if last[i] == nil {
			// Nothing comes after NULL with NULLS LAST, in either direction.
			continue
		}
		var ands []string
		var a []any
		for j := 0; j < i; j++ {
			ands = append(ands, quoteIdent(keys[j].Field)+" IS NOT DISTINCT FROM ?")
			a = append(a, last[j])
		}
		op := ">"
		if k.Order == "desc" {
			op = "<"
		}
		col := quoteIdent(k.Field)
		ands = append(ands, "("+col+" "+op+" ? OR "+col+" IS NULL)")
		a = append(a, last[i])
		ors = append(ors, "("+strings.Join(ands, " AND ")+")")
		args = append(args, a...)
	}
	if len(ors) == 0 {
		return "FALSE", nil
	}
	return "(" + strings.Join(ors, " OR ") + ")", args
}

// scanPage reads one page of streamActive: the events, and the key
// values of the last row, the nKeys columns after the event's.
func scanPage(rows *sql.Rows, segmentID string, cols StreamColumns, nKeys int) ([]ResultEvent, []any, error) {
	var evs []ResultEvent
	keys := make([]any, nKeys)
	for rows.Next() {
		var ev ResultEvent
		var attrs, raw sql.NullString
		dest := []any{&ev.Timestamp, &attrs}
		if cols != StreamAttributes {
			dest = []any{&ev.Timestamp, &ev.Service, &ev.Level, &ev.Message, &ev.Host, &ev.Source, &attrs, &raw}
		}
		for i := range keys {
			dest = append(dest, &keys[i])
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, nil, fmt.Errorf("segment %s: scan: %w", segmentID, err)
		}
		ev.Attributes = "{}"
		if attrs.Valid {
			ev.Attributes = attrs.String
		}
		ev.Raw = raw.String
		ev.SegmentID = segmentID
		ev.Timestamp = ev.Timestamp.UTC()
		evs = append(evs, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("segment %s: %w", segmentID, err)
	}
	return evs, keys, nil
}

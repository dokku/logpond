package query

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// ExportMaxRows is the hard row cap on one export (PRD §7.12.6,
// §13.27). Rows are streamed, so the Go side holds one row at a time;
// the cap bounds the per-segment ORDER BY ... LIMIT that DuckDB keeps
// in memory while it picks the rows (see IMPLEMENTATION-NOTES, #47).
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
	var filterC Compiled
	if req.Filter != nil {
		if err := Validate(req.Filter); err != nil {
			if IsFilterTooDeep(err) {
				return 0, err
			}
			return 0, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
		}
		c, err := Compile(req.Filter)
		if err != nil {
			return 0, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
		}
		filterC = c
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
	where := CombineAnd(timeC, filterC, CompileSearch(req.Search))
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
		n, err := e.streamSegment(ctx, s, where, orderBy, req.Limit-sent, cols, fn)
		sent += n
		if err != nil {
			return sent, err
		}
	}
	return sent, nil
}

func (e *Executor) streamSegment(ctx context.Context, s catalog.Segment, where Compiled, orderBy string, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	release := e.acquireSegment(s.ID)
	defer release()

	columns := selectColumns
	if cols == StreamAttributes {
		columns = `"timestamp", ` + attributesColumn
	}
	tail := ""
	if where.SQL != "" {
		tail = " WHERE " + where.SQL
	}
	tail += " ORDER BY " + orderBy + fmt.Sprintf(" LIMIT %d", limit)

	var rows *sql.Rows
	if s.State == catalog.StateActive {
		if e.active == nil {
			return 0, nil
		}
		r, open, err := e.active.QueryActive(ctx, s.ID, "SELECT "+columns+" FROM events"+tail, where.Args...)
		if err != nil {
			return 0, fmt.Errorf("segment %s: %w", s.ID, err)
		}
		if !open {
			return 0, nil
		}
		rows = r
	} else {
		if !s.LocalPath.Valid {
			return 0, nil
		}
		conn, err := duckdb.Open(ctx, "", "")
		if err != nil {
			return 0, fmt.Errorf("opening sealed reader: %w", err)
		}
		defer conn.Close()
		src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(s.LocalPath.String))
		r, err := conn.DB().QueryContext(ctx, "SELECT "+columns+" FROM "+src+tail, where.Args...)
		if err != nil {
			return 0, fmt.Errorf("segment %s: querying sealed: %w", s.ID, err)
		}
		rows = r
	}
	defer rows.Close()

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
			return n, fmt.Errorf("segment %s: scan: %w", s.ID, err)
		}
		ev.Attributes = "{}"
		if attrs.Valid {
			ev.Attributes = attrs.String
		}
		ev.Raw = raw.String
		ev.SegmentID = s.ID
		ev.Timestamp = ev.Timestamp.UTC()
		if err := fn(ev); err != nil {
			return n, err
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return n, fmt.Errorf("segment %s: %w", s.ID, err)
	}
	return n, nil
}

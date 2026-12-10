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
//
// Each page takes two queries. The first picks the page's rows by their
// keys alone: sorting whole rows through the keyed view carries every
// column into the sort and runs out of memory at 128MB on segments of
// incompressible events. The second fetches those rows from each file
// by rowid, and they are put in the first query's order here. A rowid
// never changes while the segment is open, so the fetch is exact.
func (e *Executor) streamActive(ctx context.Context, s catalog.Segment, w *segmentWhere, sortKeys []SortKey, limit int, cols StreamColumns, fn func(ResultEvent) error) (int, error) {
	where, err := w.forLayout(nil)
	if err != nil {
		return 0, err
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
		sqlText := "SELECT " + strings.Join(keyCols, ", ") + " FROM " + duckdb.KeyedEventsView
		if len(conds) > 0 {
			sqlText += " WHERE " + strings.Join(conds, " AND ")
		}
		sqlText += " ORDER BY " + strings.Join(order, ", ") + fmt.Sprintf(" LIMIT %d", page)
		rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText, args...)
		if err != nil {
			if n == 0 && skipForExport(ctx, s.ID, err) {
				return 0, nil
			}
			return n, fmt.Errorf("segment %s: %w", s.ID, err)
		}
		if !open {
			if n == 0 {
				return 0, nil
			}
			return n, errSealedDuringExport(s.ID)
		}
		pageKeys, err := scanKeys(rows, s.ID, len(keys))
		_ = rows.Close()
		if err != nil {
			return n, err
		}
		evs, err := e.fetchActiveRows(ctx, s.ID, cols, pageKeys)
		if err != nil {
			return n, err
		}
		for _, ev := range evs {
			if err := fn(ev); err != nil {
				return n, err
			}
			n++
		}
		if len(pageKeys) < page {
			break
		}
		last = pageKeys[len(pageKeys)-1]
	}
	return n, nil
}

// errSealedDuringExport is the error of an export whose active segment
// started sealing after its first page. Its rows are not readable until
// the seal ends, so the export is failed rather than ended short.
func errSealedDuringExport(id string) error {
	return fmt.Errorf("segment %s started sealing during the export; retry the export once the seal has finished", id)
}

// scanKeys reads the key values of one page's rows: the sort keys, then
// the file and the rowid.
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

// fetchActiveRows reads the rows whose keys are pageKeys (the file and
// rowid are the last two values of each) from the segment's files, and
// returns them in pageKeys' order.
func (e *Executor) fetchActiveRows(ctx context.Context, segmentID string, cols StreamColumns, pageKeys [][]any) ([]ResultEvent, error) {
	columns := selectColumns
	if cols == StreamAttributes {
		columns = `"timestamp", ` + attributesColumn
	}
	type rowKey struct{ file, row int64 }
	keyOf := func(k []any) (rowKey, error) {
		f, ok1 := asInt64(k[len(k)-2])
		r, ok2 := asInt64(k[len(k)-1])
		if !ok1 || !ok2 {
			return rowKey{}, fmt.Errorf("segment %s: unexpected row key %v", segmentID, k[len(k)-2:])
		}
		return rowKey{f, r}, nil
	}
	ids := [2][]any{}
	order := make([]rowKey, len(pageKeys))
	for i, k := range pageKeys {
		rk, err := keyOf(k)
		if err != nil {
			return nil, err
		}
		if rk.file != 0 && rk.file != 1 {
			return nil, fmt.Errorf("segment %s: unexpected file %d", segmentID, rk.file)
		}
		order[i] = rk
		ids[rk.file] = append(ids[rk.file], rk.row)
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
		if err != nil {
			return nil, fmt.Errorf("segment %s: %w", segmentID, err)
		}
		if !open {
			return nil, errSealedDuringExport(segmentID)
		}
		err = scanRows(rows, segmentID, cols, func(ev ResultEvent, rowid int64) {
			got[rowKey{int64(f), rowid}] = ev
		})
		_ = rows.Close()
		if err != nil {
			return nil, err
		}
	}
	out := make([]ResultEvent, 0, len(order))
	for _, rk := range order {
		ev, ok := got[rk]
		if !ok {
			return nil, fmt.Errorf("segment %s: row %d of file %d went missing during the export", segmentID, rk.row, rk.file)
		}
		out = append(out, ev)
	}
	return out, nil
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

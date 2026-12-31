package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
)

// querySealed reads the first limit rows of sealed segment s that match
// w and cursorC, in orderBy's order (#173). When the clause reads no
// body (an unfiltered search, or one filtered only on core non-body
// columns and attributes) it picks the rows by their keys first and
// then fetches them by position; with a search term or a message
// filter, which already reads every body, it reads the full rows in one
// statement, and with a filter on raw it picks the rows first again. RowsScanned is the rows the keys query (or the full-row
// statement) returned.
func (e *Executor) querySealed(ctx context.Context, s catalog.Segment, w *segmentWhere, cursorC Compiled, orderBy string, limit int) ([]ResultEvent, int64, error) {
	f, err := e.footerOf(ctx, s)
	if err != nil {
		return nil, 0, err
	}
	// A filter on raw of a segment that stores the message apart is
	// answered by a function over every row (maskSource), so a single
	// statement would decode the whole select list for every row too,
	// where DuckDB decodes it for the top rows only behind a filter of
	// its own. The keys query reads what the function reads and no more.
	// A range on raw that is answered on rest alone, with no function,
	// goes the same way: one rule for every comparison of raw.
	if r := w.reads(f.layout); r.readsBody() && (f.layout.SchemaVersion() < SchemaV2 || !readsRaw(w.filter)) {
		return e.querySealedFullRow(ctx, s, w, cursorC, orderBy, limit)
	}
	return e.querySealedKeysFirst(ctx, s, w, cursorC, orderBy, limit)
}

// querySealedFullRow is the single statement: the event's columns,
// sorted and limited.
func (e *Executor) querySealedFullRow(ctx context.Context, s catalog.Segment, w *segmentWhere, cursorC Compiled, orderBy string, limit int) ([]ResultEvent, int64, error) {
	var out []ResultEvent
	var n int64
	fc := fetchColsOf(ctx)
	whereFor := func(l Layout) (Compiled, error) {
		where, err := w.forLayout(l)
		return CombineAnd(where, cursorC), err
	}
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formFullRow, where: whereFor,
		reads: func(l Layout) readSet { return w.reads(l).union(fc.reads()) },
		// Each further thread decodes what the filter reads; the select
		// list is decoded for the top rows only.
		stepReads: func(l Layout) readSet { return w.reads(l).union(readSet{colAttributes: readSelect}) },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			where, err := whereFor(f.layout)
			if err != nil {
				return false, err
			}
			from, args := f.layout.filtered(f.positions(seg.LocalPath.String), where)
			sqlText := "SELECT " + fc.list(false, f.layout) + ", file_row_number FROM " + from
			sqlText += " ORDER BY " + orderBy + fmt.Sprintf(" LIMIT %d", limit)
			rows, err := conn.QueryContext(ctx, sqlText, args...)
			if err != nil {
				return false, fmt.Errorf("querying sealed: %w", err)
			}
			defer rows.Close()
			out, n = nil, 0
			file := fileIdentity(seg, f.key)
			err = scanFetched(rows, seg.ID, fc, func(ev ResultEvent, pos int64) error {
				ev.row = rowPos{kind: rowParquet, num: pos}
				ev.mint.fileID, ev.mint.hasFile = file, true
				out = append(out, ev)
				n++
				return nil
			})
			return false, err
		},
	})
	return out, n, err
}

// querySealedKeysFirst picks the rows by position with a keys query,
// then fetches them. The fetch re-checks the segment after its grant
// and reads only the file the keys came from.
func (e *Executor) querySealedKeysFirst(ctx context.Context, s catalog.Segment, w *segmentWhere, cursorC Compiled, orderBy string, limit int) ([]ResultEvent, int64, error) {
	var positions []int64
	var keySeg catalog.Segment
	var keyFile string
	whereFor := func(l Layout) (Compiled, error) {
		where, err := w.forLayout(l)
		return CombineAnd(where, cursorC), err
	}
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formKeys, where: whereFor,
		// A keys query that runs JSON over attributes takes the
		// aggregation floor (review r4 finding 6).
		aggJSON: true,
		reads:   w.reads,
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			// The file the positions come from, keyed while the segment
			// is held (#173 review nit 7).
			keySeg, keyFile = seg, f.key
			where, err := whereFor(f.layout)
			if err != nil {
				return false, err
			}
			from, args := f.layout.filtered(f.positions(seg.LocalPath.String), where)
			q := "SELECT file_row_number FROM " + from
			q += " ORDER BY " + orderBy + fmt.Sprintf(" LIMIT %d", limit)
			rows, err := conn.QueryContext(ctx, q, args...)
			if err != nil {
				return false, fmt.Errorf("querying sealed keys: %w", err)
			}
			defer rows.Close()
			positions = positions[:0] // it may run again
			for rows.Next() {
				var p int64
				if err := rows.Scan(&p); err != nil {
					return false, fmt.Errorf("scanning sealed keys: %w", err)
				}
				positions = append(positions, p)
			}
			return false, rows.Err()
		},
	})
	if err != nil {
		return nil, 0, err
	}
	scanned := int64(len(positions))
	if len(positions) == 0 {
		return nil, 0, nil
	}
	evs, err := e.fetchSealedRows(ctx, keySeg, keyFile, w.window(), positions)
	if err != nil {
		return nil, 0, err
	}
	return evs, scanned, nil
}

// errRowMissing is a fetch's error for a position its file did not
// have.
var errRowMissing = errors.New("went missing")

// fetchSealedRows reads the rows at positions of sealed segment s, in
// positions' order, within window (the request's time range, so
// row-group statistics prune before positions are matched). sameFile
// is the file the positions came from: the fetch skips the segment
// (errSegmentGone) if its row names another by then.
func (e *Executor) fetchSealedRows(ctx context.Context, s catalog.Segment, sameFile string, window Compiled, positions []int64) ([]ResultEvent, error) {
	byPos := make(map[int64]ResultEvent, len(positions))
	fc := fetchColsOf(ctx)
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formFetch, sameFile: sameFile,
		reads: func(Layout) readSet { return fc.reads() },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			file := fileIdentity(seg, f.key)
			for start := 0; start < len(positions); start += exportInMax {
				part := positions[start:min(start+exportInMax, len(positions))]
				args := append([]any{}, window.Args...)
				for _, p := range part {
					args = append(args, p)
				}
				q := "SELECT " + fc.list(false, f.layout) + ", file_row_number FROM " + f.positions(seg.LocalPath.String) + " WHERE "
				if window.SQL != "" {
					q += "(" + window.SQL + ") AND "
				}
				q += "file_row_number IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(part)), ", ") + ")"
				rows, err := conn.QueryContext(ctx, q, args...)
				if err != nil {
					return false, fmt.Errorf("fetching sealed rows: %w", err)
				}
				err = scanFetched(rows, seg.ID, fc, func(ev ResultEvent, pos int64) error {
					ev.row = rowPos{kind: rowParquet, num: pos}
					ev.mint.fileID, ev.mint.hasFile = file, true
					byPos[pos] = ev
					return nil
				})
				rows.Close()
				if err != nil {
					return false, err
				}
			}
			return false, nil
		},
	})
	if err != nil {
		return nil, err
	}
	out := make([]ResultEvent, 0, len(positions))
	for _, p := range positions {
		ev, ok := byPos[p]
		if !ok {
			return nil, fmt.Errorf("segment %s: row %d %w between its key and its fetch", s.ID, p, errRowMissing)
		}
		out = append(out, ev)
	}
	return out, nil
}

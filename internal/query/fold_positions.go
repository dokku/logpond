package query

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// fold_positions (#331). Where the fold gives up (more than B matching
// rows, a sealed try that may not spill, B under 1, or no pool limit),
// the search used to run its own statement and the facets their path
// (the partial facet_scan, then facet_positions), each evaluating the
// clause again. fold_positions is facet_positions (#329) for the
// request's facets with one more branch, the search's keys pass: the
// page's rows in the fold's order, as the fold's t 5 rows. In the bitmap
// form the pass reads the rows lp_bm marks; otherwise it evaluates the
// clause, as facet_positions' own passes do. The fold then fetches the
// page by position and folds the facet rows, as under B.
//
// A sealed file of more than positionsMatchMaxRows rows takes today's
// path: a pass over the file's positions slows sharply past that size
// (#332, #340). A search sorted on timestamp alone, with no bound, whose
// segment's matches the cache already holds runs fold_positions without
// the keys pass and leaves the page to matchSearch, which reads no body.
// Out of memory, the search runs its statement and the facets today's
// separate statements under a grant of their own. Measurements in
// docs/internals/notes/331-fold-positions.md.

// formFoldPositions is the statement's form, for the hooks.
const formFoldPositions stmtForm = "fold_positions"

// foldPositionsOff, when set, runs today's fallback in its place
// (tests).
var foldPositionsOff bool

// foldPositionsOn reports whether fold_positions may run: facet_positions
// off turns it off too.
func foldPositionsOn() bool {
	return !foldPositionsOff && !facetPositionsOff
}

// foldKeysSQL is fold_positions' keys branch, appended to facet_positions'
// text: the first keys.needed rows of the matching rows that keys.places
// keeps, in keys.order, as t 5 rows (k the rank, c the position, e the
// file or NULL). With bitmap, the matching rows are those lp_bm marks
// over src; otherwise those of clause over src. Its arguments follow
// facet_positions' in text order: clause's in the clause form, then the
// places'.
func foldKeysSQL(src string, clause Compiled, bitmap bool, keys *foldKeys) (string, []any) {
	var rows string
	var args []any
	switch {
	case bitmap:
		rows = src + ", lp_bm WHERE get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1"
	case clause.SQL != "":
		rows = src + " WHERE (" + clause.SQL + ")"
		args = append(args, clause.Args...)
	default:
		rows = src + " WHERE true"
	}
	if keys.places.SQL != "" {
		rows += " AND (" + keys.places.SQL + ")"
		args = append(args, keys.places.Args...)
	}
	sel, file := keys.pos, "NULL"
	if keys.file != "" {
		sel += ", " + keys.file
		file = keys.file
	}
	// Concatenated rather than formatted: the clause can hold a literal %.
	return " UNION ALL SELECT 5, k, NULL, " + keys.pos + ", " + file + ", NULL FROM (SELECT row_number() OVER (ORDER BY " + keys.order + ") AS k, " + sel +
		" FROM (SELECT " + strings.Join(keys.names, ", ") + " FROM " + rows + " ORDER BY " + keys.order + " LIMIT " + strconv.Itoa(keys.needed) + "))", args
}

// buildFoldPositions is fold_positions over src for layout and its
// arguments: facet_positions, with the keys branch when keys is set.
func buildFoldPositions(src string, layout Layout, bitmap bool, rows int64, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere, match int64, keys *foldKeys) (string, []any, error) {
	sqlText, args, err := buildFacetPositions(src, layout, bitmap, rows, exact, approx, promoted, base, match)
	if err != nil || keys == nil {
		return sqlText, args, err
	}
	clause, err := base.forLayout(layout)
	if err != nil {
		return "", nil, err
	}
	branch, more := foldKeysSQL(src, clause, bitmap, keys)
	return sqlText + branch, append(args, more...), nil
}

func (e *Executor) logFoldPositionsOOM(id string, err error) {
	e.logger.Warn("search and facet statement over the matching rows ran out of memory; running them one by one", "segment", id, "error", err)
}

// foldPositionsFits reports whether fold_positions may run on a sealed
// file of rows rows.
func foldPositionsFits(rows int64) bool {
	return foldPositionsOn() && rows <= positionsMatchMaxRows
}

// matchHeld reports whether the cache holds segment s's matching rows
// for base (an entry, not the "over" mark).
func (e *Executor) matchHeld(ctx context.Context, s catalog.Segment, base *segmentWhere) bool {
	key, _, ok := e.matchKeyFor(ctx, s, base)
	if !ok {
		return false
	}
	m, _ := e.matchCache().lookup(key)
	return m != nil && !m.over
}

// execFoldPositions runs fold_positions on a sealed request's statement
// connection, as execFacetPositions runs facet_positions: in the bitmap
// form, on a file of at most positionsMatchMaxRows rows, it asks mb for
// the matching rows (#332). keys nil leaves the keys pass out.
func (e *Executor) execFoldPositions(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer, fr *facetRun, promoted promote.Snapshot, base *segmentWhere, mb *matchBuilder, keys *foldKeys) (*facetScanBuf, error) {
	jobs := append(append([]*facetJob{}, fr.exact...), fr.approx...)
	bitmap := positionsBitmap(base.reads(f.layout), jobsReads(jobs, promoted, f.layout), f.rows)
	src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(seg.LocalPath.String))
	if bitmap || keys != nil {
		src = parquetSource(seg.LocalPath.String)
	}
	var match int64
	if bitmap && f.rows <= positionsMatchMaxRows {
		match = mb.cap(f)
	}
	sqlText, args, err := buildFoldPositions(src, f.layout, bitmap, f.rows, fr.exact, fr.approx, promoted, base, match, keys)
	if err != nil {
		return nil, err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(seg.ID, string(formFoldPositions)); err != nil {
			return nil, err
		}
	}
	if facetConnHook != nil {
		facetConnHook(conn)
	}
	rows, err := conn.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	buf, err := scanFacetScan(rows, len(fr.exact), len(fr.approx))
	if cerr := rows.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	if match > 0 && buf.rows <= match {
		buf.matched = buf.packed && int64(buf.m.len()) == buf.rows
		if !buf.matched {
			e.logger.Debug("search and facet statement's matching rows incomplete; keeping none for the match cache", "segment", seg.ID, "rows", buf.rows, "returned", buf.m.len())
			buf.m = matchRows{}
		}
	}
	return buf, nil
}

// openFoldPositions runs fold_positions on the open segment over its
// keyed view, in the clause form, with insertion order on as
// facet_positions runs there; the caller holds the segment. plain
// reports that it ran out of memory; open false that the segment is no
// longer open.
func (e *Executor) openFoldPositions(ctx context.Context, s catalog.Segment, fr *facetRun, promoted promote.Snapshot, base *segmentWhere, keys *foldKeys) (buf *facetScanBuf, open, plain bool, err error) {
	sqlText, args, err := buildFoldPositions(duckdb.KeyedEventsView, nil, false, 0, fr.exact, fr.approx, promoted, base, 0, keys)
	if err != nil {
		return nil, true, false, err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(s.ID, string(formFoldPositions)); err != nil {
			if isOOM(err) {
				e.logFoldPositionsOOM(s.ID, err)
				return nil, true, true, nil
			}
			return nil, true, false, err
		}
	}
	rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText, args...)
	if err != nil {
		if isOOM(err) {
			e.logFoldPositionsOOM(s.ID, err)
			return nil, true, true, nil
		}
		return nil, true, false, err
	}
	if !open {
		return nil, false, false, nil
	}
	buf, err = scanFacetScan(rows, len(fr.exact), len(fr.approx))
	if cerr := rows.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		if isOOM(err) {
			e.logFoldPositionsOOM(s.ID, err)
			return nil, true, true, nil
		}
		return nil, true, false, err
	}
	return buf, true, false, nil
}

package query

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
)

// facet_positions (#329). Where facet_scan's m would hold more than B
// rows (and for a sealed try that may not spill, or B < 1) the facets
// ran their separate statements, each evaluating the clause again: the
// exact set, one first pass per approximate facet, then the second
// pass. facet_positions computes facet_scan's rows in one statement
// whatever the number of matching rows, in two passes over them:
//
//   - ag, one aggregate: every approximate facet's first pass (its
//     non-NULL count, distinct estimate and top K);
//   - gs, one GROUPING SETS: every exact facet's counts, and every
//     approximate facet's counts of each value when its estimate is at
//     most facetExactMaxDistinct (facet_scan's g), else of its top list
//     (facet_scan's k).
//
// The rows are facet_scan's (t 0-4), so the jobs merge them as they
// merge facet_scan's. The matching rows are given to each pass in one
// of two ways:
//
//   - the bitmap: lp_bm evaluates the clause once and marks the matching
//     rows' positions in a bitmap of the file's rows (bitstring_agg over
//     file_row_number), and each pass reads the rows whose bit is set.
//     It saves decoding the clause's columns in each pass, at the cost
//     of decoding them once more in lp_bm, so it is used when the clause
//     reads any of message, raw or attributes as JSON that no facet
//     reads, on a sealed file of at most positionsMaxRows rows;
//   - otherwise the clause in each pass, which is cheaper when the
//     clause reads only plain columns, or the large column it reads is
//     decoded by the facets anyway. The open segment always uses it: one
//     statement is one snapshot.
//
// Measurements in docs/internals/notes/329-facet-fallback-once.md.

// formFacetPositions is the statement's form, for the hooks.
const formFacetPositions stmtForm = "facet_positions"

// facetPositionsOff, when set, runs the separate statements in its
// place (tests).
var facetPositionsOff bool

// positionsMaxRows is the most rows a file may have for the bitmap:
// DuckDB 1.4.1's bitstring_agg refuses a range of 1,000,000,000 bits or
// more (max - min of at most 999,999,999).
const positionsMaxRows = 1_000_000_000

// positionsBitmap reports whether facet_positions uses the bitmap on a
// file of rows rows, for a clause that reads clause and facets that
// read facets.
func positionsBitmap(clause, facets readSet, rows int64) bool {
	if rows < 1 || rows > positionsMaxRows {
		return false
	}
	for _, col := range []string{colMessage, colRaw} {
		if clause[col] > 0 && facets[col] == 0 {
			return true
		}
	}
	return clause.readsJSON() && facets[colAttributes] == 0
}

// jobsReads is the body columns the jobs' values read.
func jobsReads(jobs []*facetJob, promoted promote.Snapshot, layout Layout) readSet {
	var r readSet
	for _, j := range jobs {
		r = r.union(facetReads(j.spec.Field, promoted, layout))
	}
	return r
}

// facetPositionsSQL is facet_positions over src for the clause where
// (" WHERE ..." or "") with arguments whereArgs: with bitmap, over the
// rows lp_bm marks in a bitmap of rows bits (src must read
// file_row_number). Its arguments are whereArgs once with the bitmap,
// else once a pass that reads the rows (ag when there is an approximate
// facet, then gs). Every row is (t, f, r, c, e, top) as facet_scan's: t
// 0 the matching rows' count, t 1 an exact facet's value and count, t 2
// an approximate facet's first pass, t 3 its every value's count when
// its estimate is at most facetExactMaxDistinct, else t 4 its top
// list's counts.
func facetPositionsSQL(src, where string, whereArgs []any, bitmap bool, rows int64, exact, approx []scanCol) (string, []any) {
	var args []any
	// from is a pass's FROM clause over the matching rows.
	from := func() string {
		if bitmap {
			return " FROM " + src + ", lp_bm WHERE get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1"
		}
		args = append(args, whereArgs...)
		return " FROM " + src + where
	}
	maxDistinct := strconv.FormatInt(facetExactMaxDistinct, 10)
	var ctes []string
	if bitmap {
		ctes = append(ctes, "lp_bm AS MATERIALIZED (SELECT bitstring_agg(file_row_number, 0, "+strconv.FormatInt(rows-1, 10)+
			") AS lp_b, COUNT(*) AS lp_n FROM "+src+where+")")
		args = append(args, whereArgs...)
	}
	if len(approx) > 0 {
		vals := make([]string, 0, len(approx))
		aggs := []string{"COUNT(*) AS lp_n"}
		for i, c := range approx {
			p := fmt.Sprintf("p%d", i)
			vals = append(vals, c.value+" AS "+p)
			aggs = append(aggs, fmt.Sprintf("COUNT(%[1]s) AS n%[2]d, approx_count_distinct(%[1]s) AS e%[2]d, approx_top_k(%[3]s, %[4]d) FILTER (WHERE %[1]s IS NOT NULL) AS top%[2]d",
				p, i, c.render(p), c.k))
		}
		// Concatenated rather than formatted: the clause can hold a
		// literal %.
		ctes = append(ctes, "ag AS MATERIALIZED (SELECT "+strings.Join(aggs, ", ")+" FROM (SELECT "+strings.Join(vals, ", ")+from()+"))")
	}
	// gs: one grouping set an exact facet (x<i>) and an approximate one
	// (y<i>); f is i for an exact facet and len(exact) + i for an
	// approximate one.
	var vals, qs, sets, fs, rs []string
	for i, c := range exact {
		v, q := fmt.Sprintf("v%d", i), fmt.Sprintf("x%d", i)
		vals = append(vals, c.value+" AS "+v)
		qs = append(qs, c.render(v)+" AS "+q)
		sets = append(sets, "("+q+")")
		fs = append(fs, fmt.Sprintf("WHEN GROUPING(%s) = 0 THEN %d", q, i))
		rs = append(rs, fmt.Sprintf("WHEN GROUPING(%s) = 0 THEN %s", q, q))
	}
	for i, c := range approx {
		p, q := fmt.Sprintf("p%d", i), fmt.Sprintf("y%d", i)
		vals = append(vals, c.value+" AS "+p)
		r := c.render(p)
		qs = append(qs, fmt.Sprintf("CASE WHEN %s IS NOT NULL AND (ag.e%d <= %s OR list_contains(ag.top%d, %s)) THEN %s END AS %s", p, i, maxDistinct, i, r, r, q))
		sets = append(sets, "("+q+")")
		fs = append(fs, fmt.Sprintf("WHEN GROUPING(%s) = 0 THEN %d", q, len(exact)+i))
		rs = append(rs, fmt.Sprintf("WHEN GROUPING(%s) = 0 THEN %s", q, q))
	}
	inner := "(SELECT " + strings.Join(vals, ", ") + from() + ")"
	if len(approx) > 0 {
		inner += ", ag"
	}
	ctes = append(ctes, "gs AS MATERIALIZED (SELECT CASE "+strings.Join(fs, " ")+" END AS f, CASE "+strings.Join(rs, " ")+
		" END AS r, COUNT(*) AS c FROM (SELECT "+strings.Join(qs, ", ")+" FROM "+inner+") GROUP BY GROUPING SETS ("+strings.Join(sets, ", ")+"))")

	var count string
	switch {
	case bitmap:
		count = "(SELECT lp_n FROM lp_bm)"
	case len(approx) > 0:
		count = "(SELECT lp_n FROM ag)"
	default:
		// The first exact facet's set counts every row, its NULL group
		// included.
		count = "(SELECT COALESCE(SUM(c), 0) FROM gs WHERE f = 0)"
	}
	var b strings.Builder
	b.WriteString("WITH " + strings.Join(ctes, ", "))
	b.WriteString(" SELECT 0 AS t, 0 AS f, NULL::VARCHAR AS r, " + count + " AS c, NULL::BIGINT AS e, NULL::VARCHAR[] AS top")
	if len(exact) > 0 {
		fmt.Fprintf(&b, " UNION ALL SELECT 1, f, r, c, NULL, NULL FROM gs WHERE f < %d AND r IS NOT NULL", len(exact))
	}
	for i := range approx {
		fmt.Fprintf(&b, " UNION ALL SELECT 2, %d, NULL, n%d, e%d, top%d FROM ag", i, i, i, i)
		fmt.Fprintf(&b, " UNION ALL SELECT CASE WHEN (SELECT e%d FROM ag) <= %s THEN 3 ELSE 4 END, %d, r, c, NULL, NULL FROM gs WHERE f = %d AND r IS NOT NULL",
			i, maxDistinct, i, len(exact)+i)
	}
	return b.String(), args
}

// buildFacetPositions is facet_positions over src for layout, and its
// arguments.
func buildFacetPositions(src string, layout Layout, bitmap bool, rows int64, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere) (string, []any, error) {
	ex, err := scanCols(exact, promoted, layout)
	if err != nil {
		return "", nil, err
	}
	ap, err := scanCols(approx, promoted, layout)
	if err != nil {
		return "", nil, err
	}
	where, args, err := facetWhere(base, layout)
	if err != nil {
		return "", nil, err
	}
	sqlText, all := facetPositionsSQL(src, where, args, bitmap, rows, ex, ap)
	return sqlText, all, nil
}

func (e *Executor) logPositionsOOM(id string, err error) {
	e.logger.Warn("facet statement over the matching rows ran out of memory; running the facet statements one by one", "segment", id, "error", err)
}

// execFacetPositions runs facet_positions on a sealed request's
// statement connection. preserve_insertion_order is left on, unlike
// facet_scan's: its passes are aggregates with no LIMIT, so the setting
// changes neither its plan nor its memory (measured within noise).
func (e *Executor) execFacetPositions(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere) (*facetScanBuf, error) {
	jobs := append(append([]*facetJob{}, exact...), approx...)
	bitmap := positionsBitmap(base.reads(f.layout), jobsReads(jobs, promoted, f.layout), f.rows)
	src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(seg.LocalPath.String))
	if bitmap {
		src = parquetSource(seg.LocalPath.String)
	}
	sqlText, args, err := buildFacetPositions(src, f.layout, bitmap, f.rows, exact, approx, promoted, base)
	if err != nil {
		return nil, err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(seg.ID, string(formFacetPositions)); err != nil {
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
	buf, err := scanFacetScan(rows, len(exact), len(approx))
	if cerr := rows.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	return buf, nil
}

// openFacetPositions runs facet_positions on the open segment, with the
// clause in each pass, its hold taken by the caller. plain reports that
// today's statements must run instead: it ran out of memory.
func (e *Executor) openFacetPositions(ctx context.Context, i int, s catalog.Segment, base *segmentWhere, promoted promote.Snapshot, exact, approx []*facetJob) (plain bool, err error) {
	if facetPositionsOff {
		return true, nil
	}
	sqlText, args, err := buildFacetPositions("events", nil, false, 0, exact, approx, promoted, base)
	if err != nil {
		return false, err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(s.ID, string(formFacetPositions)); err != nil {
			if isOOM(err) {
				e.logPositionsOOM(s.ID, err)
				return true, nil
			}
			return false, err
		}
	}
	rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText, args...)
	if err != nil {
		if skipUnavailable(ctx, s.ID, err) {
			return false, nil
		}
		if isOOM(err) {
			e.logPositionsOOM(s.ID, err)
			return true, nil
		}
		return false, err
	}
	if !open {
		return false, nil
	}
	buf, err := scanFacetScan(rows, len(exact), len(approx))
	if cerr := rows.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		if isOOM(err) {
			e.logPositionsOOM(s.ID, err)
			return true, nil
		}
		return false, err
	}
	buf.merge(i, exact, approx)
	return false, nil
}

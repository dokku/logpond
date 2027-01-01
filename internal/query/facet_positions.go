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
//   - the bitmap: lp_k evaluates the clause once and marks the matching
//     rows' positions in one bitmap a block of 2^positionsBlockShift rows
//     (bitstring_agg over file_row_number, one row a block that holds a
//     match), and each pass reads the rows whose bit is set (#360).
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
//
// For the match cache (#332), facet_positions in the bitmap form also
// returns the matching rows when at most match rows match: one t 6 row
// whose r holds each row's position and its time in epoch milliseconds
// less the first (e), as "position:time" in position order joined with
// ",". One row rather than one a match, as facet_scan returns them:
// handing a row to Go costs about 400ns, which over 600,000 matches made
// the statement 0.24s slower to save the histogram's 0.16s. The text
// grows with the matches alone, at most match of them; until #349 the
// positions came back as the bitmap in base64, which grew with the
// file's rows and cost about 25MB in Go a request on a 36M-row hour (the
// driver copies every value twice). The clause form returns none: its
// pass would evaluate the clause again, costing about what the histogram
// it saves costs. Measurements in
// docs/internals/notes/332-cache-over-bound.md and
// docs/internals/notes/349-matches-36m.md.

// formFacetPositions is the statement's form, for the hooks.
const formFacetPositions stmtForm = "facet_positions"

// facetPositionsOff, when set, runs the separate statements in its
// place (tests).
var facetPositionsOff bool

// positionsMaxRows is the most rows a file may have for the bitmap. It
// was bitstring_agg's limit when one bitmap covered the file; with blocks
// (#360) it stands for the match cache's 32-bit positions. What limits
// the form now is memory: its hash tables hold every matched block's
// bitmap, about 0.9 bytes a row of the file at 36M rows, so a file of an
// estimated 55M rows or more runs out of a 63MB grant and falls back to
// the separate statements.
var positionsMaxRows int64 = 1_000_000_000

// openPositions is an open segment's keyed view with a position for
// every row under the name a Parquet's has, so that the bitmap form
// runs on it: the file in the bits above the 40 a rowid takes.
var openPositions = fmt.Sprintf("(SELECT *, (CAST(%s AS BIGINT) << 40) + %s AS file_row_number FROM %s)",
	duckdb.KeyFileColumn, duckdb.KeyRowColumn, duckdb.KeyedEventsView)

// openForm is the source and form of facet_positions or fold_positions
// on an open segment: the clause form over src, where every pass
// evaluates the clause, unless the clause has conditions on raw
// (#394). Each pass would then call the function for every row, so the
// bitmap form runs over the rows' positions and one pass finds the
// matching rows. Its bitmaps are 16KB a block of 131,072 rows.
func openForm(src string, base *segmentWhere) (string, bool) {
	if base.reads(openLayout)[colLines] > 0 {
		return openPositions, true
	}
	return src, false
}

// linesHeldOften reports whether facet_positions or fold_positions on
// f would be the clause form with conditions on raw in the clause
// (#394): each of its passes would hold the function and its line
// buffer, where the grant counts one a thread (footer.rebuilt). The
// separate statements run then, each with the function once.
func linesHeldOften(f *footer, base *segmentWhere, jobs []*facetJob, promoted promote.Snapshot) bool {
	r := base.reads(f.layout)
	return r[colLines] > 0 && !positionsBitmap(r, jobsReads(jobs, promoted, f.layout), f.rows)
}

// positionsBlockShift is log2 of the rows a block bitmap covers: 2^17
// rows, a 16KB bitmap (#360). A var so tests can use small blocks.
var positionsBlockShift = 17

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

// positionsRows is the rows of src that lp_k marks, for a FROM clause
// (src must read file_row_number); it ends in a WHERE.
func positionsRows(src string) string {
	return positionsJoin(src, "lp_k")
}

// positionsJoin is the rows of src that the block bitmaps of k (lp_k or
// a derived table of its rows named lp_k) mark. An equality join on the
// block, which DuckDB plans as a hash join: each row meets its own
// block's bitmap by reference. Until #360 the rows were a SEMI JOIN on
// get_bit over one bitmap of the file's rows, and before #340 a cross
// join; DuckDB plans both as nested loop joins that copy the bitmap side
// into every chunk, so a pass cost the file's rows times the bitmap's
// size. get_bit goes in the WHERE: in a SEMI JOIN's ON next to the
// equality, DuckDB plans a blockwise nested loop join again; in this inner
// join's ON it would be lifted to a filter, but the WHERE says so plainly.
func positionsJoin(src, k string) string {
	mask := int64(1)<<positionsBlockShift - 1
	return fmt.Sprintf("%s JOIN %s ON lp_k.lp_k = file_row_number >> %d WHERE get_bit(lp_k.lp_b, (file_row_number & %d)::INTEGER) = 1",
		src, k, positionsBlockShift, mask)
}

// facetPositionsSQL is facet_positions over src for the clause where
// (" WHERE ..." or "") with arguments whereArgs: with bitmap, over the
// rows lp_k marks in its block bitmaps (src must read file_row_number). Its arguments are whereArgs once with the bitmap,
// else once a pass that reads the rows (ag when there is an approximate
// facet, then gs). Every row is (t, f, r, c, e, top) as facet_scan's: t
// 0 the matching rows' count, t 1 an exact facet's value and count, t 2
// an approximate facet's first pass, t 3 its every value's count when
// its estimate is at most facetExactMaxDistinct, else t 4 its top
// list's counts. With the bitmap and match positive, and at most match
// rows matching, t 6 is the matching rows' positions and times less the
// first (r, "position:time" in position order), their number (c) and the
// first (e); with more matching its r is NULL and its c 0. With an
// approximate facet ag computes t 6 as it reads the matching rows;
// without one t 6 is a pass of its own, whose join reads no block when
// more than match rows match. The clause form has no t 6.
func facetPositionsSQL(src, where string, whereArgs []any, bitmap bool, exact, approx []scanCol, match int64) (string, []any) {
	return facetPositionsFrom(src, src+where, whereArgs, bitmap, exact, approx, match)
}

// facetPositionsFrom is facetPositionsSQL with the clause already
// applied to src in matching (Layout.filtered), whose arguments are
// whereArgs. The passes over the rows lp_k marks read src as it is:
// the clause, and so its conditions on raw, is in the one pass that
// finds them.
func facetPositionsFrom(src, matching string, whereArgs []any, bitmap bool, exact, approx []scanCol, match int64) (string, []any) {
	var args []any
	// from is a pass's FROM clause over the matching rows.
	from := func() string {
		if bitmap {
			return " FROM " + positionsRows(src)
		}
		args = append(args, whereArgs...)
		return " FROM " + matching
	}
	maxDistinct := strconv.FormatInt(facetExactMaxDistinct, 10)
	n := strconv.FormatInt(match, 10)
	matches := bitmap && match > 0
	var ctes []string
	if bitmap {
		// lp_k: one row a block of 2^positionsBlockShift rows that holds a
		// match, its bitmap and count; lp_bm: the count (a BIGINT, as SUM
		// gives a HUGEINT) and, with match, the first time.
		kt0, t0 := "", ""
		if match > 0 {
			kt0, t0 = `, MIN(`+duckdb.EpochMsSQL+`) AS lp_kt0`, ", MIN(lp_kt0) AS lp_t0"
		}
		mask := strconv.FormatInt(int64(1)<<positionsBlockShift-1, 10)
		ctes = append(ctes, "lp_k AS MATERIALIZED (SELECT file_row_number >> "+strconv.Itoa(positionsBlockShift)+" AS lp_k, bitstring_agg(file_row_number & "+mask+", 0, "+mask+
			") AS lp_b, COUNT(*) AS lp_kn"+kt0+" FROM "+matching+" GROUP BY 1)",
			"lp_bm AS MATERIALIZED (SELECT COALESCE(SUM(lp_kn), 0)::BIGINT AS lp_n"+t0+" FROM lp_k)")
		args = append(args, whereArgs...)
	}
	if len(approx) > 0 {
		vals := make([]string, 0, len(approx)+2)
		aggs := []string{"COUNT(*) AS lp_n"}
		for i, c := range approx {
			p := fmt.Sprintf("p%d", i)
			vals = append(vals, c.value+" AS "+p)
			aggs = append(aggs, fmt.Sprintf("COUNT(%[1]s) AS n%[2]d, approx_count_distinct(%[1]s) AS e%[2]d, approx_top_k(%[3]s, %[4]d) FILTER (WHERE %[1]s IS NOT NULL) AS top%[2]d",
				p, i, c.render(p), c.k))
		}
		g := ""
		if matches {
			// t 6 in ag, one pass fewer and one hash table fewer (#360):
			// lp_g is lp_bm's one row. Over match rows the FILTER keeps
			// none, as t 6's own pass returns none.
			vals = append(vals, duckdb.EpochMsSQL+` AS lp_ms`, "file_row_number AS lp_frn")
			keep := " FILTER (WHERE lp_gn <= " + n + ")"
			aggs = append(aggs, "string_agg(lp_frn::VARCHAR || ':' || (lp_ms - lp_gt0)::VARCHAR, ',' ORDER BY lp_frn)"+keep+" AS lp_r6",
				"COUNT(*)"+keep+" AS lp_c6", "ANY_VALUE(lp_gt0)"+keep+" AS lp_t6")
			g = ", (SELECT lp_n AS lp_gn, lp_t0 AS lp_gt0 FROM lp_bm) lp_g"
		}
		// Concatenated rather than formatted: the clause can hold a
		// literal %.
		ctes = append(ctes, "ag AS MATERIALIZED (SELECT "+strings.Join(aggs, ", ")+" FROM (SELECT "+strings.Join(vals, ", ")+from()+")"+g+")")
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
	// A row with no time makes its pair NULL, which string_agg skips, so
	// the pairs fall short of the count and parseMatches keeps none.
	switch {
	case matches && len(approx) > 0:
		b.WriteString(" UNION ALL SELECT 6, 1, lp_r6, lp_c6, lp_t6, NULL FROM ag")
	case matches:
		// Its own pass: the first time is a scalar subquery, and over
		// match rows the join's build side is empty, so DuckDB skips the
		// scan and builds no table.
		b.WriteString(` UNION ALL SELECT 6, 1, string_agg(lp_frn::VARCHAR || ':' || (lp_ms - lp_t0)::VARCHAR, ',' ORDER BY lp_frn), COUNT(*), ANY_VALUE(lp_t0), NULL FROM (SELECT ` + duckdb.EpochMsSQL + ` AS lp_ms, file_row_number AS lp_frn, (SELECT lp_t0 FROM lp_bm) AS lp_t0 FROM ` +
			positionsJoin(src, "(SELECT lp_k, lp_b FROM lp_k WHERE (SELECT lp_n FROM lp_bm) <= "+n+") lp_k") + ")")
	}
	return b.String(), args
}

// buildFacetPositions is facet_positions over src for layout, and its
// arguments.
func buildFacetPositions(src string, layout Layout, bitmap bool, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere, match int64) (string, []any, error) {
	ex, err := scanCols(exact, promoted, layout)
	if err != nil {
		return "", nil, err
	}
	ap, err := scanCols(approx, promoted, layout)
	if err != nil {
		return "", nil, err
	}
	matching, args, err := facetFrom(src, base, layout)
	if err != nil {
		return "", nil, err
	}
	sqlText, all := facetPositionsFrom(src, matching, args, bitmap, ex, ap, match)
	return sqlText, all, nil
}

func (e *Executor) logPositionsOOM(id string, err error) {
	e.logger.Warn("facet statement over the matching rows ran out of memory; running the facet statements one by one", "segment", id, "error", err)
}

// execFacetPositions runs facet_positions on a sealed request's
// statement connection. preserve_insertion_order is left on, unlike
// facet_scan's: its passes are aggregates with no LIMIT, so the setting
// changes neither its plan nor its memory (measured within noise). In
// the bitmap form it asks mb for the matching rows (#332): the buffer's
// matched is set when they all came back.
func (e *Executor) execFacetPositions(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer, exact, approx []*facetJob, promoted promote.Snapshot, base *segmentWhere, mb *matchBuilder) (*facetScanBuf, error) {
	jobs := append(append([]*facetJob{}, exact...), approx...)
	bitmap := positionsBitmap(base.reads(f.layout), jobsReads(jobs, promoted, f.layout), f.rows)
	src := f.source(seg.LocalPath.String)
	var match int64
	if bitmap {
		src = f.positions(seg.LocalPath.String)
		match = mb.cap(f)
	}
	sqlText, args, err := buildFacetPositions(src, f.layout, bitmap, exact, approx, promoted, base, match)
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
	if match > 0 && buf.rows <= match {
		// The text must hold every matching row: one it could not render
		// (a NULL time) or parse leaves the cache without them, and the
		// facets as they are.
		buf.matched = buf.packed && int64(buf.m.len()) == buf.rows
		if !buf.matched {
			e.logger.Debug("facet statement's matching rows incomplete; keeping none for the match cache", "segment", seg.ID, "rows", buf.rows, "returned", buf.m.len())
			buf.m = matchRows{}
		}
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
	src, bitmap := openForm("events", base)
	sqlText, args, err := buildFacetPositions(src, openLayout, bitmap, exact, approx, promoted, base, 0)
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

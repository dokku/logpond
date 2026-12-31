package query

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The fold (#269). A search with facets read each segment it searched
// twice: its own statement, then the facets' first pass (#240's
// facet_scan), each evaluating the filter over the bodies. On a segment
// that is in the facet sample, the fold adds the search's keys to
// facet_scan's m and the page's positions to its result, so one
// statement evaluates the filter for both; the page's rows are then
// fetched by position, as the keys-first paths fetch them, and the
// facet rows go into the first pass for that sample index, which skips
// its own statement there.
//
// The fold runs where facet_scan would and its rows fit B, sized with
// the key columns' widths too. Otherwise (a filter on time alone, a
// timestamp facet, a sealed try that may not spill, an open source
// without QueryActiveUnordered, more than B rows, out of memory, the
// insertion-order reset failing) the search runs today's statement and
// the facets #240's path for that segment.

// formFold is the fold's statement form, for the pool and the hooks.
const formFold stmtForm = "fold"

// foldOff, when set, runs the search and the facets apart (tests).
var foldOff bool

// foldKeys is the search's part of the fold: m's key columns, their
// order with the tie-break, the cursor and bound clause over them, and
// the rows the page needs.
type foldKeys struct {
	// cols is m's key columns as selected, names the same columns as
	// m names them.
	cols, names []string
	order       string
	places      Compiled
	needed      int
	// pos is the position column; file, on the open segment, the file
	// column.
	pos, file string
}

// foldRow is one of the page's rows from the fold: its rank, its
// position and, on the open segment, its file.
type foldRow struct{ k, pos, file int64 }

// facetRun is a request's facets while its search runs: the jobs, the
// sample, and the first passes the fold already made, by sample index.
type facetRun struct {
	sample        []catalog.Segment
	index         map[string]int
	out           map[string]FacetResult
	exact, approx []*facetJob
	folded        map[int]*facetScanBuf
	// oom marks the sample indexes where fold_positions ran out of
	// memory: the facets run today's statements there, under a grant of
	// their own (#331).
	oom map[int]bool
}

// keyWidth is a key column's estimated width a row in m: 16 for the
// timestamp and a position, and a facet's width for a sort field.
func keyWidth(field string, promoted promote.Snapshot, f *footer) int64 {
	if field == "timestamp" {
		return stringSlot
	}
	if f == nil {
		return stringSlot + openCoreWidth
	}
	return sealedFacetWidth(field, promoted, f)
}

// foldFields is the timestamp and the sort fields, each once.
func foldFields(sortKeys []SortKey) []string {
	out := []string{"timestamp"}
	for _, k := range sortKeys {
		if k.Field != "timestamp" && !containsString(out, k.Field) {
			out = append(out, k.Field)
		}
	}
	return out
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// sealedFoldKeys is the fold's keys on a sealed segment: today's ORDER
// BY and tie-break, and the rowParquet cursor and bound clause.
func sealedFoldKeys(sortKeys []SortKey, orderBy string, places Compiled, needed int) *foldKeys {
	k := &foldKeys{order: orderBy, places: places, needed: needed, pos: "file_row_number"}
	for _, f := range foldFields(sortKeys) {
		k.names = append(k.names, quoteIdent(f))
	}
	k.names = append(k.names, "file_row_number")
	k.cols = k.names
	return k
}

// openFoldKeys is the fold's keys on the open segment: activeKeys'
// order (every key NULLS LAST, then the file and the rowid in the first
// key's direction) and the rowOpen cursor and bound clause.
func openFoldKeys(sortKeys []SortKey, places Compiled, needed int) *foldKeys {
	tie := "ASC"
	if strings.EqualFold(sortKeys[0].Order, "desc") {
		tie = "DESC"
	}
	file, row := quoteIdent(duckdb.KeyFileColumn), quoteIdent(duckdb.KeyRowColumn)
	k := &foldKeys{places: places, needed: needed, pos: row, file: file}
	var order []string
	for _, s := range sortKeys {
		dir := "ASC"
		if s.Order == "desc" {
			dir = "DESC"
		}
		order = append(order, quoteIdent(s.Field)+" "+dir+" NULLS LAST")
	}
	order = append(order, file+" "+tie+" NULLS LAST", row+" "+tie+" NULLS LAST")
	k.order = strings.Join(order, ", ")
	for _, f := range foldFields(sortKeys) {
		k.names = append(k.names, quoteIdent(f))
	}
	k.names = append(k.names, file, row)
	k.cols = k.names
	return k
}

// prepareFacets checks the request's facets and makes their jobs over
// sample.
func (e *Executor) prepareFacets(sample []catalog.Segment, promoted promote.Snapshot, specs []FacetSpec) (*facetRun, error) {
	fr := &facetRun{sample: sample, index: make(map[string]int, len(sample)), out: make(map[string]FacetResult, len(specs)), folded: map[int]*facetScanBuf{}, oom: map[int]bool{}}
	for i, s := range sample {
		fr.index[s.ID] = i
	}
	obs := e.observer()
	for _, spec := range specs {
		capN := spec.CardinalityCap
		if capN <= 0 {
			capN = 50
		}
		// A facet whose field can't be searched (a stored facet on
		// attributes.a.* or an unknown field) comes back unavailable
		// instead of failing the search it was sent with (#224).
		if _, _, err := facetExpr(spec.Field, promoted, nil); err != nil || !FacetFieldValid(spec.Field) {
			fr.out[spec.Name] = FacetResult{CardinalityCap: capN, Unavailable: FacetInvalidField, Values: []FacetValue{}}
			if obs != nil {
				obs.FacetUnavailable(FacetInvalidField)
			}
			continue
		}
		if notFacetedFields[spec.Field] {
			fr.out[spec.Name] = FacetResult{CardinalityCap: capN, Unavailable: FacetNotSupported, Values: []FacetValue{}}
			if obs != nil {
				obs.FacetUnavailable(FacetNotSupported)
			}
			continue
		}
		j := &facetJob{spec: spec, capN: capN, k: facetK(capN), counts: map[string]int64{}, passes: make([]phaseA, len(sample)),
			state: make([]scanState, len(sample)), fullIDs: make([][]int32, len(sample)), tops: make([]map[string]int64, len(sample))}
		if exactFacetFields[spec.Field] {
			j.exact = true
			fr.exact = append(fr.exact, j)
		} else {
			fr.approx = append(fr.approx, j)
		}
	}
	return fr, nil
}

// foldSegment reads segment s for the search and, in the same
// statement, for the facets' first pass, when it can. ok false: the
// caller runs today's search statement, and the facets #240's path.
func (e *Executor) foldSegment(ctx context.Context, fr *facetRun, s catalog.Segment, base *segmentWhere, promoted promote.Snapshot, cursor, bound *cursorState, sortKeys []SortKey, orderBy string, needed int) (evs []ResultEvent, scanned int64, ok bool, err error) {
	i, in := fr.index[s.ID]
	if !in || foldOff || facetScanOff || timeOnly(base) || !scanSupported(fr.exact, fr.approx) {
		return nil, 0, false, nil
	}
	places := func(kind byte) Compiled {
		return CombineAnd(cursor.clause(s.ID, kind), bound.beforeClause(s.ID, kind))
	}
	if s.State == catalog.StateActive {
		return e.openFold(ctx, fr, i, s, base, promoted, places(rowOpen), sortKeys, needed)
	}
	if !s.LocalPath.Valid {
		return nil, 0, false, nil
	}
	desc := strings.EqualFold(sortKeys[0].Order, "desc")
	keys := sealedFoldKeys(sortKeys, orderBy+", "+parquetRowOrder(desc), places(rowParquet), needed)
	// The page the cache can serve: fold_positions then leaves its keys
	// out, and the search reads the page from the entry (#331). Asked
	// only when fold_positions runs, so a fold under B touches no entry.
	sortedOnTime := len(sortKeys) == 1 && sortKeys[0].Field == "timestamp" && bound == nil
	warm := func() bool { return sortedOnTime && e.matchHeld(ctx, s, base) }
	return e.sealedFold(ctx, fr, i, s, base, promoted, keys, sortKeys, warm)
}

func (e *Executor) logFoldOOM(id string, err error) {
	e.logger.Warn("search and facet statement ran out of memory; running them one by one", "segment", id, "error", err)
}

// sealedFold runs the fold on a sealed segment under the facets' shared
// grant, then fetches the page's rows from the file it read.
func (e *Executor) sealedFold(ctx context.Context, fr *facetRun, i int, s catalog.Segment, base *segmentWhere, promoted promote.Snapshot, keys *foldKeys, sortKeys []SortKey, warm func() bool) ([]ResultEvent, int64, bool, error) {
	qs := e.firstQueries(i, fr.exact, fr.approx, promoted, base)
	var (
		buf          *facetScanBuf
		keySeg       catalog.Segment
		keyFile      string
		bounded      bool
		limit, spill int64
		// oom: fold_positions ran out of memory; noKeys: it ran without
		// the keys pass (warm).
		oom, noKeys bool
	)
	mb := e.beginMatch(ctx, s, base)
	defer mb.end()
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formFold, agg: true,
		reads:  queriesReads(qs),
		limits: func(l, sp int64) { limit, spill, bounded = l, sp, true },
		keep:   mb.keep,
		// The facet counts and match rows come from m, base's rows; the
		// cursor and bound apply only to the page's rows within them, so
		// base alone rules a file out.
		where: base.forLayout,
		// The fold's rows on no matching row: no page rows, a count of 0
		// and empty counts, folded so the facets read the file no more.
		skipped: func(*footer) {
			buf = newFacetScanBuf(len(fr.exact), len(fr.approx))
		},
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			tryBounded, tryLimit := bounded, limit
			bounded = false
			buf, oom, noKeys = nil, false, false
			mb.reset()
			// The file the positions come from, keyed while the segment
			// is held, as the keys-first search keys it.
			keySeg, keyFile = seg, f.key
			// runPositions runs fold_positions in the same grant (#331):
			// it holds no rows in a CTE (lp_k is one row a block), so it
			// needs neither B nor a spill, though its hash tables grow
			// with the file's rows, about 0.9 bytes a row (#360).
			// fold_positions off runs today's statements; out of memory
			// too, the facets' under a grant of their own.
			runPositions := func() (bool, error) {
				if !foldPositionsOn() || linesHeldOften(f, base, append(append([]*facetJob{}, fr.exact...), fr.approx...), promoted) {
					return false, nil
				}
				k := keys
				if warm() {
					k, noKeys = nil, true
				}
				got, err := e.execFoldPositions(ctx, conn, seg, f, fr, promoted, base, mb, k)
				switch {
				case isOOM(err):
					oom = true
					e.logFoldPositionsOOM(seg.ID, err)
					return false, nil
				case err != nil:
					return false, err
				}
				buf = got
				mb.found(got)
				return false, nil
			}
			if tryBounded && spill == 0 {
				return runPositions()
			}
			if !tryBounded {
				l, err := connLimit(ctx, conn)
				if err != nil {
					return runPositions()
				}
				tryLimit = l
			}
			var w int64
			for _, j := range append(append([]*facetJob{}, fr.exact...), fr.approx...) {
				w += sealedFacetWidth(j.spec.Field, promoted, f)
			}
			for _, field := range foldFields(sortKeys) {
				w += keyWidth(field, promoted, f)
			}
			w += stringSlot // file_row_number
			match := mb.cap(f)
			if match > 0 {
				w += matchScanRowBytes
			}
			b := facetScanRows(tryLimit, w)
			if b < 1 {
				return runPositions()
			}
			got, err := e.execFacetScan(ctx, conn, seg, f, fr.exact, fr.approx, promoted, base, b, keys, match)
			switch {
			case errors.Is(err, errFacetScanReset):
				return false, err
			case isOOM(err):
				e.logFoldOOM(seg.ID, err)
				return false, nil
			case err != nil:
				return false, err
			}
			if got.rows > b {
				// fold_positions keeps the matches or marks them over; when
				// it does not run, the facets' statement on this segment,
				// which follows, does (#332).
				e.logger.Debug("search and facet statement over its row bound; reading the matching rows once", "segment", seg.ID, "bound", b)
				ret, err := runPositions()
				if oom {
					// As the facets' path marks it after its own partial
					// facet_scan, which no longer runs here.
					mb.over()
				}
				return ret, err
			}
			buf = got
			mb.found(got)
			return false, nil
		},
	})
	mb.done(err)
	// The entry is stored once the statement ends: requests waiting on
	// the build need not wait through the fetch too.
	mb.end()
	if err != nil {
		if skipSealed(ctx, err) {
			return nil, 0, true, nil
		}
		if errors.Is(err, errFacetScanReset) || errors.Is(err, ErrSealedReadOutOfMemory) {
			return nil, 0, false, nil
		}
		return nil, 0, false, err
	}
	if oom {
		fr.oom[i] = true
	}
	if buf == nil {
		return nil, 0, false, nil
	}
	if noKeys {
		// The search reads the page from the cache's entry.
		fr.folded[i] = buf
		return nil, 0, false, nil
	}
	if len(buf.keys) == 0 {
		fr.folded[i] = buf
		return nil, 0, true, nil
	}
	positions := make([]int64, len(buf.keys))
	for n, k := range buf.keys {
		positions[n] = k.pos
	}
	evs, err := e.fetchSealedRows(ctx, keySeg, keyFile, base.window(), positions)
	if err != nil {
		// Another file under the segment's ID: the search skips it, and
		// so must the facets, which run #240's path there.
		if skipSealed(ctx, err) {
			return nil, 0, true, nil
		}
		return nil, 0, true, err
	}
	fr.folded[i] = buf
	return evs, int64(len(positions)), true, nil
}

// openFold runs the fold on the open segment with insertion order off
// for it alone, then fetches the page's rows by file and rowid. A row
// missing at the fetch runs today's statement, which reads its keys
// again.
func (e *Executor) openFold(ctx context.Context, fr *facetRun, i int, s catalog.Segment, base *segmentWhere, promoted promote.Snapshot, places Compiled, sortKeys []SortKey, needed int) ([]ResultEvent, int64, bool, error) {
	release := e.acquireSegment(s.ID)
	defer release()
	if e.active == nil {
		return nil, 0, true, nil
	}
	uq, ok := e.active.(activeUnorderedQuerier)
	if !ok {
		return nil, 0, false, nil
	}
	limit, open, err := e.openLimit(ctx, s.ID)
	if err != nil {
		if skipUnavailable(ctx, s.ID, err) {
			return nil, 0, true, nil
		}
		e.logger.Debug("search and facet statement: open segment limit unknown; running them one by one", "segment", s.ID, "error", err)
		return nil, 0, false, nil
	}
	if !open {
		return nil, 0, true, nil
	}
	size := int64(1024)
	if e.sealed != nil && e.sealed.opts.EventSize > 0 {
		size = e.sealed.opts.EventSize
	}
	var w int64
	for _, j := range append(append([]*facetJob{}, fr.exact...), fr.approx...) {
		w += openFacetWidth(j.spec.Field, promoted, size)
	}
	for _, field := range foldFields(sortKeys) {
		w += keyWidth(field, promoted, nil)
	}
	w += 2 * stringSlot // the file and the rowid
	b := facetScanRows(limit, w)
	keys := openFoldKeys(sortKeys, places, needed)
	// positions runs fold_positions (#331) where the fold gives up.
	positions := func() (*facetScanBuf, bool, error) {
		if !foldPositionsOn() {
			return nil, true, nil
		}
		got, open, plain, err := e.openFoldPositions(ctx, s, fr, promoted, base, keys)
		if plain {
			fr.oom[i] = true
		}
		return got, open, err
	}
	var buf *facetScanBuf
	if b < 1 {
		buf, open, err = positions()
	} else {
		buf, open, err = e.openFoldScan(ctx, uq, s, fr, promoted, base, keys, b)
		if err == nil && open && buf != nil && buf.rows > b {
			e.logger.Debug("search and facet statement over its row bound; reading the matching rows once", "segment", s.ID, "bound", b)
			buf, open, err = positions()
		}
	}
	if err != nil {
		if skipUnavailable(ctx, s.ID, err) {
			return nil, 0, true, nil
		}
		return nil, 0, false, err
	}
	if !open {
		return nil, 0, true, nil
	}
	if buf == nil {
		return nil, 0, false, nil
	}
	kk := make([][]any, len(buf.keys))
	for n, k := range buf.keys {
		kk[n] = []any{k.file, k.pos}
	}
	afterKeys(s.ID, kk)
	rks, err := rowKeysOf(s.ID, kk)
	if err != nil {
		return nil, 0, true, err
	}
	out := make([]ResultEvent, 0, len(rks))
	for start := 0; start < len(rks); start += activeExportPage {
		evs, miss, open, err := e.fetchActivePage(ctx, s.ID, StreamAll, rks[start:min(start+activeExportPage, len(rks))])
		if err != nil {
			if skipUnavailable(ctx, s.ID, err) {
				return nil, 0, true, nil
			}
			return nil, 0, true, err
		}
		if !open {
			return nil, 0, true, nil
		}
		if miss != nil {
			// Today's statement, which reads the keys again (once more on
			// a second miss): up to three reads where today has two.
			where, err := base.forLayout(openLayout)
			if err != nil {
				return nil, 0, true, err
			}
			fr.folded[i] = buf
			evs, n, err := e.queryActive(ctx, s.ID, CombineAnd(where, places), sortKeys, needed)
			return evs, n, true, err
		}
		out = append(out, evs...)
	}
	fr.folded[i] = buf
	return out, int64(len(out)), true, nil
}

// openFoldScan runs the fold's facet_scan on the open segment with
// insertion order off for it alone, m holding at most b + 1 rows. A nil
// buffer: it ran out of memory, and today's statements run.
func (e *Executor) openFoldScan(ctx context.Context, uq activeUnorderedQuerier, s catalog.Segment, fr *facetRun, promoted promote.Snapshot, base *segmentWhere, keys *foldKeys, b int64) (*facetScanBuf, bool, error) {
	sqlText, args, err := buildFacetScan(duckdb.KeyedEventsView, openLayout, fr.exact, fr.approx, promoted, base, b+1, keys, 0)
	if err != nil {
		return nil, true, err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(s.ID, string(formFold)); err != nil {
			if isOOM(err) {
				e.logFoldOOM(s.ID, err)
				return nil, true, nil
			}
			return nil, true, err
		}
	}
	var buf *facetScanBuf
	open, err := uq.QueryActiveUnordered(ctx, s.ID, func(rows *sql.Rows) error {
		buf = nil
		got, err := scanFacetScan(rows, len(fr.exact), len(fr.approx))
		if err == nil {
			buf = got
		}
		return err
	}, sqlText, args...)
	if err != nil {
		if isOOM(err) && !skipUnavailable(ctx, s.ID, err) {
			e.logFoldOOM(s.ID, err)
			return nil, true, nil
		}
		return nil, true, err
	}
	return buf, open, nil
}

package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
)

// Facets by cardinality (#173). An exact GROUP BY over a field whose
// values are unique per row needs a hash table the size of the field,
// far over any grant. So every facet is computed by one of three forms:
//
//   - exact, for service, level and source: one GROUP BY per segment;
//   - not faceted, for message and raw: no statement runs;
//   - approximate, for every other field: a first pass per segment
//     estimates the distinct values and lists the top K
//     (approx_count_distinct, approx_top_k); if every segment has at
//     most facetExactMaxDistinct values the exact GROUP BY runs, and
//     otherwise the union of the top lists, scored and cut, is counted
//     exactly on every segment.
//
// A facet whose statement runs out of memory (after its retry, on a
// sealed segment) is unavailable on its own; the rest of the page
// carries on.

// facetExactMaxDistinct is the estimate up to which a field is counted
// exactly: 10,000 values of up to 1KB fit a 64MB grant. A variable for
// tests.
var facetExactMaxDistinct int64 = 10_000

// facetCutHook, when set, sees every candidate union and the values the
// cut kept (tests).
var facetCutHook func(union, kept []string)

const (
	// facetTopK is the top list's length, raised to cap+1 for a facet
	// whose cap is over it.
	facetTopK = 200
	// facetMaxK bounds K (MaxFacetCap + 1).
	facetMaxK = 1001
	// facetMaxCandidates bounds the candidates counted exactly.
	facetMaxCandidates = 4096
)

// exactFacetFields are faceted exactly: their values are few.
var exactFacetFields = map[string]bool{"service": true, "level": true, "source": true}

// notFacetedFields are never faceted.
var notFacetedFields = map[string]bool{"message": true, "raw": true}

// FacetSupported reports whether field can be faceted: every field but
// message and raw (#173). Value suggestions for those are empty.
func FacetSupported(field string) bool { return !notFacetedFields[field] }

// facetK is K for a facet with cap c.
func facetK(c int) int {
	return min(max(facetTopK, c+1), facetMaxK)
}

type facetRow struct {
	Value string
	Count int64
}

// errFacetOOM marks a facet statement that ran out of memory.
var errFacetOOM = errors.New("facet out of memory")

func (e *Executor) computeFacets(ctx context.Context, sample []catalog.Segment, base *segmentWhere, promoted promote.Snapshot, specs []FacetSpec, _ int) (map[string]FacetResult, error) {
	out := make(map[string]FacetResult, len(specs))
	obs := e.observer()
	for _, spec := range specs {
		if _, _, err := facetExpr(spec.Field, promoted, nil); err != nil {
			return nil, err
		}
		capN := spec.CardinalityCap
		if capN <= 0 {
			capN = 50
		}
		if notFacetedFields[spec.Field] {
			out[spec.Name] = FacetResult{CardinalityCap: capN, Unavailable: FacetNotSupported, Values: []FacetValue{}}
			if obs != nil {
				obs.FacetUnavailable(FacetNotSupported)
			}
			continue
		}
		var fr FacetResult
		var err error
		if exactFacetFields[spec.Field] {
			fr, err = e.exactFacet(ctx, sample, base, promoted, spec)
		} else {
			fr, err = e.approxFacet(ctx, sample, base, promoted, spec)
		}
		if errors.Is(err, errFacetOOM) {
			fr = FacetResult{CardinalityCap: capN, Unavailable: FacetOutOfMemory, Values: []FacetValue{}}
			if obs != nil {
				obs.FacetUnavailable(FacetOutOfMemory)
			}
			e.logger.Warn("facet unavailable: out of memory", "facet", spec.Name, "field", spec.Field)
			err = nil
		}
		if err != nil {
			return nil, fmt.Errorf("facet %s: %w", spec.Name, err)
		}
		out[spec.Name] = fr
	}
	return out, nil
}

// exactFacet counts every value of the field across the sample.
func (e *Executor) exactFacet(ctx context.Context, sample []catalog.Segment, base *segmentWhere, promoted promote.Snapshot, spec FacetSpec) (FacetResult, error) {
	counts := map[string]int64{}
	hit := 0
	for _, s := range sample {
		rows, err := e.facetStatement(ctx, s, spec.Field, promoted, base, formFacet, func(value string, render func(string) string, src, where string) string {
			return "SELECT " + render("pv") + " AS v, c FROM (SELECT pv, COUNT(*) AS c FROM (SELECT " +
				value + " AS pv FROM " + src + where + ") WHERE pv IS NOT NULL GROUP BY pv) ORDER BY c DESC"
		}, nil, scanFacetRows)
		if err != nil {
			return FacetResult{}, err
		}
		any := false
		for _, r := range rows.([]facetRow) {
			counts[r.Value] += r.Count
			any = true
		}
		if any {
			hit++
		}
	}
	return buildFacetResult(spec, counts, hit), nil
}

// phaseA is one segment's first pass.
type phaseA struct {
	rows int64
	est  int64
	top  []string
}

// approxFacet is the approximate form.
func (e *Executor) approxFacet(ctx context.Context, sample []catalog.Segment, base *segmentWhere, promoted promote.Snapshot, spec FacetSpec) (FacetResult, error) {
	capN := spec.CardinalityCap
	if capN <= 0 {
		capN = 50
	}
	k := facetK(capN)
	passes := make([]phaseA, len(sample))
	exact := true
	var maxEst int64
	for i, s := range sample {
		r, err := e.facetStatement(ctx, s, spec.Field, promoted, base, formApprox, func(value string, render func(string) string, src, where string) string {
			return fmt.Sprintf("SELECT COUNT(pv), approx_count_distinct(pv), approx_top_k(r, %d) FROM (SELECT pv, ", k) +
				render("pv") + " AS r FROM (SELECT " + value + " AS pv FROM " + src + where + ") WHERE pv IS NOT NULL)"
		}, nil, scanPhaseA)
		if err != nil {
			return FacetResult{}, err
		}
		if r == nil {
			continue
		}
		p := r.(phaseA)
		passes[i] = p
		maxEst = max(maxEst, p.est)
		if p.est > facetExactMaxDistinct {
			exact = false
		}
	}
	if exact {
		return e.exactFacet(ctx, sample, base, promoted, spec)
	}
	if o := e.observer(); o != nil {
		o.FacetApproximate()
	}
	cands := facetCandidates(passes, k)
	res := FacetResult{CardinalityCap: capN, Approximate: true, DistinctEstimate: maxEst, Truncated: true, Values: []FacetValue{}}
	if len(cands) == 0 {
		return res, nil
	}
	counts := map[string]int64{}
	hit := 0
	for _, s := range sample {
		r, err := e.facetStatement(ctx, s, spec.Field, promoted, base, formCandidate, func(value string, render func(string) string, src, where string) string {
			return "SELECT r, COUNT(*) FROM (SELECT " + render("pv") + " AS r FROM (SELECT " + value + " AS pv FROM " + src + where +
				") WHERE pv IS NOT NULL) WHERE r IN (SELECT unnest(?::VARCHAR[])) GROUP BY r"
		}, cands, scanFacetRows)
		if err != nil {
			return FacetResult{}, err
		}
		any := false
		for _, row := range r.([]facetRow) {
			counts[row.Value] += row.Count
			any = true
		}
		if any {
			hit++
		}
	}
	res.SampleSegments = hit
	values := make([]FacetValue, 0, len(counts))
	for v, c := range counts {
		values = append(values, FacetValue{Value: v, Count: c})
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].Count != values[j].Count {
			return values[i].Count > values[j].Count
		}
		return values[i].Value < values[j].Value
	})
	if len(values) > capN {
		values = values[:capN]
	}
	res.Values = values
	return res, nil
}

// facetCandidates is the union of the segments' top lists, each value
// scored Σ rows_s × (K - rank_s) / K, cut to the facetMaxCandidates
// best, ties broken by the value's text.
func facetCandidates(passes []phaseA, k int) []string {
	score := map[string]float64{}
	for _, p := range passes {
		for rank, v := range p.top {
			score[v] += float64(p.rows) * float64(k-rank) / float64(k)
		}
	}
	vals := make([]string, 0, len(score))
	for v := range score {
		vals = append(vals, v)
	}
	sort.Slice(vals, func(i, j int) bool {
		if score[vals[i]] != score[vals[j]] {
			return score[vals[i]] > score[vals[j]]
		}
		return vals[i] < vals[j]
	})
	union := vals
	if len(vals) > facetMaxCandidates {
		vals = vals[:facetMaxCandidates]
	}
	if facetCutHook != nil {
		facetCutHook(union, vals)
	}
	return vals
}

// facetSQL builds a facet statement from the field's value and render
// expressions, the source and the WHERE (" WHERE ..." or "").
type facetSQL func(value string, render func(string) string, src, where string) string

// facetStatement runs one facet statement on segment s and scans it. A
// sealed segment's statement runs under the pool, an open one's on the
// writer's instance; out of memory on either is errFacetOOM. A segment
// skipped (too large, removed, unavailable) gives a nil result.
func (e *Executor) facetStatement(ctx context.Context, s catalog.Segment, field string, promoted promote.Snapshot, w *segmentWhere, form stmtForm, build facetSQL, list []string, scan func(*sql.Rows) (any, error)) (any, error) {
	sqlFor := func(src string, layout Layout) (string, []any, error) {
		value, render, err := facetExpr(field, promoted, layout)
		if err != nil {
			return "", nil, err
		}
		base, err := w.forLayout(layout)
		if err != nil {
			return "", nil, err
		}
		where := ""
		if base.SQL != "" {
			where = " WHERE " + base.SQL
		}
		args := append([]any{}, base.Args...)
		if list != nil {
			args = append(args, list)
		}
		return build(value, render, src, where), args, nil
	}
	empty := func() (any, error) {
		if form == formApprox {
			return nil, nil
		}
		return []facetRow{}, nil
	}
	if s.State == catalog.StateActive {
		release := e.acquireSegment(s.ID)
		defer release()
		if e.active == nil {
			return empty()
		}
		sqlText, args, err := sqlFor("events", nil)
		if err != nil {
			return nil, err
		}
		if facetStmtHook != nil {
			if err := facetStmtHook(s.ID, string(form)); err != nil {
				return nil, facetErr(err)
			}
		}
		rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText, args...)
		if err != nil {
			if skipUnavailable(ctx, s.ID, err) {
				return empty()
			}
			return nil, facetErr(err)
		}
		if !open {
			return empty()
		}
		defer rows.Close()
		out, err := scan(rows)
		if err != nil {
			return nil, facetErr(err)
		}
		return out, nil
	}
	if !s.LocalPath.Valid {
		return empty()
	}
	var out any
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: form, agg: true,
		reads: func(l Layout) readSet { return w.reads(l).union(facetReads(field, promoted, l)) },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(seg.LocalPath.String))
			sqlText, args, err := sqlFor(src, f.layout)
			if err != nil {
				return false, err
			}
			if facetStmtHook != nil {
				if err := facetStmtHook(seg.ID, string(form)); err != nil {
					return false, err
				}
			}
			rows, err := conn.QueryContext(ctx, sqlText, args...)
			if err != nil {
				return false, err
			}
			defer rows.Close()
			out, err = scan(rows)
			return false, err
		},
	})
	if err != nil {
		if skipSealed(ctx, err) {
			return empty()
		}
		return nil, facetErr(err)
	}
	if out == nil {
		return empty()
	}
	return out, nil
}

// facetStmtHook, when set, runs before every facet statement (tests).
var facetStmtHook func(segment, form string) error

// facetErr maps out-of-memory to errFacetOOM.
func facetErr(err error) error {
	if errors.Is(err, ErrSealedReadOutOfMemory) || isOOM(err) {
		return fmt.Errorf("%w: %v", errFacetOOM, err)
	}
	return err
}

func scanFacetRows(rows *sql.Rows) (any, error) {
	out := []facetRow{}
	for rows.Next() {
		var v sql.NullString
		var c int64
		if err := rows.Scan(&v, &c); err != nil {
			return nil, fmt.Errorf("scanning facet row: %w", err)
		}
		if !v.Valid {
			continue
		}
		out = append(out, facetRow{Value: v.String, Count: c})
	}
	return out, rows.Err()
}

func scanPhaseA(rows *sql.Rows) (any, error) {
	var p phaseA
	if !rows.Next() {
		return nil, rows.Err()
	}
	var top any
	if err := rows.Scan(&p.rows, &p.est, &top); err != nil {
		return nil, fmt.Errorf("scanning facet estimate: %w", err)
	}
	if list, ok := top.([]any); ok {
		for _, v := range list {
			if s, ok := v.(string); ok {
				p.top = append(p.top, s)
			}
		}
	}
	return p, rows.Err()
}

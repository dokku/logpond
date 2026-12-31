package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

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

// facetTopK is the top list's length, raised to cap+1 for a facet whose
// cap is over it. A variable for tests.
var facetTopK = 200

const (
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

// facetJob is one facet of a request while it is computed.
type facetJob struct {
	spec  FacetSpec
	capN  int
	exact bool // service, level, source: counted exactly from the start
	k     int
	// The first pass's results, by sample index (approximate form).
	passes []phaseA
	maxEst int64
	// exactByEst: every segment's estimate was at most
	// facetExactMaxDistinct, so the second pass counts every value.
	exactByEst bool
	cands      []string
	counts     map[string]int64
	hit        int
	oom        bool // unavailable: out of memory
	// Where each segment's first pass came from, and what facet_scan
	// counted (#240): the values of the full segments, each stored once
	// with its summed count, the ids each full segment held, and each
	// top segment's counts of its own top list.
	state   []scanState
	intern  map[string]int32
	names   []string
	sums    []int64
	fullIDs [][]int32
	tops    []map[string]int64
}

// phaseA is one segment's first pass.
type phaseA struct {
	rows int64
	est  int64
	top  []string
}

// facetQuery is one facet statement on one segment, built for the
// segment's layout, and what to do with its rows.
type facetQuery struct {
	form  stmtForm
	jobs  []*facetJob // the facets it counts; one but for the exact set
	reads func(Layout) readSet
	build func(src string, layout Layout) (string, []any, error)
	scan  func(*sql.Rows) error
	// commit, when scan has set it, adds what it read to the jobs' counts.
	// It is called once the segment's statements have all succeeded, so
	// that one which cannot be read is in no facet (#425).
	commit func()
	// empty, when set, does what scan does with the rows of a file
	// whose every row base rules out (#305); nil is nothing.
	empty func()
	// failed is set when the statement ran out of memory.
	failed bool
	// split, set on an exact set of more than one field, gives a query
	// for each field, run alone when the set runs out of memory even
	// with the whole pool, so one field's failure does not take the
	// others with it.
	split func() []*facetQuery
}

// finishFacets computes every facet of fr over its sample. A request's
// facet statements on a segment run under one grant (the user's decision
// after the droplet runs), in two passes over the sample: the first
// counts the exact fields in one GROUPING SETS statement and runs each
// approximate facet's first pass; the second counts the approximate
// facets' values. A sample segment the search's fold read already has
// its first pass (#269). A statement that runs out of memory under the
// shared grant is retried on its own on one thread with the whole pool,
// when that is a larger grant; one that still does makes its facets
// unavailable, alone.
func (e *Executor) finishFacets(ctx context.Context, fr *facetRun, base *segmentWhere, promoted promote.Snapshot) (map[string]FacetResult, error) {
	sample, out, exact, approx := fr.sample, fr.out, fr.exact, fr.approx
	obs := e.observer()
	// First pass.
	for i, s := range sample {
		ex, ap := liveJobs(exact), liveJobs(approx)
		if len(ex)+len(ap) == 0 {
			break
		}
		if b := fr.folded[i]; b != nil {
			// The fold read it with the search, every job then live.
			b.merge(i, exact, approx)
			continue
		}
		if fr.oom[i] {
			// fold_positions ran out of memory there: today's statements,
			// under a grant of their own, as after facet_positions does
			// (#331).
			if err := e.runFacetQueries(ctx, s, base, e.firstQueries(i, ex, ap, promoted, base)); err != nil {
				return nil, err
			}
			continue
		}
		if err := e.firstPass(ctx, i, s, base, promoted, ex, ap); err != nil {
			return nil, err
		}
	}
	for _, j := range liveJobs(approx) {
		j.exactByEst = true
		for _, p := range j.passes {
			j.maxEst = max(j.maxEst, p.est)
			if p.est > facetExactMaxDistinct {
				j.exactByEst = false
			}
		}
		if !j.exactByEst {
			if obs != nil {
				obs.FacetApproximate()
			}
			j.cands = facetCandidates(j.passes, j.k)
		}
		j.resolveScanned()
	}
	// Second pass: only the segments whose first pass did not already
	// count what the facet needs. A segment skipped in the first pass
	// is not read.
	for i, s := range sample {
		var qs []*facetQuery
		for _, j := range liveJobs(approx) {
			if q := e.secondPassQuery(j, i, promoted, base); q != nil {
				qs = append(qs, q)
			}
		}
		if err := e.runFacetQueries(ctx, s, base, qs); err != nil {
			return nil, err
		}
	}
	for _, j := range append(exact, approx...) {
		if j.oom {
			out[j.spec.Name] = FacetResult{CardinalityCap: j.capN, Unavailable: FacetOutOfMemory, Values: []FacetValue{}}
			if obs != nil {
				obs.FacetUnavailable(FacetOutOfMemory)
			}
			e.logger.Warn("facet unavailable: out of memory", "facet", j.spec.Name, "field", j.spec.Field)
			continue
		}
		if j.exact || j.exactByEst {
			out[j.spec.Name] = buildFacetResult(j.spec, j.counts, j.hit)
			continue
		}
		out[j.spec.Name] = approxResult(j)
	}
	return out, nil
}

// liveJobs is the jobs not yet unavailable.
func liveJobs(jobs []*facetJob) []*facetJob {
	var out []*facetJob
	for _, j := range jobs {
		if !j.oom {
			out = append(out, j)
		}
	}
	return out
}

// approxResult is an approximate facet's result from its counts.
func approxResult(j *facetJob) FacetResult {
	res := FacetResult{CardinalityCap: j.capN, Approximate: true, DistinctEstimate: j.maxEst, Truncated: true, SampleSegments: j.hit, Values: []FacetValue{}}
	values := make([]FacetValue, 0, len(j.counts))
	for v, c := range j.counts {
		values = append(values, FacetValue{Value: v, Count: c})
	}
	sort.Slice(values, func(a, b int) bool {
		if values[a].Count != values[b].Count {
			return values[a].Count > values[b].Count
		}
		return values[a].Value < values[b].Value
	})
	if len(values) > j.capN {
		values = values[:j.capN]
	}
	res.Values = values
	return res
}

// facetValueSQL is the field's value and render expressions for layout.
func facetValueSQL(field string, promoted promote.Snapshot, layout Layout) (string, func(string) string, error) {
	return facetExpr(field, promoted, layout)
}

// facetFrom is src with base's clause for layout applied, as the text
// after FROM ("src WHERE ...", or src), and its arguments.
func facetFrom(src string, base *segmentWhere, layout Layout) (string, []any, error) {
	w, err := base.forLayout(layout)
	if err != nil {
		return "", nil, err
	}
	from, args := layout.filtered(src, w)
	return from, append([]any{}, args...), nil
}

// exactSetQuery counts every value of jobs' fields in one statement,
// one grouping set a field, so the segment is scanned once for all of
// them. NULL values are left out.
func (e *Executor) exactSetQuery(jobs []*facetJob, promoted promote.Snapshot, base *segmentWhere) *facetQuery {
	q := &facetQuery{form: formFacet, jobs: jobs}
	if len(jobs) > 1 {
		q.split = func() []*facetQuery {
			parts := make([]*facetQuery, 0, len(jobs))
			for _, j := range jobs {
				parts = append(parts, e.exactSetQuery([]*facetJob{j}, promoted, base))
			}
			return parts
		}
	}
	q.reads = func(l Layout) readSet {
		r := base.reads(l)
		for _, j := range jobs {
			r = r.union(facetReads(j.spec.Field, promoted, l))
		}
		return r
	}
	q.build = func(src string, layout Layout) (string, []any, error) {
		from, args, err := facetFrom(src, base, layout)
		if err != nil {
			return "", nil, err
		}
		var vals, gs, rs, sets []string
		for i, j := range jobs {
			value, render, err := facetValueSQL(j.spec.Field, promoted, layout)
			if err != nil {
				return "", nil, err
			}
			v := fmt.Sprintf("v%d", i)
			vals = append(vals, value+" AS "+v)
			gs = append(gs, "GROUPING("+v+")")
			rs = append(rs, render(v))
			sets = append(sets, "("+v+")")
		}
		// Concatenated rather than formatted: the WHERE clause can hold
		// a literal %.
		return "SELECT " + strings.Join(gs, ", ") + ", " + strings.Join(rs, ", ") + ", COUNT(*) FROM (SELECT " +
			strings.Join(vals, ", ") + " FROM " + from + ") GROUP BY GROUPING SETS (" + strings.Join(sets, ", ") + ")", args, nil
	}
	q.scan = func(rows *sql.Rows) error {
		n := len(jobs)
		got := make([]map[string]int64, n)
		for i := range got {
			got[i] = map[string]int64{}
		}
		for rows.Next() {
			gs := make([]int64, n)
			vs := make([]sql.NullString, n)
			var c int64
			dst := make([]any, 0, 2*n+1)
			for i := range gs {
				dst = append(dst, &gs[i])
			}
			for i := range vs {
				dst = append(dst, &vs[i])
			}
			dst = append(dst, &c)
			if err := rows.Scan(dst...); err != nil {
				return fmt.Errorf("scanning facet row: %w", err)
			}
			for i := range jobs {
				if gs[i] == 0 && vs[i].Valid {
					got[i][vs[i].String] += c
				}
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		q.commit = func() {
			for i, j := range jobs {
				for v, c := range got[i] {
					j.counts[v] += c
				}
				if len(got[i]) > 0 {
					j.hit++
				}
			}
		}
		return nil
	}
	return q
}

// phaseAQuery is job's first pass on the sample's i-th segment: the
// field's non-NULL count, its distinct estimate and its top K values.
func (e *Executor) phaseAQuery(j *facetJob, i int, promoted promote.Snapshot, base *segmentWhere) *facetQuery {
	return &facetQuery{
		form: formApprox, jobs: []*facetJob{j},
		reads: func(l Layout) readSet { return base.reads(l).union(facetReads(j.spec.Field, promoted, l)) },
		build: func(src string, layout Layout) (string, []any, error) {
			value, render, err := facetValueSQL(j.spec.Field, promoted, layout)
			if err != nil {
				return "", nil, err
			}
			from, args, err := facetFrom(src, base, layout)
			if err != nil {
				return "", nil, err
			}
			return fmt.Sprintf("SELECT COUNT(pv), approx_count_distinct(pv), approx_top_k(r, %d) FROM (SELECT pv, ", j.k) +
				render("pv") + " AS r FROM (SELECT " + value + " AS pv FROM " + from + ") WHERE pv IS NOT NULL)", args, nil
		},
		scan: func(rows *sql.Rows) error {
			p, err := scanPhaseA(rows)
			if err != nil {
				return err
			}
			if p != nil {
				j.passes[i] = p.(phaseA)
			}
			j.state[i] = statePlain
			return nil
		},
		// Its aggregate's one row on no rows: a count and estimate of 0
		// and no top values.
		empty: func() {
			j.passes[i] = phaseA{}
			j.state[i] = statePlain
		},
	}
}

// candidateQuery counts job's candidates exactly on a segment.
func (e *Executor) candidateQuery(j *facetJob, promoted promote.Snapshot, base *segmentWhere) *facetQuery {
	var q *facetQuery
	q = &facetQuery{
		form: formCandidate, jobs: []*facetJob{j},
		reads: func(l Layout) readSet { return base.reads(l).union(facetReads(j.spec.Field, promoted, l)) },
		build: func(src string, layout Layout) (string, []any, error) {
			value, render, err := facetValueSQL(j.spec.Field, promoted, layout)
			if err != nil {
				return "", nil, err
			}
			from, args, err := facetFrom(src, base, layout)
			if err != nil {
				return "", nil, err
			}
			cands, candArgs := textList(j.cands)
			return "SELECT r, COUNT(*) FROM (SELECT " + render("pv") + " AS r FROM (SELECT " + value + " AS pv FROM " + from +
				") WHERE pv IS NOT NULL) WHERE r IN (SELECT " + cands + ") GROUP BY r", append(args, candArgs), nil
		},
		scan: func(rows *sql.Rows) error {
			r, err := scanFacetRows(rows)
			if err != nil {
				return err
			}
			list := r.([]facetRow)
			q.commit = func() {
				for _, row := range list {
					j.counts[row.Value] += row.Count
				}
				if len(list) > 0 {
					j.hit++
				}
			}
			return nil
		},
	}
	return q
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

// runFacetQueries runs qs on segment s. On a sealed segment they share
// one grant, sized for the largest; a query that runs out of memory
// there is retried on its own with the whole pool on one thread, when
// that grant is larger than the shared one, and otherwise, or when the
// retry runs out too, its facets are marked out of memory. On an open
// segment they run on the writer's instance with no retry. A segment
// skipped (too large, removed, unavailable) adds nothing.
func (e *Executor) runFacetQueries(ctx context.Context, s catalog.Segment, base *segmentWhere, qs []*facetQuery) error {
	if len(qs) == 0 {
		return nil
	}
	if s.State == catalog.StateActive {
		release := e.acquireSegment(s.ID)
		defer release()
		if e.active == nil {
			return nil
		}
		for _, q := range qs {
			sqlText, args, err := q.build("events", openLayout)
			if err != nil {
				return err
			}
			if facetStmtHook != nil {
				if err := facetStmtHook(s.ID, string(q.form)); err != nil {
					if isOOM(err) {
						markOOM(q)
						continue
					}
					return err
				}
			}
			rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText, args...)
			if err != nil {
				if skipUnavailable(ctx, s.ID, err) {
					return nil
				}
				if isOOM(err) {
					markOOM(q)
					continue
				}
				return err
			}
			if !open {
				return nil
			}
			err = q.scan(rows)
			rows.Close()
			if err != nil {
				if isOOM(err) {
					markOOM(q)
					continue
				}
				return err
			}
			commitFacets(q)
		}
		return nil
	}
	if !s.LocalPath.Valid {
		return nil
	}
	var shared sharedTry
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formFacets, agg: true,
		reads: queriesReads(qs),
		tried: shared.record,
		// Every query's WHERE is base's (facetWhere).
		where: base.forLayout,
		skipped: func(*footer) {
			for _, q := range qs {
				q.failed = false
				q.skip()
			}
		},
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			return false, e.runSharedQueries(ctx, conn, seg, f, qs)
		},
	})
	if err != nil {
		if skipSealed(ctx, err) {
			return nil
		}
		if errors.Is(err, ErrSealedReadOutOfMemory) {
			for _, q := range qs {
				markOOM(q)
			}
			return nil
		}
		return err
	}
	return e.retryFailed(ctx, s, base, qs, shared)
}

// commitFacets adds what each of qs read to its facets.
func commitFacets(qs ...*facetQuery) {
	for _, q := range qs {
		if q.commit != nil {
			q.commit()
			q.commit = nil
		}
	}
}

// sharedTry is the grant and threads of a shared facets try.
type sharedTry struct {
	grant   int64
	threads int
}

func (t *sharedTry) record(grant int64, threads int) { t.grant, t.threads = grant, threads }

// queriesReads is the union of qs' reads.
func queriesReads(qs []*facetQuery) func(Layout) readSet {
	return func(l Layout) readSet {
		var r readSet
		for _, q := range qs {
			r = r.union(q.reads(l))
		}
		return r
	}
}

// runSharedQueries runs qs under one shared grant on conn, marking each
// that runs out of memory as failed.
func (e *Executor) runSharedQueries(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer, qs []*facetQuery) error {
	for _, q := range qs {
		q.failed = false
		start := time.Now()
		err := e.execFacetQuery(ctx, conn, seg, f, q)
		if sealedStmtDoneHook != nil {
			sealedStmtDoneHook(StmtDone{Segment: seg.ID, Form: string(q.form), Duration: time.Since(start), Err: err})
		}
		if err != nil {
			if isOOM(err) {
				q.failed = true
				continue
			}
			return err
		}
	}
	return nil
}

// retryFailed retries each of qs that ran out of memory under the
// shared try: alone on one thread with the whole pool, when that is a
// larger grant, and otherwise, or when the retry runs out too, its
// facets are marked out of memory.
func (e *Executor) retryFailed(ctx context.Context, s catalog.Segment, base *segmentWhere, qs []*facetQuery, shared sharedTry) error {
	sr := e.sealed
	for _, q := range qs {
		if !q.failed {
			commitFacets(q)
			continue
		}
		q.failed = false
		if sr == nil {
			// No pool: nothing larger to retry with.
			markOOM(q)
			continue
		}
		if shared.grant >= sr.opts.Limit && shared.threads == 1 {
			// The shared try already had the whole pool on one thread:
			// only a set's fields alone read less.
			if q.split == nil {
				markOOM(q)
				continue
			}
			for _, part := range q.split() {
				if err := e.retryFacetQuery(ctx, s, base, part); err != nil {
					return err
				}
			}
			continue
		}
		if err := e.retryFacetQuery(ctx, s, base, q); err != nil {
			return err
		}
	}
	return nil
}

// retryFacetQuery runs q alone on one thread with the whole pool, after
// it ran out of memory under the shared grant. An exact set that runs
// out again is retried field by field; a facet whose retry runs out is
// unavailable.
func (e *Executor) retryFacetQuery(ctx context.Context, s catalog.Segment, base *segmentWhere, q *facetQuery) error {
	if sr := e.sealed; sr != nil && sr.opts.Observer != nil {
		sr.opts.Observer.SealedReadOutOfMemory(true)
	}
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: q.form, agg: true, wholePool: true, reads: q.reads,
		where: base.forLayout, skipped: func(*footer) { q.skip() },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			return false, e.execFacetQuery(ctx, conn, seg, f, q)
		},
	})
	switch {
	case err == nil:
		commitFacets(q)
	case skipSealed(ctx, err):
	case errors.Is(err, ErrSealedReadOutOfMemory) || isOOM(err):
		if q.split == nil {
			markOOM(q)
			return nil
		}
		for _, part := range q.split() {
			if err := e.retryFacetQuery(ctx, s, base, part); err != nil {
				return err
			}
		}
	default:
		return err
	}
	return nil
}

// execFacetQuery runs q on a sealed segment's statement connection.
func (e *Executor) execFacetQuery(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer, q *facetQuery) error {
	src := f.source(seg.LocalPath.String)
	sqlText, args, err := q.build(src, f.layout)
	if err != nil {
		return err
	}
	if facetStmtHook != nil {
		if err := facetStmtHook(seg.ID, string(q.form)); err != nil {
			return err
		}
	}
	if facetConnHook != nil {
		facetConnHook(conn)
	}
	rows, err := conn.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	return q.scan(rows)
}

// skip is q on a file base rules out: what its scan does with no rows.
func (q *facetQuery) skip() {
	if q.empty != nil {
		q.empty()
	}
}

// markOOM makes q's facets unavailable.
func markOOM(q *facetQuery) {
	for _, j := range q.jobs {
		j.oom = true
	}
}

// facetStmtHook, when set, runs before every facet statement (tests).
var facetStmtHook func(segment, form string) error

// facetConnHook, when set, sees a sealed facet statement's connection
// before the statement runs; tests read its settings.
var facetConnHook func(conn *sql.Conn)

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

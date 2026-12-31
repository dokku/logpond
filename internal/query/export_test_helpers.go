package query

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
)

// AcquireForTest exposes the executor's per-segment refcount for tests
// that need to simulate an in-flight query (e.g., the rehydrated-delete
// busy check). The returned function releases the refcount; callers
// must invoke it exactly once.
func (e *Executor) AcquireForTest(id string) func() {
	return e.acquireSegment(id)
}

// SetActiveExportPageForTest sets how many rows one page of an active
// segment's export reads, and returns a function that restores it.
func SetActiveExportPageForTest(n int) func() {
	old := activeExportPage
	activeExportPage = n
	return func() { activeExportPage = old }
}

// SetExportQueriesForTest sets the function told of each keys ("keys")
// and row ("fetch") query an export runs, with the segment's id, and
// returns a function that removes it.
func SetExportQueriesForTest(fn func(kind, id string)) func() {
	exportQueries = fn
	return func() { exportQueries = nil }
}

// SetExportWindowForTest sets the shortest streamed run and the bytes
// of a buffered window, and returns a function that restores them.
func SetExportWindowForTest(streamRun int, windowBytes int64) func() {
	oldRun, oldBytes := exportStreamRun, exportWindowBytes
	exportStreamRun, exportWindowBytes = streamRun, windowBytes
	return func() { exportStreamRun, exportWindowBytes = oldRun, oldBytes }
}

// SetAfterActiveKeysForTest sets the function run between an open
// segment's keys query and its fetches by rowid, which may change the
// keys (the file and rowid are the last two values of each), and
// returns a function that removes it.
func SetAfterActiveKeysForTest(fn func(id string, keys [][]any)) func() {
	afterActiveKeys = fn
	return func() { afterActiveKeys = nil }
}

// SetSealedStmtHookForTest sets the function that sees every sealed
// statement before it runs (#173): its segment, form, memory_limit and
// threads; an error it returns is the statement's. It returns a
// function that removes it.
func SetSealedStmtHookForTest(fn func(StmtRecord) error) func() {
	sealedStmtHook = fn
	return func() { sealedStmtHook = nil }
}

// SetSealedStmtDoneHookForTest sets the function that sees every sealed
// statement after it ran, and each shared facet query (#359): its form,
// threads, memory_limit, try, time and error. It returns a function
// that removes it.
func SetSealedStmtDoneHookForTest(fn func(StmtDone)) func() {
	sealedStmtDoneHook = fn
	return func() { sealedStmtDoneHook = nil }
}

// SetFacetStmtHookForTest sets the function run before every facet
// statement, open or sealed, with the segment and the form ("facet",
// "facet_approx", "facet_candidates"); an error it returns is the
// statement's. ForcedOOM is an out-of-memory error for it to return.
func SetFacetStmtHookForTest(fn func(segment, form string) error) func() {
	facetStmtHook = fn
	return func() { facetStmtHook = nil }
}

// SetFacetConnHookForTest sets the function that sees a sealed facet
// statement's connection before the statement runs (today's statements,
// not facet_scan).
func SetFacetConnHookForTest(fn func(conn *sql.Conn)) func() {
	facetConnHook = fn
	return func() { facetConnHook = nil }
}

// SetFooterCloseHookForTest sets the function told of each close of a
// request's sealed reader before the request ends, with its reason
// (#304: "recycle", "key_change", "not_kept", "cancel", "set_failed",
// "facet_reset", "drop", "reclaimed"), and returns a function that
// removes it.
func SetFooterCloseHookForTest(fn func(reason string)) func() {
	footerCloseHook.Store(&fn)
	return func() { footerCloseHook.Store(nil) }
}

// SetFooterBudgetForTest sets the bytes of parsed footers a request's
// sealed reader keeps (#304), and returns a function that restores it.
func SetFooterBudgetForTest(b int64) func() {
	old := footerBudgetForTest.Swap(b)
	return func() { footerBudgetForTest.Store(old) }
}

// SealedPoolForTest is the sealed-read pool's bytes now: granted (the
// match cache's holds and the reservations included), the requests'
// reservations, and the match cache's holds; zeros without a pool.
func (e *Executor) SealedPoolForTest() (inUse, reserved, held int64) {
	if e.sealed == nil {
		return 0, 0, 0
	}
	p := e.sealed.pool
	return p.inUse(), p.reservedBytes(), p.heldBytes()
}

// SetPoolTraceForTest sets the function told of the sealed-read pool's
// give-back events (#304's measurement; see poolTrace), and returns a
// function that removes it.
func SetPoolTraceForTest(fn func(event string, d time.Duration)) func() {
	poolTrace.Store(&fn)
	return func() { poolTrace.Store(nil) }
}

// ParsedFooterBytes is the parsed size of a footer of raw bytes the
// sealed-read pool counts (#304).
func ParsedFooterBytes(raw int64) int64 { return parsedFooterBytes(raw) }

// ForcedOOM is a DuckDB out-of-memory error, for test hooks.
var ForcedOOM = errForcedOOM

// SetOpenStmtHookForTest sets a function run before every statement on an
// open segment but a facet's, and returns the function that removes it.
func SetOpenStmtHookForTest(fn func(segment string) error) func() {
	openStmtHook = fn
	return func() { openStmtHook = nil }
}

// SealedPoolInUseForTest is the bytes the sealed-read pool has granted
// now; 0 without a pool.
func (e *Executor) SealedPoolInUseForTest() int64 {
	if e.sealed == nil {
		return 0
	}
	return e.sealed.pool.inUse()
}

// SealedPoolHeldForTest is the bytes the match cache holds in the pool
// now (#269); 0 without a pool.
func (e *Executor) SealedPoolHeldForTest() int64 {
	if e.sealed == nil {
		return 0
	}
	return e.sealed.pool.heldBytes()
}

// SetMatchTTLForTest sets how long an unused match-cache entry is kept,
// returning the function that restores it.
func SetMatchTTLForTest(d time.Duration) func() {
	old := matchTTL
	matchTTL = d
	return func() { matchTTL = old }
}

// SetMatchRowsCapForTest sets the most rows a statement returns for the
// match cache, returning the function that restores it.
func SetMatchRowsCapForTest(n int64) func() {
	old := matchRowsCap
	matchRowsCap = n
	return func() { matchRowsCap = old }
}

// MatchWaitingForTest is the requests waiting on another's match-cache
// build now.
func (e *Executor) MatchWaitingForTest() int64 {
	if c := e.matchCache(); c != nil {
		return c.waiting.Load()
	}
	return 0
}

// SealedPoolWaitersForTest is the number of statements waiting for a
// grant now.
func (e *Executor) SealedPoolWaitersForTest() int {
	if e.sealed == nil {
		return 0
	}
	p := e.sealed.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, q := range p.ring {
		n += len(q.waiters)
	}
	return n
}

// SetFacetExactMaxForTest sets the distinct estimate up to which a facet
// is counted exactly, and returns a function that restores it.
func SetFacetExactMaxForTest(n int64) func() {
	old := facetExactMaxDistinct
	facetExactMaxDistinct = n
	return func() { facetExactMaxDistinct = old }
}

// SetFacetCutHookForTest sets the function that sees each approximate
// facet's candidate union and the candidates its cut kept, and returns
// a function that removes it.
func SetFacetCutHookForTest(fn func(union, kept []string)) func() {
	facetCutHook = fn
	return func() { facetCutHook = nil }
}

// SegmentNeedsForTest is a sealed segment's one-thread needs, from its
// footer: an export fetch, the same fetch with an unpromoted attribute
// filter added, and that filter's keys query.
func (e *Executor) SegmentNeedsForTest(ctx context.Context, s catalog.Segment) (fetch, fetchFiltered, keysFiltered int64, err error) {
	f, err := e.footerOf(ctx, s)
	if err != nil {
		return 0, 0, 0, err
	}
	filter := readSet{colAttributes: readJSON}
	return f.need(fetchReads()), f.need(fetchReads().union(filter)), f.need(filter), nil
}

// SetFacetTopKForTest sets the top list's least length K, and returns a
// function that restores it.
func SetFacetTopKForTest(k int) func() {
	old := facetTopK
	facetTopK = k
	return func() { facetTopK = old }
}

// SetFacetScanOffForTest makes every segment run today's separate facet
// statements instead of facet_scan (#240), and returns a function that
// restores it.
func SetFacetScanOffForTest(off bool) func() {
	old := facetScanOff
	facetScanOff = off
	return func() { facetScanOff = old }
}

// SetFacetScanRowsForTest sets the function that replaces facet_scan's
// row bound B, and returns a function that removes it.
func SetFacetScanRowsForTest(fn func(b int64) int64) func() {
	old := facetScanRowsHook
	facetScanRowsHook = fn
	return func() { facetScanRowsHook = old }
}

// SetFacetScanShareForTest sets the share of the memory limit facet_scan
// sizes its row bound for (B = L / share / w), and returns a function
// that restores it.
func SetFacetScanShareForTest(share int64) func() {
	old := facetScanShare
	facetScanShare = share
	return func() { facetScanShare = old }
}

// FacetScanShare is the share of the memory limit facet_scan sizes its
// row bound for.
func FacetScanShare() int64 { return facetScanShare }

// SetFacetUnorderedSQLForTest replaces the statements facet_scan turns
// insertion order off and back on with on a sealed instance ("" keeps
// one), and returns a function that restores them.
func SetFacetUnorderedSQLForTest(off, reset string) func() {
	oldOff, oldReset := facetUnorderedSQL, facetResetUnorderedSQL
	if off != "" {
		facetUnorderedSQL = off
	}
	if reset != "" {
		facetResetUnorderedSQL = reset
	}
	return func() { facetUnorderedSQL, facetResetUnorderedSQL = oldOff, oldReset }
}

// FacetScanSQLForTest is facet_scan over src WHERE where for exact and
// approximate value expressions (rendered as they are), m holding at
// most limit rows; its arguments after the clause's are the threshold
// twice for each approximate value.
func FacetScanSQLForTest(src, where string, exact, approx []string, k int, limit int64) string {
	id := func(v string) string { return v }
	var ex, ap []scanCol
	for _, v := range exact {
		ex = append(ex, scanCol{value: v, render: id})
	}
	for _, v := range approx {
		ap = append(ap, scanCol{value: v, render: id, k: k})
	}
	return facetScanSQL(src, where, ex, ap, limit, nil, 0)
}

// SetFoldOffForTest makes a search with facets read each segment for
// the search and the facets apart, as before the fold (#269), and
// returns a function that restores it.
func SetFoldOffForTest(off bool) func() {
	old := foldOff
	foldOff = off
	return func() { foldOff = old }
}

// SetRuleSkipsForTest turns skipping ruled-out sealed files on or off
// (#305) and returns a function that restores it.
func SetRuleSkipsForTest(on bool) func() {
	old := ruleSkips
	ruleSkips = on
	return func() { ruleSkips = old }
}

// SetSealedOptimizersOffForTest turns the sealed reader's planner passes
// off (the default) or leaves them on as before #305.
func SetSealedOptimizersOffForTest(off bool) func() {
	old := sealedOptimizersOff
	sealedOptimizersOff = off
	return func() { sealedOptimizersOff = old }
}

// SetSealedDisabledOptimizersForTest replaces what the sealed reader
// sets disabled_optimizers to, to make the setting fail.
func SetSealedDisabledOptimizersForTest(v string) func() {
	old := sealedDisabledOptimizersValue
	sealedDisabledOptimizersValue = v
	return func() { sealedDisabledOptimizersValue = old }
}

// SetGrantedHookForTest runs fn in each sealed try once its grant is
// taken, before the segment's row is read again.
func SetGrantedHookForTest(fn func(id string)) func() {
	old := grantedHook
	grantedHook = func(s catalog.Segment) { fn(s.ID) }
	return func() { grantedHook = old }
}

// SetFacetPositionsOffForTest makes a segment over facet_scan's bound
// run today's separate facet statements instead of facet_positions
// (#329), and returns a function that restores it.
func SetFacetPositionsOffForTest(off bool) func() {
	old := facetPositionsOff
	facetPositionsOff = off
	return func() { facetPositionsOff = old }
}

// SetFoldPositionsOffForTest makes the fold, where it gives up, run the
// search's statement and the facets' path instead of fold_positions
// (#331), and returns a function that restores it.
func SetFoldPositionsOffForTest(off bool) func() {
	old := foldPositionsOff
	foldPositionsOff = off
	return func() { foldPositionsOff = old }
}

// MatchOverForTest is how many match-cache entries are "over" marks
// (#331).
func (e *Executor) MatchOverForTest() int {
	c := e.matchCache()
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, en := range c.entries {
		if en.over {
			n++
		}
	}
	return n
}

// SetSegmentsForHookForTest sets the function segmentsFor runs between
// its catalog read and each active segment's lease (#209), and returns a
// function that removes it.
func SetSegmentsForHookForTest(fn func(id string)) func() {
	old := segmentsForHook
	segmentsForHook = fn
	return func() { segmentsForHook = old }
}

// TimeIDForTest is the time id of an event at ts from source whose
// sum is sum (TimeSum), naming no segment.
func TimeIDForTest(ts time.Time, source string, sum [rawSumBytes]byte) string {
	return eventID{kind: idTime, ts: ts.UnixMicro(), source: source, rawSum: sum}.encode()
}

// SplitFromForTest is what a sealed segment's footer says of its split
// rows' smallest message_at (Layout.splitFrom, #394), as a statement on
// the segment is compiled with.
func (e *Executor) SplitFromForTest(ctx context.Context, s catalog.Segment) (int64, bool, error) {
	f, err := e.footerOf(ctx, s)
	if err != nil {
		return 0, false, err
	}
	n, ok := f.layout.splitFrom()
	return n, ok, nil
}

// SetLineRangeOnRestForTest turns a range on raw that compares rest
// alone on or off (#394) and returns a function that restores it.
func SetLineRangeOnRestForTest(on bool) func() {
	old := lineRangeOnRest
	lineRangeOnRest = on
	return func() { lineRangeOnRest = old }
}

// SplitFromLayoutForTest is a version 2 layout of a file whose split
// rows start their message at from or later.
func SplitFromLayoutForTest(from int64) Layout {
	l := Layout(nil).WithSchema(SchemaV2)
	l[layoutSplitFromKey] = strconv.FormatInt(from, 10)
	return l
}

// OpenLayoutForTest is the layout of an open segment.
func OpenLayoutForTest() Layout { return openLayout }

// MaskedForTest is src with the columns that the conditions on raw of
// clauses read, for a test that puts each clause in its own statement
// text.
func MaskedForTest(src string, layout Layout, clauses ...Compiled) string {
	var all Compiled
	for _, c := range clauses {
		all.mask = joinMasks(all.mask, c.mask)
	}
	masked := layout.Masked(src, all)
	return masked
}

// MaskCondsForTest is the number of conditions on raw c leaves to its
// statement's source.
func MaskCondsForTest(c Compiled) int { return len(c.mask) }

// WhereForTest is the clause a request with filter runs on a segment
// with the given layout.
func WhereForTest(filter Node, layout Layout) (Compiled, error) {
	w, err := newSegmentWhere(filter, promote.Snapshot{}, nil, "")
	if err != nil {
		return Compiled{}, err
	}
	return w.forLayout(layout)
}

// SetPositionsMaxRowsForTest sets the most rows a file may have for
// the bitmap form of facet_positions and fold_positions, and returns a
// function that restores it.
func SetPositionsMaxRowsForTest(n int64) func() {
	old := positionsMaxRows
	positionsMaxRows = n
	return func() { positionsMaxRows = old }
}

// ClaimWholeLinesForTest makes the cached footer of sealed segment id
// say that the file holds whole lines only, as the footer of a file
// from elsewhere can of rows that are split, and WholeLinesClaimedForTest
// reports whether its footer says so now.
func (e *Executor) ClaimWholeLinesForTest(ctx context.Context, id string) error {
	seg, err := e.cat.GetSegment(ctx, id)
	if err != nil {
		return err
	}
	f, err := e.footerOf(ctx, seg)
	if err != nil {
		return err
	}
	nf := *f
	nf.wholeClaim, nf.wholeRefuted, nf.splitNone = true, false, true
	nf.layout = f.layout.withoutWhole()
	nf.layout[layoutWholeKey] = "1"
	nf.layout[layoutLineLimitKey] = strconv.FormatInt(nf.lineLimit(), 10)
	e.footers.keep(f.key, id, &nf)
	return nil
}

func (e *Executor) WholeLinesClaimedForTest(ctx context.Context, id string) (bool, error) {
	seg, err := e.cat.GetSegment(ctx, id)
	if err != nil {
		return false, err
	}
	f, err := e.footerOf(ctx, seg)
	if err != nil {
		return false, err
	}
	return f.layout.wholeClaimed(), nil
}

// LineMaxForTest is the longest line that a segment's line_bytes
// statistics give, 0 when they give none (#394).
func (e *Executor) LineMaxForTest(ctx context.Context, id string) (int64, error) {
	seg, err := e.cat.GetSegment(ctx, id)
	if err != nil {
		return 0, err
	}
	f, err := e.footerOf(ctx, seg)
	if err != nil {
		return 0, err
	}
	return f.lineMax, nil
}

// SizesForTest is the largest chunks of the body columns of the file at
// path, uncompressed and compressed, and each column's bytes a row, as
// its footer gives them (#394).
func SizesForTest(ctx context.Context, db *sql.DB, path string) (chunks map[string][2]int64, perRow map[string]int64, err error) {
	f, err := readFooter(ctx, db, path)
	if err != nil {
		return nil, nil, err
	}
	return f.chunks, f.perRow, nil
}

// RuledOutForTest is whether the statistics of a sealed segment's file
// rule it out for the leaf, and whether they have its field (#394).
func (e *Executor) RuledOutForTest(ctx context.Context, id string, filter Leaf) (out, has bool, err error) {
	seg, err := e.cat.GetSegment(ctx, id)
	if err != nil {
		return false, false, err
	}
	f, err := e.footerOf(ctx, seg)
	if err != nil {
		return false, false, err
	}
	c, err := CompileWith(filter, e.promoted.Snapshot(), f.layout)
	if err != nil {
		return false, false, err
	}
	_, has = f.stats.Columns[filter.Field]
	return c.RuledOut(f.stats), has, nil
}

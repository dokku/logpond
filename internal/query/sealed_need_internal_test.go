package query

import (
	"context"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Test 7 (#173): the need formula against every measured row. Footers
// are the measured chunk sizes (decimal MB, uncompressed / compressed);
// each row is a statement shape, the threads it ran on (at most the
// fixture's row groups) and the largest memory_limit it failed at. The
// grant of t threads, first + (t-1) × step as runSealed computes it,
// must be at least that limit. Pair rows (keys first) hold when the
// larger of the keys query's and the fetch's grant does. The full-row
// unfiltered (and attribute-only) rows are the formula's documented
// failures, the reason that form is not used; they are listed and not
// asserted.

type needFooter map[string][2]float64 // column -> {u, z} in decimal MB

func (nf needFooter) footer() *footer {
	f := &footer{chunks: map[string][2]int64{}}
	for c, v := range nf {
		if c == "groups" {
			f.rowGroups, f.rows = int(v[0]), int64(v[0]*v[1])
			continue
		}
		f.chunks[c] = [2]int64{int64(v[0] * 1e6), int64(v[1] * 1e6)}
	}
	return f
}

var needFooters = map[string]needFooter{
	// The phase 1 repro (3 row groups) and step 0 (a) (12 row groups),
	// same generator and row group sizes.
	"1kb-msg":    {colMessage: {3.4, 2.6}, colRaw: {4.2, 3.2}, colAttributes: {0.1, 0.05}},
	"8kb-msg":    {colMessage: {16.4, 12.3}, colRaw: {16.8, 12.6}, colAttributes: {0.1, 0.05}},
	"8kb-attrs":  {colMessage: {0.02, 0.01}, colRaw: {16.8, 12.6}, colAttributes: {16.4, 12.3}},
	"32kb-msg":   {colMessage: {66.7, 50.2}, colRaw: {67.1, 50.5}, colAttributes: {0.1, 0.05}},
	"32kb-attrs": {colMessage: {0.02, 0.01}, colRaw: {67.1, 50.5}, colAttributes: {66.7, 50.2}},
	// Part f's 1KB hour (879 row groups of 4,096 rows of word filler):
	// the same generator's footer, which gives the recorded 56MiB.
	"1kb-hour": {colMessage: {4.4, 1.5}, colRaw: {4.5, 1.5}, colAttributes: {0.2, 0.03}, "groups": {879, 4096}},
	// The review's 32KB probe on logpond-32kb-a: 12 row groups of 2,048
	// rows of random hex, the measurement fixture's 32KB hour (MiB
	// converted to decimal MB).
	"32kb-hour": {colMessage: {65.5, 34.5}, colRaw: {65.6, 34.5}, colAttributes: {0.1, 0.02}, "groups": {12, 2048}},
	// #269's need probe on logpond-32kb-a: the measurement fixtures (12
	// row groups of 2,048 rows of random hex), main a3f8676's sealed
	// layout. The footer printed MiB; raw's largest chunk is a little over
	// a power of two, as the formula's 272MiB, 463MiB and 127MiB a thread
	// before #269 show (MiB converted to decimal MB).
	"32kb-attrs-12rg": {colMessage: {0.02, 0.01}, colRaw: {67.3, 50.3}, colAttributes: {66.1, 49.3}, "groups": {12, 2048}},
	"32kb-msg-12rg":   {colMessage: {66.1, 49.3}, colRaw: {67.3, 50.3}, colAttributes: {0.1, 0.02}, "groups": {12, 2048}},
	"8kb-msg-12rg":    {colMessage: {15.7, 11.5}, colRaw: {17.1, 12.6}, colAttributes: {0.1, 0.02}, "groups": {12, 2048}},
}

type needShape struct {
	reads, step readSet
	agg, json   bool // aggregation floor; floor only when it reads JSON
	threadCap   int
}

var (
	termFilter = readSet{colMessage: readFilter, colRaw: readFilter}
	attrJSON   = readSet{colAttributes: readJSON}
	needShapes = map[string]needShape{
		"search_term":  {reads: readSet{}.union(termFilter).union(fetchReads()), step: readSet{}.union(termFilter).add(colAttributes, readSelect)},
		"keys_term":    {reads: termFilter},
		"keys_all":     {reads: readSet{}},
		"keys_attr":    {reads: attrJSON, json: true},
		"fetch":        {reads: fetchReads()},
		"facet_term":   {reads: termFilter, agg: true},
		"facet_attr":   {reads: attrJSON, agg: true},
		"histogram":    {reads: termFilter, agg: true},
		"count_term":   {reads: termFilter, agg: true, threadCap: 1},
		"sampler":      {reads: attrJSON, json: true, threadCap: 1},
		"fullrow_all":  {reads: fetchReads()},
		"fullrow_attr": {reads: fetchReads().union(attrJSON), step: attrJSON.union(readSet{colAttributes: readSelect})},
	}
)

const testFloor = 64_000_000

// grantFor is runSealed's grant for shape on f at t threads, without a
// pool to clamp it.
func grantFor(f *footer, s needShape, t int) int64 {
	return grantForWith((*footer).need, f, s, t)
}

func grantForWith(need func(*footer, readSet) int64, f *footer, s needShape, t int) int64 {
	n := need(f, s.reads)
	first, step := n, n
	if s.step != nil {
		step = min(n, need(f, s.step))
		first = (n + step) / 2
	}
	if s.agg || (s.json && s.reads.readsJSON()) {
		first = max(testFloor, n)
	}
	if s.threadCap > 0 {
		t = min(t, s.threadCap)
	}
	return grantBytes(max(first, n), first, step, t)
}

func TestSealedReadNeed(t *testing.T) {
	const mb = 1_000_000
	rows := []struct {
		label, shape   string
		forms          []string // one statement, or a keys-first pair
		threads        int
		largestFailing int64 // decimal bytes; 0: never failed
		documented     bool  // a known failure of the formula, not asserted
	}{
		// Phase 1 repro, 3 row groups: one thread and four (three used).
		{"repro 1kb term", "1kb-msg", []string{"search_term"}, 1, 0, false},
		{"repro 1kb term", "1kb-msg", []string{"search_term"}, 3, 64 * mb, false},
		{"repro 1kb term keys first", "1kb-msg", []string{"keys_term", "fetch"}, 3, 64 * mb, false},
		{"repro 1kb facet", "1kb-msg", []string{"facet_term"}, 3, 64 * mb, false},
		{"repro 1kb histogram", "1kb-msg", []string{"histogram"}, 3, 64 * mb, false},
		{"repro 1kb unfiltered", "1kb-msg", []string{"fullrow_all"}, 3, 64 * mb, false},
		{"repro 8kb-msg term", "8kb-msg", []string{"search_term"}, 1, 64 * mb, false},
		{"repro 8kb-msg term", "8kb-msg", []string{"search_term"}, 3, 128 * mb, false},
		{"repro 8kb-msg term keys first", "8kb-msg", []string{"keys_term", "fetch"}, 3, 128 * mb, false},
		{"repro 8kb-msg unfiltered", "8kb-msg", []string{"fullrow_all"}, 1, 128 * mb, false},
		{"repro 8kb-msg unfiltered", "8kb-msg", []string{"fullrow_all"}, 3, 128 * mb, false},
		{"repro 8kb-msg facet", "8kb-msg", []string{"facet_term"}, 3, 128 * mb, false},
		{"repro 8kb-msg histogram", "8kb-msg", []string{"histogram"}, 3, 128 * mb, false},
		{"repro 8kb-msg count", "8kb-msg", []string{"count_term"}, 3, 64 * mb, false},
		{"repro 8kb-attrs term", "8kb-attrs", []string{"search_term"}, 3, 128 * mb, false},
		{"repro 8kb-attrs unfiltered", "8kb-attrs", []string{"fullrow_all"}, 3, 256 * mb, false},
		{"repro 8kb-attrs facet_attr", "8kb-attrs", []string{"facet_attr"}, 1, 128 * mb, false},
		{"repro 8kb-attrs facet_attr", "8kb-attrs", []string{"facet_attr"}, 3, 256 * mb, false},
		{"repro 8kb-attrs sampler", "8kb-attrs", []string{"sampler"}, 1, 64 * mb, false},
		{"repro 32kb-msg term", "32kb-msg", []string{"search_term"}, 1, 256 * mb, false},
		{"repro 32kb-msg term", "32kb-msg", []string{"search_term"}, 3, 512 * mb, false},
		{"repro 32kb-msg unfiltered", "32kb-msg", []string{"fullrow_all"}, 1, 512 * mb, false},
		{"repro 32kb-msg unfiltered", "32kb-msg", []string{"fullrow_all"}, 3, 512 * mb, false},
		{"repro 32kb-msg facet", "32kb-msg", []string{"facet_term"}, 3, 512 * mb, false},
		{"repro 32kb-msg histogram", "32kb-msg", []string{"histogram"}, 3, 512 * mb, false},
		{"repro 32kb-msg count", "32kb-msg", []string{"count_term"}, 3, 256 * mb, false},
		{"repro 32kb-attrs term", "32kb-attrs", []string{"search_term"}, 3, 512 * mb, false},
		{"repro 32kb-attrs unfiltered", "32kb-attrs", []string{"fullrow_all"}, 3, 1000 * mb, false},
		{"repro 32kb-attrs facet_attr", "32kb-attrs", []string{"facet_attr"}, 1, 512 * mb, false},
		{"repro 32kb-attrs facet_attr", "32kb-attrs", []string{"facet_attr"}, 3, 1000 * mb, false},
		{"repro 32kb-attrs sampler", "32kb-attrs", []string{"sampler"}, 1, 256 * mb, false},
		// Step 0 (a), 12 row groups, one thread and four.
		{"step0a 8kb-msg unfiltered keys first", "8kb-msg", []string{"keys_all", "fetch"}, 4, 128 * mb, false},
		{"step0a 32kb-msg unfiltered keys first", "32kb-msg", []string{"keys_all", "fetch"}, 4, 256 * mb, false},
		{"step0a 32kb-attrs unfiltered keys first", "32kb-attrs", []string{"keys_all", "fetch"}, 4, 256 * mb, false},
		{"step0a 8kb-msg term", "8kb-msg", []string{"search_term"}, 1, 128 * mb, false},
		{"step0a 8kb-msg term", "8kb-msg", []string{"search_term"}, 4, 256 * mb, false},
		{"step0a 32kb-msg term", "32kb-msg", []string{"search_term"}, 1, 256 * mb, false},
		{"step0a 32kb-msg term", "32kb-msg", []string{"search_term"}, 4, 1000 * mb, false},
		{"step0a 32kb-attrs term", "32kb-attrs", []string{"search_term"}, 4, 1000 * mb, false},
		{"step0a 8kb-msg unfiltered", "8kb-msg", []string{"fullrow_all"}, 1, 256 * mb, true},
		{"step0a 32kb-msg unfiltered", "32kb-msg", []string{"fullrow_all"}, 1, 1000 * mb, true},
		// Part f, the 1KB hour of 879 row groups.
		{"partf 1kb unfiltered", "1kb-hour", []string{"fullrow_all"}, 1, 64 * mb, true},
		{"partf 1kb unfiltered", "1kb-hour", []string{"fullrow_all"}, 4, 128 * mb, true},
		{"partf 1kb attribute-only", "1kb-hour", []string{"fullrow_attr"}, 4, 128 * mb, true},
		{"partf 1kb attribute-only keys first", "1kb-hour", []string{"keys_attr", "fetch"}, 4, 128 * mb, false},
		// The 32KB probe: one thread ran out at 320MiB, two at 640MiB.
		{"probe32 histogram", "32kb-hour", []string{"histogram"}, 1, 320 << 20, false},
		{"probe32 histogram", "32kb-hour", []string{"histogram"}, 2, 640 << 20, false},
		{"probe32 facet", "32kb-hour", []string{"facet_term"}, 2, 640 << 20, false},
		{"probe32 term", "32kb-hour", []string{"search_term"}, 1, 320 << 20, false},
		{"probe32 term", "32kb-hour", []string{"search_term"}, 2, 640 << 20, false},
		// #269's need probe: the filter alone (the term's keys query), the
		// histogram and the count, at 8MiB steps for the filter and 32MiB
		// steps for the others; the largest limit that failed.
		{"probe269 32kb-attrs filter", "32kb-attrs-12rg", []string{"keys_term"}, 1, 320 << 20, false},
		{"probe269 32kb-attrs filter", "32kb-attrs-12rg", []string{"keys_term"}, 2, 640 << 20, false},
		{"probe269 32kb-attrs filter", "32kb-attrs-12rg", []string{"keys_term"}, 3, 960 << 20, false},
		{"probe269 32kb-attrs histogram", "32kb-attrs-12rg", []string{"histogram"}, 1, 320 << 20, false},
		{"probe269 32kb-attrs histogram", "32kb-attrs-12rg", []string{"histogram"}, 2, 640 << 20, false},
		{"probe269 32kb-attrs histogram", "32kb-attrs-12rg", []string{"histogram"}, 3, 960 << 20, false},
		{"probe269 32kb-attrs count", "32kb-attrs-12rg", []string{"count_term"}, 1, 320 << 20, false},
		{"probe269 32kb-msg filter", "32kb-msg-12rg", []string{"keys_term"}, 1, 448 << 20, false},
		{"probe269 32kb-msg filter", "32kb-msg-12rg", []string{"keys_term"}, 2, 896 << 20, false},
		{"probe269 32kb-msg filter", "32kb-msg-12rg", []string{"keys_term"}, 3, 1344 << 20, false},
		{"probe269 32kb-msg histogram", "32kb-msg-12rg", []string{"histogram"}, 1, 448 << 20, false},
		{"probe269 32kb-msg histogram", "32kb-msg-12rg", []string{"histogram"}, 2, 896 << 20, false},
		{"probe269 8kb-msg filter", "8kb-msg-12rg", []string{"keys_term"}, 2, 224 << 20, false},
	}
	for _, r := range rows {
		f := needFooters[r.shape].footer()
		var got int64
		for _, form := range r.forms {
			got = max(got, grantFor(f, needShapes[form], r.threads))
		}
		ok := got > r.largestFailing
		if r.documented {
			if ok {
				t.Logf("%s on %d threads: formula %dMiB now covers the failure at %dMB", r.label, r.threads, got>>20, r.largestFailing/mb)
			}
			continue
		}
		if !ok {
			t.Errorf("%s (%s) on %d threads: grant %dMiB under the largest failing limit %dMB", r.label, strings.Join(r.forms, "+"), r.threads, got>>20, r.largestFailing/mb)
		}
	}
	// The 1KB figures the plan quotes.
	f := needFooters["1kb-hour"].footer()
	if n := f.need(fetchReads()) >> 20; n < 54 || n > 58 {
		t.Errorf("1KB hour fetch need %dMiB, want about 56", n)
	}
	// A full-row search alone on one thread is granted its whole need
	// (#173 review round 2): halfway is only the base for two threads.
	for name, nf := range needFooters {
		f := nf.footer()
		if n, g := f.need(needShapes["search_term"].reads), grantFor(f, needShapes["search_term"], 1); g < n {
			t.Errorf("%s: one-thread full-row grant %d under its need %d", name, g, n)
		}
	}
	// The 1KB pool still gives an aggregation and a full-row search two
	// threads.
	const pool1KB = 109_000_000
	for _, form := range []string{"histogram", "search_term"} {
		if g := grantFor(f, needShapes[form], 2); g > pool1KB {
			t.Errorf("1KB hour %s on 2 threads: %dMiB, over the 1KB pool", form, g>>20)
		}
	}
}

// Test 8 (#173): a promoted-attribute filter reads attributes as JSON on
// a segment sealed before the promotion and nothing on one with the
// column, so the two segments of one range get different needs.
func TestSealedReadSet_MixedLayouts(t *testing.T) {
	promoted := promote.NewSnapshot([]promote.Field{{Name: "attributes.status", Type: promote.TypeNumber}})
	filter := Leaf{Field: "attributes.status", Op: OpEq, Value: int64(500)}
	w, err := newSegmentWhere(filter, promoted, nil)
	if err != nil {
		t.Fatal(err)
	}
	f := needFooters["8kb-attrs"].footer()
	old := w.reads(Layout{})
	col := w.reads(Layout{"attributes.status": promote.TypeNumber.SQLType()})
	if old[colAttributes] != readJSON || len(col) != 0 {
		t.Fatalf("reads: old layout %v, promoted layout %v", old, col)
	}
	if f.need(old) <= f.need(col) || f.need(col) != needBase {
		t.Errorf("needs: old layout %d, promoted layout %d", f.need(old), f.need(col))
	}
	// The keys query takes the floor only where it runs JSON.
	if !old.readsJSON() || col.readsJSON() {
		t.Error("readsJSON")
	}
}

// Test 20 (#173): phase B's candidate list is joined, not filtered: the
// plan has a hash join, and no FILTER carries the list.
func TestFacetCandidates_HashJoin(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "256MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	if _, err := db.ExecContext(ctx, `CREATE TABLE ev AS SELECT 'h-' || (i % 5000) AS host, '{}' AS attributes FROM range(100000) r(i)`); err != nil {
		t.Fatal(err)
	}
	w, err := newSegmentWhere(nil, promote.Snapshot{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	e := &Executor{}
	j := &facetJob{spec: FacetSpec{Name: "host", Field: "host"}, cands: []string{"h-1", "h-2"}}
	q := e.candidateQuery(j, promote.Snapshot{}, w)
	sqlText, args, err := q.build("ev", nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(ctx, "EXPLAIN "+sqlText, args...)
	if err != nil {
		t.Fatalf("EXPLAIN with a bound list: %v", err)
	}
	var plan strings.Builder
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(v)
	}
	rows.Close()
	p := plan.String()
	if !strings.Contains(p, "HASH_JOIN") {
		t.Errorf("no hash join in the plan:\n%s", p)
	}
	// The statement has no other condition, so any FILTER would be the
	// list's.
	if strings.Contains(p, "FILTER") {
		t.Errorf("a FILTER carries the candidate list:\n%s", p)
	}
}

// needBefore269 is the need before #269: one vector of each column read
// only as a filter, in place of two of the widest.
func needBefore269(f *footer, r readSet) int64 {
	n := needBase
	for c, k := range r {
		ch := f.chunks[c]
		n += int64(k) * (pow2(ch[0]) + pow2(ch[1]))
		if k == readFilter {
			n += f.vectorBytes(ch[0])
		}
	}
	return n
}

// threadsIn is the thread count runSealed takes for shape s on f with an
// empty pool of limit L and maxThreads threads, 0 when n is over L.
func threadsIn(need func(*footer, readSet) int64, f *footer, s needShape, L int64, maxThreads int) int {
	n := need(f, s.reads)
	if n > L {
		return 0
	}
	first, step := n, n
	if s.step != nil {
		step = min(n, need(f, s.step))
		first = (n + step) / 2
	}
	if s.agg || (s.json && s.reads.readsJSON()) {
		first = min(L, max(testFloor, n))
	}
	t := maxThreads
	if s.threadCap > 0 {
		t = min(t, s.threadCap)
	}
	if f.rowGroups > 0 {
		t = min(t, f.rowGroups)
	}
	if step > 0 {
		t = min(t, 1+int((L-first)/step))
	}
	return max(t, 1)
}

// filterFails is the largest memory_limit a filter-only statement failed
// at on one thread, by footer, where a probe measured it.
var filterFails = map[string]int64{
	"32kb-hour":       320 << 20,
	"32kb-attrs-12rg": 320 << 20,
	"32kb-msg-12rg":   448 << 20,
}

// #269's need takes no thread from any statement form, on any measured
// footer, in the derived 1KB, 8KB and 32KB pools, on up to 4 threads.
// The one exception is a segment whose filter could not run in the
// whole pool: it used to fail at its grant and again at the whole pool,
// and is now skipped as too large before it reads (32KB attributes in
// the 8KB pool of 280MiB, where the filter ran out at 320MiB).
func TestSealedReadNeed_NoFewerThreads(t *testing.T) {
	for _, size := range []int64{1024, 8192, 32768} {
		L := limits.DeriveSealedReads(size)
		for name, nf := range needFooters {
			f := nf.footer()
			for form, s := range needShapes {
				for maxT := 1; maxT <= 4; maxT++ {
					before := threadsIn(needBefore269, f, s, L, maxT)
					after := threadsIn((*footer).need, f, s, L, maxT)
					if after == 0 && filterFails[name] >= L {
						continue
					}
					if after < before {
						t.Errorf("%dB pool %dMiB, %s %s, up to %d threads: %d threads, %d before #269", size, L>>20, name, form, maxT, after, before)
					} else if after > before && maxT == 4 {
						t.Logf("%dB pool %dMiB, %s %s: %d threads, %d before #269", size, L>>20, name, form, after, before)
					}
				}
			}
		}
	}
}

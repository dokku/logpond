package query

import (
	"context"
	"errors"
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
	// #359's files on logpond-32kb-a, from #322: a full 32KB hour at
	// 100/s sealed on one thread (t1: 174 row groups of up to 2,176
	// rows, one page a chunk), on two threads in slices of L_s / 16
	// (d2a: 352 groups of up to 1,072 rows), and a four-thread seal that
	// fell back to one thread (d4c: 129 groups of up to 3,098 rows). The
	// footers' largest chunks in bytes, as decimal MB.
	"32kb-t1":  {colMessage: {70.950907, 29.433789}, colRaw: {71.323016, 29.560574}, colAttributes: {0.149441, 0.021120}, "groups": {174, 2176}},
	"32kb-d2a": {colMessage: {34.953783, 14.487130}, colRaw: {35.137145, 14.551450}, colAttributes: {0.073666, 0.009892}, "groups": {352, 1072}},
	"32kb-d4c": {colMessage: {101.013699, 41.845411}, colRaw: {101.543540, 42.039829}, colAttributes: {0.212794, 0.030544}, "groups": {129, 3098}},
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

// testShape is runSealed's shape for s on f, from the production
// sealedShape, in a pool of limit L with up to maxThreads threads; peaks
// off gives the shape from before #359.
func testShape(f *footer, s needShape, L int64, maxThreads int, peaks bool) poolShape {
	defer func(old bool) { grantPeaks = old }(grantPeaks)
	grantPeaks = peaks
	e := &Executor{sealed: &sealedReads{opts: SealedReadOptions{Limit: L, Floor: testFloor, MaxThreads: maxThreads}}}
	st := sealedStmt{agg: s.agg, aggJSON: s.json, threadCap: s.threadCap, reads: func(Layout) readSet { return s.reads }}
	if s.step != nil {
		st.stepReads = func(Layout) readSet { return s.step }
	}
	return e.sealedShape(st, f, s.reads, f.need(s.reads), false)
}

// noPool is a limit no fixture reaches, for grants without a pool to
// clamp them.
const noPool = int64(1) << 50

// grantFor is runSealed's grant for shape on f at t threads (at most its
// thread cap), without a pool to clamp it.
func grantFor(f *footer, s needShape, t int) int64 {
	if s.threadCap > 0 {
		t = min(t, s.threadCap)
	}
	return testShape(f, s, noPool, t, true).bytes(t)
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
		// #359 on logpond-32kb-a: the largest memory_limit each ran out
		// at (with the footer, which these fixtures leave out).
		{"t359 one-thread hour count", "32kb-t1", []string{"count_term"}, 1, 554_196_704, false},
		{"t359 one-thread hour histogram", "32kb-t1", []string{"histogram"}, 2, 1_007_218_896, false},
		{"t359 L_s/16 hour count", "32kb-d2a", []string{"count_term"}, 1, 255_857_813, false},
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
	w, err := newSegmentWhere(filter, promoted, nil, "")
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
	w, err := newSegmentWhere(nil, promote.Snapshot{}, nil, "")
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
	if !strings.Contains(p, "─ Hash Join ─") {
		t.Errorf("no hash join in the plan:\n%s", p)
	}
	// The statement has no other condition, so any FILTER would be the
	// list's.
	if strings.Contains(p, "─ Filter ─") || strings.Contains(p, "Filters:") {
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

// #359: a filter statement's grant covers its row-group boundary peak,
// two pages of each filter column and one compressed buffer, on the
// files it was measured on, and changes nothing where the peak is not
// over the need.
func TestSealedReadPeak(t *testing.T) {
	const mib = int64(1) << 20
	L := limits.DeriveSealedReads(32768)
	t1 := needFooters["32kb-t1"].footer()
	d2a := needFooters["32kb-d2a"].footer()
	d4c := needFooters["32kb-d4c"].footer()
	// The fixtures give the needs the droplet logged.
	if n := t1.need(termFilter); n != 486_576_624 {
		t.Fatalf("t1 need %d, the droplet logged 486,576,624", n)
	}
	if n := d2a.need(termFilter); n != 254_823_666 {
		t.Fatalf("d2a need %d, the droplet logged 254,823,666", n)
	}
	for _, c := range []struct {
		name string
		f    *footer
		want int64
	}{{"t1", t1, 560 * mib}, {"d2a", d2a, 288 * mib}, {"d4c", d4c, 592 * mib}} {
		if p := c.f.peak(termFilter); p != c.want {
			t.Errorf("%s filter peak %dMiB, want %dMiB", c.name, p/mib, c.want/mib)
		}
	}
	// Selects and JSON keep need's terms: no peak.
	for name, nf := range needFooters {
		f := nf.footer()
		for _, form := range []string{"fetch", "fullrow_all", "search_term", "facet_attr", "keys_all"} {
			if p := f.peak(needShapes[form].reads); p != 0 {
				t.Errorf("%s %s: peak %d, want none", name, form, p)
			}
		}
	}
	shape := func(f *footer, form string, peaks bool) poolShape {
		return testShape(f, needShapes[form], L, 4, peaks)
	}
	// t1: the count on one thread at its peak; the histogram still on
	// two threads, at the peak and the second thread's need less the
	// base.
	if s := shape(t1, "count_term", true); s.threads != 1 || s.bytes(1) != 587_202_560 {
		t.Errorf("t1 count: %d threads, %d bytes; want 1 at 587,202,560", s.threads, s.bytes(1))
	}
	if s := shape(t1, "histogram", true); s.threads != 2 || s.bytes(2) != 1_057_001_968 {
		t.Errorf("t1 histogram: %d threads, %d bytes; want 2 at 1,057,001,968", s.threads, s.bytes(s.threads))
	}
	// d2a: the count at its peak, the aggregations on today's 4 threads
	// and bytes.
	if s := shape(d2a, "count_term", true); s.bytes(1) != 301_989_888 {
		t.Errorf("d2a count: %d bytes, want 301,989,888", s.bytes(1))
	}
	for _, form := range []string{"histogram", "facet_term", "keys_term"} {
		before, after := shape(d2a, form, false), shape(d2a, form, true)
		if after.threads != 4 || after.bytes(4) != before.bytes(4) {
			t.Errorf("d2a %s: %d threads at %d, before #359 %d at %d", form, after.threads, after.bytes(after.threads), before.threads, before.bytes(before.threads))
		}
	}
	// d4c: one thread at its peak.
	if s := shape(d4c, "histogram", true); s.threads != 1 || s.bytes(1) != 592*mib {
		t.Errorf("d4c histogram: %d threads, %dMiB; want 1 at 592MiB", s.threads, s.bytes(1)/mib)
	}
	// Full-row searches keep their grants and threads (review B1).
	for _, name := range []string{"32kb-msg-12rg", "8kb-msg-12rg", "1kb-hour"} {
		f := needFooters[name].footer()
		for _, size := range []int64{1024, 8192, 32768} {
			Lp := limits.DeriveSealedReads(size)
			before := testShape(f, needShapes["search_term"], Lp, 4, false)
			after := testShape(f, needShapes["search_term"], Lp, 4, true)
			if before != after {
				t.Errorf("%s search_term in the %dMiB pool: %+v, before #359 %+v", name, Lp>>20, after, before)
			}
		}
	}
	// The 1KB hour's count keeps the 64MB floor, which covers its 50MiB
	// peak (review R2-1).
	L1 := limits.DeriveSealedReads(1024)
	k1 := needFooters["1kb-hour"].footer()
	if before, after := testShape(k1, needShapes["count_term"], L1, 4, false), testShape(k1, needShapes["count_term"], L1, 4, true); after.bytes(1) != before.bytes(1) || after.bytes(1) != testFloor {
		t.Errorf("1KB hour count: %d bytes, before #359 %d", after.bytes(1), before.bytes(1))
	}
	// A pool between the need and the peak clamps the count's first try
	// to the whole pool.
	Lc := int64(500 * mib)
	if s := testShape(t1, needShapes["count_term"], Lc, 4, true); s.bytes(1) != Lc {
		t.Errorf("t1 count in a 500MiB pool: %d bytes, want the pool", s.bytes(1))
	}
}

// #359's peak takes no thread from any statement form, on any measured
// footer, in the derived 1KB, 8KB and 32KB pools, on up to 4 threads,
// against the production shape without it.
func TestSealedReadPeak_NoFewerThreads(t *testing.T) {
	for _, size := range []int64{1024, 8192, 32768} {
		L := limits.DeriveSealedReads(size)
		for name, nf := range needFooters {
			f := nf.footer()
			for form, s := range needShapes {
				if f.need(s.reads) > L {
					continue
				}
				for maxT := 1; maxT <= 4; maxT++ {
					before := testShape(f, s, L, maxT, false)
					after := testShape(f, s, L, maxT, true)
					if after.threads < before.threads {
						t.Errorf("%dB pool %dMiB, %s %s, up to %d threads: %d threads, %d before #359", size, L>>20, name, form, maxT, after.threads, before.threads)
					}
					if after.bytes(after.threads) > L {
						t.Errorf("%dB pool, %s %s: %d threads need %d, over the pool", size, name, form, after.threads, after.bytes(after.threads))
					}
				}
			}
		}
	}
}

// #359 review: the vector room on a one-thread whole-pool read. On t1
// and d4c, whose row groups have at most 2,048 rows, a vector is a whole
// chunk, more than the gap between the need and the peak, so a first
// try clamped to a pool in that gap runs at the whole pool. On a footer
// of 8,192-row groups the vectors are a quarter of a chunk and the room
// applies.
func TestSealedReadVectorRoom(t *testing.T) {
	const mib = int64(1) << 20
	big := needFooter{colMessage: {40, 4}, colRaw: {40, 4}, colAttributes: {0.1, 0.01}, "groups": {12, 8192}}.footer()
	for _, c := range []struct {
		name string
		f    *footer
		room bool
	}{{"32kb-t1", needFooters["32kb-t1"].footer(), false}, {"32kb-d4c", needFooters["32kb-d4c"].footer(), false}, {"8192-row groups", big, true}} {
		n, p := c.f.need(termFilter), c.f.peak(termFilter)
		if p <= n {
			t.Fatalf("%s: peak %d not over need %d", c.name, p, n)
		}
		// A pool halfway between the need and the peak clamps the
		// count's first try to it.
		L := (n + p) / 2
		s := testShape(c.f, needShapes["count_term"], L, 4, true)
		if s.threads != 1 || s.bytes(1) != L {
			t.Fatalf("%s in a %dMiB pool: %d threads at %d, want one at the pool", c.name, L/mib, s.threads, s.bytes(1))
		}
		got := c.f.vectorRoom(L, termFilter, n)
		switch {
		case c.room && (got != L-c.f.vectors(termFilter) || got <= n):
			t.Errorf("%s: memory_limit %d, want the pool less the vectors (%d), over the need %d", c.name, got, L-c.f.vectors(termFilter), n)
		case !c.room && got != L:
			t.Errorf("%s: memory_limit %d, want the pool %d (vectors %dMiB over the gap %dMiB)", c.name, got, L, c.f.vectors(termFilter)/mib, (L-n)/mib)
		}
	}
}

// #359 review: both out-of-memory warnings keep only the first line of
// DuckDB's error, without its list of possible solutions.
func TestOOMLine(t *testing.T) {
	err := errors.New("Out of Memory Error: failed to allocate data of size 32.0 MiB (448.2 MiB/464.5 MiB used)\n\nPossible solutions:\n* Reducing the number of threads (SET threads=X)")
	if got, want := oomLine(err), "Out of Memory Error: failed to allocate data of size 32.0 MiB (448.2 MiB/464.5 MiB used)"; got != want {
		t.Errorf("oomLine: %q, want %q", got, want)
	}
	if got := oomLine(errors.New("one line")); got != "one line" {
		t.Errorf("oomLine of one line: %q", got)
	}
}

package query_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
)

// #394: a filter on raw takes the memory its statement was sized for.
// Every condition on raw is answered by one function, which reads the
// message and the rest where DuckDB holds them and builds one line at a
// time, in a buffer of the longest line's length (line_mask.go). What
// the need counts for it is that buffer and the function's result, and
// nothing for copies of the columns.
//
// That rests on how DuckDB hands a function its arguments, which it
// does not promise: given a vector that is a dictionary or a selection
// of another, it copies every text of the vector first, a vector of
// 2,048 messages of 64KB being 128MB, for each call. It does so when
// the call is in a filter behind another condition, when an argument is
// a bare column, and when statistics_propagation removes the coalesce
// around one. These tests fail when it starts to, on the shapes that
// showed it: a DuckDB upgrade has to pass them, and a change to
// maskSource or to the sealed sessions' settings too.
//
// What counts is the process's memory, since DuckDB keeps such copies
// outside memory_limit, so each count runs in a process of its own, on
// files the test wrote before, and the test reads that process's peak.

// rawMemoryShape394 is an hour to measure.
type rawMemoryShape394 struct {
	name string
	// events makes the hour's events; text is about the bytes of their
	// lines.
	events func(t *testing.T) []ingest.Event
	text   int64
	// stores is where the hour is measured: "open", "sealed".
	stores []string
	// over is the most a count with a filter on raw may take over a
	// count without one.
	over int64
	// pools is the sealed pools to count the sealed hour under, 0 for
	// none; refused says the hour may be refused under that pool, as
	// too large, in place of an answer.
	pools   []int64
	refused map[int64]bool
	// other is the condition of rawMemoryOther394 that tells the
	// shape's rows apart, if one does.
	other string
}

// rawMemoryPool394 is the pool a server gives sealed reads by default.
var rawMemoryPool394 = limits.DeriveSealedReads(1024)

func rawMemoryShapes394() []rawMemoryShape394 {
	const big = 64 << 10
	words := func(seed, n int) string {
		var sb strings.Builder
		for i := 0; sb.Len() < n; i++ {
			fmt.Fprintf(&sb, "word%d-%d ", seed, i)
		}
		return sb.String()[:n]
	}
	line := func(i int, message, pad string) string {
		return fmt.Sprintf(`{"n":%d,"service":"api","host":"h1","message":%s,"pad":%q,"tail":"panic"}`, i, ingest.AppendCanonicalString(nil, message), pad)
	}
	// Not in the canonical encoding, so the line is stored whole.
	whole := func(i int, message string) string {
		enc := string(ingest.AppendCanonicalString(nil, message))
		return fmt.Sprintf(`{"n":%d,"service":"api","host":"h1","message":%s,"pad":"","tail":"panic"}`, i, strings.Replace(enc, " ", `\u0020`, 1))
	}
	make394 := func(n int, each func(i int) (string, bool)) func(t *testing.T) []ingest.Event {
		return func(t *testing.T) []ingest.Event {
			t.Helper()
			ex := ingest.NewExtractor(split394Source)
			evs := make([]ingest.Event, 0, n)
			for i := range n {
				l, split := each(i)
				ev, err := ex.Extract([]byte(l))
				if err != nil || ev.IsSplit() != split || ev.RawLine() != l {
					t.Fatalf("event %d: split %v: %v", i, ev.IsSplit(), err)
				}
				ev.Timestamp = time.Date(2026, 5, 12, 13, 10, 0, i*int(time.Microsecond)*100, time.UTC)
				evs = append(evs, ev)
			}
			return evs
		}
	}
	const unit = "\x1b[31merror\x1b[0m said \"no\" at C:\\tmp\n\tand went on with the next request "
	escaped := func(size int) string { return strings.Repeat(unit, size/len(unit)) }
	// One copy of a vector of these rows is 128MB or more, and a count
	// takes far less than half of that.
	const rows, copyOf = 2560, int64(2048 * big)
	same := words(1, big)
	return []rawMemoryShape394{
		// A few long lines, and a vector of shorter ones, with what the
		// encoding escapes all through the message: eight copies of the
		// lines and room for what a busy machine adds. The first version
		// of #394 took more than thirty.
		{name: "long", events: make394(4, func(i int) (string, bool) { return line(i, escaped(4<<20), ""), true }), text: 4 * 4 << 20,
			stores: []string{"open", "sealed"}, over: 8*4*4<<20 + 64<<20, pools: []int64{0}},
		{name: "vector", events: make394(2048, func(i int) (string, bool) { return line(i, escaped(8<<10), ""), true }), text: 2048 * 8 << 10,
			stores: []string{"open", "sealed"}, over: 8*2048*8<<10 + 64<<20, pools: []int64{0}, other: "n"},
		// One message in every row: the column is a dictionary.
		{name: "same message", events: make394(rows, func(i int) (string, bool) { return line(i, same, ""), true }), text: rows * big,
			stores: []string{"sealed"}, over: copyOf / 2, pools: []int64{rawMemoryPool394}, other: "n"},
		// A message of its own in each row, and the same rest in all.
		{name: "same rest", events: make394(rows, func(i int) (string, bool) { return line(0, fmt.Sprintf("m%d row", i), same), true }), text: rows * big,
			stores: []string{"sealed"}, over: copyOf / 2, pools: []int64{rawMemoryPool394}, other: "message"},
		// Split rows and whole lines by turns, so that each kind is a
		// selection of a vector.
		{name: "mixed", events: make394(rows, func(i int) (string, bool) {
			if i%2 == 1 {
				return whole(0, same), false
			}
			return line(0, same, ""), true
		}), text: rows * big, stores: []string{"sealed"}, over: copyOf / 2, pools: []int64{rawMemoryPool394}},
		// One long line in an hour of small messages that repeat: the
		// hour is answered at the default pool, as on main.
		{name: "one long line", events: make394(8000, func(i int) (string, bool) {
			if i == 4000 {
				return line(i, words(2, big), ""), true
			}
			return line(i%50, fmt.Sprintf("request %d done", i%7), ""), true
		}), text: 8000 * 100, stores: []string{"sealed"}, over: 48 << 20, pools: []int64{rawMemoryPool394}},
		// A control character is a byte stored and six in the line: two
		// rows of 5MB are two lines of 30MB. The buffer is one line, made
		// once, and the need counts it: under the default pool the hour
		// may be refused, and under a larger one it is answered within
		// two lines of memory and the columns', where a buffer that grew
		// by doubling took over 100MB.
		{name: "control characters", events: make394(2, func(i int) (string, bool) { return line(i, strings.Repeat("\x01", 5<<20), ""), true }), text: 2 * 30 << 20,
			stores: []string{"sealed"}, over: 96 << 20, pools: []int64{rawMemoryPool394, 1 << 30}, refused: map[int64]bool{rawMemoryPool394: true}},
	}
}

// rawMemoryOther394 are conditions that read no line, keep some rows of
// a vector and drop the others between them: by n where the rows differ
// in it, and by the message where they differ in that. DuckDB runs the
// first above the function and the second below it.
var rawMemoryOther394 = map[string]query.Node{
	"n":       query.Leaf{Field: "attributes.n", Op: query.OpContains, Value: "7", CaseSensitive: true},
	"message": query.Leaf{Field: "message", Op: query.OpContains, Value: "7 row", CaseSensitive: true},
}

// rawMemoryBehind394 is a filter on raw behind such a condition: a call
// that DuckDB moved into the filter would be given that selection of
// the vector, and copy it. Every row the condition keeps meets it.
func rawMemoryBehind394(other string) query.Node {
	return query.Group{Op: query.OpAnd, Children: []query.Node{
		rawMemoryOther394[other],
		query.Leaf{Field: "raw", Op: query.OpGte, Value: `{"n":0,"service":"api","host":"h1","message":"\u0000`},
		query.Leaf{Field: "raw", Op: query.OpContains, Value: `"tail":"panic"}`, CaseSensitive: true}}}
}

// rawMemoryFilters394 all make the function build every split row's
// line.
var rawMemoryFilters394 = map[string]query.Node{

	// In rest only across the message's place, so in no line.
	"contains": query.Leaf{Field: "raw", Op: query.OpContains, Value: ":,"},
	// The value ends inside the message, and sorts before every line.
	"range": query.Leaf{Field: "raw", Op: query.OpGte, Value: `{"n":0,"service":"api","host":"h1","message":"\u0000`},
	// Two other columns under an OR, and ten conditions on raw: before
	// the function, each condition copied the rows the OR kept.
	"or10": query.Group{Op: query.OpAnd, Children: append([]query.Node{
		query.Group{Op: query.OpOr, Children: []query.Node{
			query.Leaf{Field: "service", Op: query.OpEq, Value: "api", CaseSensitive: true},
			query.Leaf{Field: "host", Op: query.OpEq, Value: "h1", CaseSensitive: true}}},
	}, func() []query.Node {
		var out []query.Node
		for _, v := range []string{`"service":"api"`, `"host":"h`, `"n":`, `"tail":"p`, `"message":"`, `,"pad"`, `"service":"`, `:"api","host"`, `"tail":`, `panic"}`} {
			out = append(out, query.Leaf{Field: "raw", Op: query.OpContains, Value: v, CaseSensitive: true})
		}
		return out
	}()...)},
}

// TestRawLeaf394_MemoryChild is one measured process: it opens the data
// directory it is given and counts with the filter, or without one, and
// prints what it counted and whether the hour was refused as too large.
func TestRawLeaf394_MemoryChild(t *testing.T) {
	dir := os.Getenv("RAW394_DIR")
	if dir == "" {
		t.Skip("run by TestRawLeaf394_MemoryOfRawFilters")
	}
	ctx := context.Background()
	fx := newHourFixtureIn(t, dir, 0)
	fx.clock = time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	if os.Getenv("RAW394_OPEN") != "" {
		fx.clock = time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
		if _, err := fx.mgr.Recover(ctx); err != nil {
			t.Fatal(err)
		}
	}
	ex := query.NewExecutor(fx.cat, fx.mgr, nil)
	defer ex.Close()
	if pool, _ := strconv.ParseInt(os.Getenv("RAW394_POOL"), 10, 64); pool > 0 {
		if err := ex.SetSealedReads(query.SealedReadOptions{Limit: pool, EventSize: 1024, MaxThreads: 2, Floor: limits.SealedReadFloor, TempDir: dir + "/query-tmp"}); err != nil {
			t.Fatal(err)
		}
	}
	req := snapshotRange
	req.Filter = query.Leaf{Field: "service", Op: query.OpEq, Value: "api", CaseSensitive: true}
	if f, ok := rawMemoryFilters394[os.Getenv("RAW394_FILTER")]; ok {
		req.Filter = f
	}
	if kind, other, ok := strings.Cut(os.Getenv("RAW394_FILTER"), ":"); ok && kind == "other" {
		req.Filter = rawMemoryOther394[other]
	} else if ok {
		req.Filter = rawMemoryBehind394(other)
	}
	if os.Getenv("RAW394_FORM") == "page" {
		// A page's statements run on as many threads as the pool gives
		// them, two here, where a count has one.
		req.Limit = 2
		resp, err := ex.Run(ctx, req)
		if err != nil {
			t.Fatalf("a page: %v", err)
		}
		fmt.Printf("RAW394 counted %d refused %d\n", len(resp.Events), len(resp.TooLarge))
		return
	}
	// A count leaves out an hour it may not read, and notes it.
	ctx, skipped := query.WithUnavailable(ctx)
	n, _, _, _, err := ex.Count(ctx, req, 0)
	if err != nil {
		t.Fatalf("counting: %v", err)
	}
	fmt.Printf("RAW394 counted %d refused %d\n", n, len(skipped.TooLarge()))
}

func TestRawLeaf394_MemoryOfRawFilters(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a process a count")
	}
	ctx := context.Background()
	counted := regexp.MustCompile(`RAW394 counted (\d+) refused (\d+)`)
	// peak is the process's peak memory, what it counted, and whether
	// it refused the hour.
	peak := func(dir, form, filter string, open bool, pool int64) (int64, int, bool) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run", "^TestRawLeaf394_MemoryChild$", "-test.count=1")
		cmd.Env = append(os.Environ(), "RAW394_DIR="+dir, "RAW394_FILTER="+filter, "RAW394_POOL="+strconv.FormatInt(pool, 10), "RAW394_FORM="+form)
		if open {
			cmd.Env = append(cmd.Env, "RAW394_OPEN=1")
		}
		out, err := cmd.CombinedOutput()
		m := counted.FindSubmatch(out)
		if err != nil || m == nil {
			t.Fatalf("%s on %s: %v\n%s", filter, dir, err, out)
		}
		ru, ok := cmd.ProcessState.SysUsage().(*syscall.Rusage)
		if !ok {
			t.Skip("no resource usage on this system")
		}
		rss := int64(ru.Maxrss)
		if runtime.GOOS != "darwin" {
			rss <<= 10 // kilobytes, but for macOS
		}
		n, _ := strconv.Atoi(string(m[1]))
		return rss, n, string(m[2]) != "0"
	}
	mb := func(n int64) string { return strconv.FormatInt(n>>20, 10) + "MB" }
	for _, shape := range rawMemoryShapes394() {
		var rows int
		// The same events for each store: left open, or sealed.
		dirs := map[string]string{}
		for _, store := range shape.stores {
			dir := t.TempDir()
			dirs[store] = dir
			t.Run("write "+shape.name+" "+store, func(t *testing.T) {
				if store == "sealed" {
					// Only to write and seal the hour: the counts run
					// with the fixture's own limit.
					hourFixtureLimit = "1GB"
					defer func() { hourFixtureLimit = "128MB" }()
				}
				fx := newHourFixtureIn(t, dir, 0)
				evs := shape.events(t)
				rows = len(evs)
				for len(evs) > 0 {
					n := min(len(evs), 256)
					if err := fx.mgr.Flush(ctx, evs[:n]); err != nil {
						t.Fatal(err)
					}
					evs = evs[n:]
				}
				if store == "open" {
					return
				}
				split394Seal(t, fx, fx.mgr.SegmentID(time.Date(2026, 5, 12, 13, 10, 0, 0, time.UTC)))
			})
		}
		if t.Failed() {
			return
		}
		for _, store := range shape.stores {
			for _, pool := range shape.pools {
				for _, form := range []string{"count", "page"} {
					label := fmt.Sprintf("%s, %s, pool %s, %s", shape.name, store, mb(pool), form)
					all := rows
					if form == "page" {
						all = min(rows, 2)
					}
					base, n, refused := peak(dirs[store], form, "", store == "open", pool)
					if n != all || refused {
						t.Fatalf("%s: without the filter it gave %d of %d, refused %v", label, n, all, refused)
					}
					filters := slices.Collect(maps.Keys(rawMemoryFilters394))
					if shape.other != "" {
						filters = append(filters, "behind:"+shape.other)
					}
					for _, filter := range filters {
						with, n, refused := peak(dirs[store], form, filter, store == "open", pool)
						over := with - base
						t.Logf("%s, %s: %s over the same without the filter, for %s of lines; refused %v", label, filter, mb(over), mb(shape.text), refused)
						want := all
						switch {
						case filter == "contains":
							want = 0
						case shape.other != "" && filter == "behind:"+shape.other:
							// What the other condition keeps.
							_, want, _ = peak(dirs[store], form, "other:"+shape.other, store == "open", pool)
							if form == "count" && (want == 0 || want > rows/2) {
								t.Fatalf("%s: the other condition keeps %d of %d rows", label, want, rows)
							}
						}
						switch {
						case refused && !shape.refused[pool]:
							t.Errorf("%s, %s: the hour is refused as too large", label, filter)
						case !refused && n != want:
							t.Errorf("%s, %s: gave %d of %d", label, filter, n, want)
						}
						if over > shape.over {
							t.Errorf("%s, %s: %s of memory over the same without the filter, more than %s", label, filter, mb(over), mb(shape.over))
						}
					}
				}
			}
		}
	}
}

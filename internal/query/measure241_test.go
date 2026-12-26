//go:build measure241

package query_test

// The bounded count measurement harness (#241): Executor.Count on an
// open segment of random text, at each reader thread count up to the
// segment's cap, next to an unbounded count(*) of the same filter. It
// is behind the measure241 build tag, so `go test ./...` and CI skip
// it; check it compiles with `go vet -tags measure241 ./internal/query`.
// It uses only segments.Options and Executor.Count, so the same file
// measures main for the before numbers. Run by hand with:
//
//	go test -tags measure241 ./internal/query -run '^TestMeasure241$' -v -timeout 60m
//
// LP241_SHAPES picks the fixtures (default "2kb,1kb"). LP241_GATES=1
// checks the gates that hold only after #241: at the cap each scanning
// count within 15% (or 2ms) of count(*), and each thread count at
// least 10% faster than the one before on the LIMIT 10001 scans.
// Counts are always checked against min(count(*), guard).
//
// Each line it logs starts with M241; the thread count is set through
// the manager's MaxThreads (a SET threads would not hold: the pool
// applies the stored count to every new connection), and checked.

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// m241Late is in the last m241LateN events of a fixture only.
const (
	m241Late  = "late241"
	m241LateN = 15000
)

type m241Shape struct {
	name           string
	n              int
	msgLen, rawLen int
	size           int64
	threads        []int
}

var m241Shapes = map[string]m241Shape{
	"2kb": {"2kb", 200000, 1900, 2100, 2048, []int{1, 2, 3}},
	"1kb": {"1kb", 400000, 450, 500, 1024, []int{1, 2, 4, 7}},
}

var m241Now = time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)

func m241Manager(t *testing.T, dir string, cat *catalog.Catalog, sh m241Shape, threads int) *segments.Manager {
	t.Helper()
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return m241Now },
		EventSize: sh.size, MaxThreads: threads, RowGroupSize: limits.RowGroupRows(sh.size),
	})
	if err != nil {
		t.Fatal(err)
	}
	return mgr
}

// m241Fixture writes sh's events into dir: largeTerm in 1% of them,
// m241Late in the last m241LateN.
func m241Fixture(t *testing.T, dir string, cat *catalog.Catalog, sh m241Shape) {
	t.Helper()
	ctx := context.Background()
	mgr := m241Manager(t, dir, cat, sh, 16)
	defer func() { _ = mgr.Close() }()
	r := rand.New(rand.NewSource(1))
	for b := 0; b < sh.n; b += 500 {
		evs := pagingEvents(b, 500, "")
		for i := range evs {
			k := b + i
			msg := randomText(r, sh.msgLen)
			if k%100 == 0 {
				msg = msg[:sh.msgLen/2] + " " + largeTerm + " " + msg[sh.msgLen/2+11:]
			}
			if k >= sh.n-m241LateN {
				msg = msg[:20] + " " + m241Late + " " + msg[29:]
			}
			evs[i].Message = msg
			evs[i].Rest = randomText(r, sh.rawLen)
		}
		if err := mgr.Flush(ctx, evs); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMeasure241(t *testing.T) {
	ctx := context.Background()
	names := os.Getenv("LP241_SHAPES")
	if names == "" {
		names = "2kb,1kb"
	}
	gates := os.Getenv("LP241_GATES") == "1"
	for _, name := range strings.Split(names, ",") {
		sh, ok := m241Shapes[name]
		if !ok {
			t.Fatalf("unknown shape %q", name)
		}
		dir := t.TempDir()
		cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		m241Fixture(t, dir, cat, sh)
		t.Logf("M241 shape=%s fixture events=%d written in %s", sh.name, sh.n, time.Since(start).Round(time.Second))
		m241Shape1(t, dir, cat, sh, gates)
		_ = cat.Close()
	}
}

type m241Case struct {
	name   string
	search string
	guard  int
	scan   bool // reads most of the segment: gate 1 and 2 apply
}

var m241Cases = []m241Case{
	{"sparse-L10001", largeTerm, 10001, true},
	{"sparse-L500", largeTerm, 500, false},
	{"dense-L10001", "", 10001, false},
	{"late-L10001", m241Late, 10001, true},
	{"late-L500", m241Late, 500, false},
}

func m241Shape1(t *testing.T, dir string, cat *catalog.Catalog, sh m241Shape, gates bool) {
	ctx := context.Background()
	type cell struct{ ms, starMs float64 }
	prev := map[string]float64{}
	for _, threads := range sh.threads {
		opened := time.Now()
		mgr := m241Manager(t, dir, cat, sh, threads)
		if _, err := mgr.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		id := mgr.CurrentSegmentID()
		q := func(sqlText string, args ...any) int64 {
			rows, open, err := mgr.QueryActive(ctx, id, sqlText, args...)
			if err != nil || !open {
				t.Fatalf("%s: open=%v %v", sqlText, open, err)
			}
			defer rows.Close()
			var n int64
			if rows.Next() {
				if err := rows.Scan(&n); err != nil {
					t.Fatal(err)
				}
			}
			return n
		}
		if got := q(`SELECT current_setting('threads')`); got != int64(threads) {
			t.Fatalf("shape %s: the segment runs %d threads, want %d", sh.name, got, threads)
		}
		exec := query.NewExecutor(cat, mgr, nil)
		reqFor := func(c m241Case) query.Request {
			return query.Request{
				From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
				MaxTimeRange: 24 * time.Hour, Limit: 100, Search: c.search,
			}
		}
		star := func(c m241Case) int64 {
			if c.search == "" {
				return q(`SELECT count(*) FROM events WHERE "timestamp" >= ? AND "timestamp" <= ?`, reqFor(c).From, reqFor(c).To)
			}
			term := strings.ToLower(c.search)
			return q(`SELECT count(*) FROM events WHERE "timestamp" >= ? AND "timestamp" <= ? AND (contains(LOWER(message), ?) OR contains(LOWER(raw), ?))`, reqFor(c).From, reqFor(c).To, term, term)
		}
		// Warm-up: the first reads after the reopen replay the WAL and
		// load the files; they are not count time.
		for _, c := range m241Cases {
			star(c)
			if _, _, _, _, err := exec.Count(ctx, reqFor(c), c.guard); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("M241 shape=%s threads=%d reopen+warm-up %s", sh.name, threads, time.Since(opened).Round(time.Millisecond))
		for _, c := range m241Cases {
			var cnt cell
			var n, matches int64
			var exact bool
			best := func(f func()) float64 {
				b := time.Hour
				for i := 0; i < 5; i++ {
					st := time.Now()
					f()
					b = min(b, time.Since(st))
				}
				return float64(b.Microseconds()) / 1000
			}
			cnt.ms = best(func() {
				var err error
				n, exact, _, _, err = exec.Count(ctx, reqFor(c), c.guard)
				if err != nil {
					t.Fatal(err)
				}
			})
			cnt.starMs = best(func() { matches = star(c) })
			wantN, wantExact := matches, matches < int64(c.guard)
			if !wantExact {
				wantN = int64(c.guard) - 1
			}
			t.Logf("M241 shape=%s threads=%d case=%s count=%d exact=%v ms=%.1f countstar=%d countstar_ms=%.1f",
				sh.name, threads, c.name, n, exact, cnt.ms, matches, cnt.starMs)
			if n != wantN || exact != wantExact {
				t.Errorf("shape %s threads %d %s: count %d exact %v, want %d %v", sh.name, threads, c.name, n, exact, wantN, wantExact)
			}
			if gates && c.scan {
				if threads == sh.threads[len(sh.threads)-1] && cnt.ms > max(cnt.starMs*1.15, cnt.starMs+2) {
					t.Errorf("gate 1: shape %s %s at the cap took %.1fms, count(*) %.1fms", sh.name, c.name, cnt.ms, cnt.starMs)
				}
				if p, ok := prev[c.name]; ok && cnt.ms > p*0.9 {
					t.Errorf("gate 2: shape %s %s at %d threads took %.1fms, at fewer %.1fms", sh.name, c.name, threads, cnt.ms, p)
				}
				prev[c.name] = cnt.ms
			}
		}
		if err := mgr.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

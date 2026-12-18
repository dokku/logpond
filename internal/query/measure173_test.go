//go:build measure173

package query_test

// The sealed-read measurement harness (#173): each read path through the
// real Executor, one child process per path, peak RSS from the child's
// rusage, on generated fixtures. It is behind the measure173 build tag,
// so `go test ./...` and CI skip it; check it compiles with
// `go vet -tags measure173 ./internal/query`. See docs/soak-test.md
// ("Measuring sealed reads") for how to run it on a droplet with
// deploy/soak/measure173.sh. Run by hand with:
//
//	LP173_MEASURE=32kb|1kb LP173_DIR=<dir> go test -tags measure173 ./internal/query -run '^TestMeasure173$' -v -timeout 6h
//
// LP173_BUILD_ONLY=1 only writes the fixtures; LP173_UNBOUNDED=1 leaves
// the executor without a sealed-read pool, as before #173.
//
// LP173_TIER=quick leaves out the page loads over the full 1KB hour and
// two pages at once, and loads one page over a 1-in-10 sample of the
// hour (1h-sample) instead; LP173_TIER=full (the default) runs every case.
// LP173_BASELINE names main's result file: each case is stopped once it
// has run 1.2 times main's time for it (the 20% gate), and the run ends
// with a report against main in M173REPORT lines. LP173_BASELINE_LIVE=1
// reads that file again while another droplet's run of main writes it,
// and waits for it to end ("M173 done" or "M173 baseline end") before
// the report, or until it has gained no case for LP173_BASELINE_WAIT
// (30m). Cases main took under 5s are never stopped, and
// LP173_NO_EARLY_STOP=1 turns the stop off.
//
// The 32kb part also loads the API's and the Search view's page
// (page_api, page_ui: the fetch forms #142 added, against search_all's
// whole rows) and times the event fetch (event_fetch: GET
// /api/events/{id} for ids from a page). LP173_MEASURE=fixtures runs
// those four cases over fixture folders already built, given as
// LP173_FIXTURES=<name>=<dir>:<event size>,... (#142's M3 on #304's
// 7,143 and 14,286-row-group files).
//
// The run logs "M173 tier=... part=... fixtures=<print>" once its
// fixtures are ready and "M173 done" at its end.
//
// Fixtures are kept in LP173_DIR between runs. Each one's done file
// holds a fingerprint of the generator that wrote it (its code here,
// the internal/catalog and internal/storage/duckdb sources and the
// DuckDB version) and its shape (m173Stamp); a fixture with another
// fingerprint is written again. LP173_REGENERATE=1 writes every fixture
// again; LP173_REUSE=1 takes any finished fixture as it is and fails on
// a missing one, so that a tree whose generator differs measures the
// fixtures another tree wrote. Setting both is an error. A measured
// tree opens a fixture's catalog.db with its own catalog code, which
// applies that tree's migrations to the kept fixture.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	goparser "go/parser"
	"go/token"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

type m173Case struct {
	Dir, Shape, Path string
	Size             int64
	Pages            int
	// Hold keeps the child waiting this long after its start marker
	// before the read, for TestMeasure173Self's early stop check only.
	Hold time.Duration `json:",omitempty"`
}

func TestMeasure173(t *testing.T) {
	part := os.Getenv("LP173_MEASURE")
	if part == "" {
		t.Skip("set LP173_MEASURE")
	}
	root := os.Getenv("LP173_DIR")
	if root == "" {
		// The fixtures would land in the package folder, and stale ones
		// are removed: refuse rather than write there.
		t.Fatal("set LP173_DIR to the folder for the fixtures")
	}
	tier := os.Getenv("LP173_TIER")
	switch tier {
	case "":
		tier = "full"
	case "quick", "full":
	default:
		t.Fatalf("LP173_TIER must be quick or full, not %q", tier)
	}
	paths := []string{"search_term", "search_all", "search_attr", "facets_core", "facet_request_id", "histogram", "count", "export_ndjson", "export_csv", "sampler"}
	var fixtures []string
	var cases []m173Case
	switch part {
	case "32kb":
		// No page loads at 32KB, so both tiers run every case.
		shapes := []struct {
			name  string
			size  int
			attrs bool
		}{{"8kb-msg-12rg", 8192, false}, {"32kb-msg-12rg", 32768, false}, {"32kb-attrs-12rg", 32768, true}}
		for _, s := range shapes {
			dir := filepath.Join(root, "s0-"+s.name)
			s0Large(t, dir, s.size, 12*2048, s.attrs)
			fixtures = append(fixtures, dir)
		}
		for _, s := range shapes {
			for _, p := range append(append([]string{}, paths...), m142Paths[1:]...) {
				cases = append(cases, m173Case{Dir: filepath.Join(root, "s0-"+s.name), Shape: s.name, Path: p, Size: int64(s.size)})
			}
		}
	case "fixtures":
		// Folders built elsewhere: name=dir:size, comma-separated.
		for _, f := range strings.Split(os.Getenv("LP173_FIXTURES"), ",") {
			name, rest, ok1 := strings.Cut(f, "=")
			dir, size, ok2 := strings.Cut(rest, ":")
			n, err := strconv.Atoi(size)
			if !ok1 || !ok2 || err != nil {
				t.Fatalf("LP173_FIXTURES: %q is not name=dir:size", f)
			}
			// Not in the fingerprint: these folders have no done file.
			for _, p := range m142Paths {
				cases = append(cases, m173Case{Dir: dir, Shape: name, Path: p, Size: int64(n)})
			}
		}
	case "1kb":
		hour := filepath.Join(root, "s0-1kb-hour")
		day := filepath.Join(root, "s0-1kb-day")
		s0Small(t, hour, 1, 3_600_000)
		s0Small(t, day, 24, 60_000)
		fixtures = append(fixtures, hour, day)
		for _, p := range paths {
			cases = append(cases, m173Case{Dir: hour, Shape: "1kb-hour", Path: p, Size: 1024})
		}
		// The full tier loads pages over the full hour and two pages at
		// once; the quick tier loads one page at a time, over a sample of
		// the hour in place of the full hour.
		type pageShape struct{ name, dir string }
		shapes, counts := []pageShape{{"24h-demodata", day}, {"1h-full", hour}}, []int{1, 2}
		if tier == "quick" {
			sample := filepath.Join(root, "s0-1kb-hour-sample")
			s0Sample(t, sample, hour, 10)
			fixtures = append(fixtures, sample)
			shapes, counts = []pageShape{{"24h-demodata", day}, {"1h-sample", sample}}, []int{1}
		}
		for _, d := range shapes {
			for _, page := range []string{"page_term", "page_all", "page_attr"} {
				for _, n := range counts {
					cases = append(cases, m173Case{Dir: d.dir, Shape: d.name, Path: page, Size: 1024, Pages: n})
				}
			}
		}
	default:
		t.Fatalf("LP173_MEASURE must be 1kb, 32kb or fixtures, not %q", part)
	}
	t.Logf("M173 tier=%s part=%s fixtures=%s", tier, part, m173FixturesPrint(t, fixtures))
	if os.Getenv("LP173_BUILD_ONLY") != "" {
		return
	}
	base := m173OpenBaseline(os.Getenv("LP173_BASELINE"), os.Getenv("LP173_BASELINE_LIVE") != "")
	wait := 30 * time.Minute
	if v := os.Getenv("LP173_BASELINE_WAIT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("LP173_BASELINE_WAIT: %v", err)
		}
		wait = d
	}
	stopAt := base
	if os.Getenv("LP173_NO_EARLY_STOP") != "" {
		stopAt = nil
	}
	var lines []string
	for _, c := range cases {
		lines = append(lines, m173Child(t, c, stopAt))
	}
	t.Logf("M173 done")
	if base == nil {
		return
	}
	mine := m173Parse(fmt.Sprintf("M173 tier=%s part=%s fixtures=%s\n%s\nM173 done", tier, part, m173FixturesPrint(t, fixtures), strings.Join(lines, "\n")))
	for _, l := range strings.Split(m173Report(base.wait(wait), mine), "\n") {
		t.Logf("M173REPORT %s", l)
	}
}

// m173FixturesPrint is the fingerprint of a run's fixtures: a hash of
// their done files in order, so that two runs with the same print
// measured the same fixtures. measure173.sh keys stored baselines by it.
func m173FixturesPrint(t *testing.T, dirs []string) string {
	h := sha256.New()
	for _, d := range dirs {
		b, err := os.ReadFile(filepath.Join(d, "done"))
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(h, "%s %s\n", filepath.Base(d), b)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// m173Child runs one case in a child process and logs its M173 line,
// which it returns. With a baseline it stops the child once it has run
// 1.2 times main's time for the case, a gate failure either way.
func m173Child(t *testing.T, c m173Case, base *m173Baseline) string {
	b, _ := json.Marshal(c)
	cmd := exec.Command(os.Args[0], "-test.run=^TestMeasure173Child$", "-test.v", "-test.timeout=2h")
	cmd.Env = append(os.Environ(), "LP173_MCHILD="+string(b), "LP173_MEASURE=")
	var outBuf bytes.Buffer
	var stopped, mainT float64
	pipe, err := cmd.StdoutPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err == nil {
		// The child prints M173START just before it starts its timer, so
		// the deadline runs on the same clock as the case's t: the test
		// binary's start, the catalog open and its migrations are never
		// cut short.
		started := make(chan time.Time, 1)
		read := make(chan struct{})
		go func() {
			defer close(read)
			sc := bufio.NewScanner(pipe)
			sc.Buffer(make([]byte, 64<<10), 16<<20)
			for sc.Scan() {
				if sc.Text() == "M173START" {
					started <- time.Now()
				}
				outBuf.Write(sc.Bytes())
				outBuf.WriteByte('\n')
			}
			_, _ = io.Copy(&outBuf, pipe)
		}()
		done := make(chan struct{})
		watched := make(chan struct{})
		go func() {
			defer close(watched)
			if base == nil {
				return
			}
			var start time.Time
			select {
			case <-done:
				return
			case start = <-started:
			}
			key := m173Key{Shape: c.Shape, Path: c.Path, Pages: c.Pages}
			tick := time.NewTicker(200 * time.Millisecond)
			defer tick.Stop()
			// Find main's time for the case: at once from a stored
			// baseline, or once a live one has it.
			var r m173Result
			for {
				var ok bool
				if r, ok = base.get().Cases[key]; ok {
					break
				}
				select {
				case <-done:
					return
				case <-tick.C:
				}
			}
			d, ok := m173Deadline(r)
			if !ok {
				return
			}
			select {
			case <-done:
				return
			case <-time.After(time.Until(start.Add(d))):
			}
			// Only this case's own child.
			_ = cmd.Process.Kill()
			stopped, mainT = time.Since(start).Seconds(), r.T
		}()
		<-read
		_ = cmd.Wait()
		close(done)
		<-watched
	}
	out := outBuf.Bytes()
	var rss int64
	if cmd.ProcessState != nil {
		if ru, ok := cmd.ProcessState.SysUsage().(*syscall.Rusage); ok {
			rss = ru.Maxrss
			if runtime.GOOS == "linux" {
				rss *= 1024
			}
		}
	}
	res := "child crashed: " + m173LastLines(string(out), 4)
	i := strings.Index(string(out), "M173RESULT ")
	if i >= 0 {
		res = string(out[i+len("M173RESULT "):])
		res = res[:strings.IndexByte(res, '\n')]
	}
	// A result the child printed stands, even when the deadline passed
	// while it was closing down: its own t decides the gate.
	if stopped > 0 && i < 0 {
		res = fmt.Sprintf("FAIL gate: stopped at %.2fs, main %.2fs t=%.2fs", stopped, mainT, stopped)
	}
	line := fmt.Sprintf("M173 shape=%s path=%s pages=%d peak_rss=%dMiB %s", c.Shape, c.Path, c.Pages, rss>>20, res)
	t.Logf("%s", line)
	return line
}

func TestMeasure173Child(t *testing.T) {
	raw := os.Getenv("LP173_MCHILD")
	if raw == "" {
		t.Skip("child only")
	}
	var c m173Case
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("M173RESULT %s\n", m173Run(t, c))
}

func m173Run(t *testing.T, c m173Case) string {
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(c.Dir, "catalog.db"), nil)
	if err != nil {
		return "ERR " + err.Error()
	}
	defer cat.Close()
	e := query.NewExecutor(cat, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mode := measureSetup(e, c.Size, filepath.Join(filepath.Dir(c.Dir), "query-tmp"))
	segs, _ := cat.ListSegments(ctx)
	from, to := segs[0].TimeStart, segs[0].TimeEnd
	for _, s := range segs {
		if s.TimeStart.Before(from) {
			from = s.TimeStart
		}
		if s.TimeEnd.After(to) {
			to = s.TimeEnd
		}
	}
	base := query.Request{From: from, To: to.Add(time.Microsecond), Limit: 50, FacetSampleSize: 24, MaxTimeRange: 48 * time.Hour}
	term, all, attr := base, base, base
	term.Search = "needle173"
	if pr, err := parser.Parse("@k:3"); err == nil {
		attr.Filter = pr.Filter
	}
	apiPage, uiPage := all, all
	apiPage.Form, apiPage.DisplayLimit = query.FormAPI, 4096
	uiPage.Form, uiPage.DisplayLimit = query.FormUI, 4096
	// The event fetch's ids come from a Search view page, before the
	// timer starts.
	var ids []string
	if c.Path == "event_fetch" {
		resp, err := e.Run(ctx, uiPage)
		if err != nil {
			return "FAIL minting ids: " + m173OneLine(err.Error(), 160)
		}
		for _, ev := range resp.Events {
			ids = append(ids, ev.ID)
		}
		if len(ids) == 0 {
			return "FAIL minting ids: no events"
		}
	}
	// The footer counters (#322) count the timed read only.
	fc := &m173FooterCount{closes: map[string]int{}}
	defer query.SetSealedStmtHookForTest(fc.stmt)()
	// With LP173_STMT_LOG, each statement's end too (#359): its time
	// and, for a failure, DuckDB's error.
	if os.Getenv("LP173_STMT_LOG") != "" {
		defer query.SetSealedStmtDoneHookForTest(m173Done)()
	}
	defer query.SetFooterCloseHookForTest(fc.close)()
	// The parent's early stop counts from this line (m173Child).
	fmt.Println("M173START")
	start := time.Now()
	time.Sleep(c.Hold)
	n := 0
	var runErr error
	switch c.Path {
	case "search_term", "search_all", "search_attr":
		req := map[string]query.Request{"search_term": term, "search_all": all, "search_attr": attr}[c.Path]
		resp, err := e.Run(ctx, req)
		n, runErr = len(resp.Events), err
		mode += m173RespNotes(resp)
	case "facets_core", "facet_request_id":
		req := term
		if c.Path == "facets_core" {
			for _, f := range []string{"service", "level", "host", "source"} {
				req.Facets = append(req.Facets, query.FacetSpec{Name: f, Field: f, CardinalityCap: 50})
			}
		} else {
			req = all
			req.Facets = []query.FacetSpec{{Name: "r", Field: "attributes.request_id", CardinalityCap: 50}}
		}
		resp, err := e.Run(ctx, req)
		runErr = err
		for _, fr := range resp.Facets {
			n += len(fr.Values)
		}
		mode += m173RespNotes(resp)
	case "histogram":
		h, err := e.Histogram(ctx, term)
		n, runErr = int(h.Total), err
	case "count":
		got, _, _, _, err := e.Count(ctx, term, 10001)
		n, runErr = int(got), err
	case "export_ndjson", "export_csv":
		req := all
		req.Limit = 50_000
		req.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
		x, err := e.PrepareExport(ctx, req)
		if err != nil {
			runErr = err
			break
		}
		if c.Path == "export_csv" {
			runErr = x.EachAttributes(ctx, func(query.ResultEvent) error { return nil })
		}
		if runErr == nil {
			n, runErr = x.Stream(ctx, query.StreamAll, func(query.ResultEvent) error { return nil })
		}
		x.Close()
	case "sampler":
		s, err := e.SamplePromoteFit(ctx, "attributes.k", 2000, 24)
		n, runErr = s.Sampled, err
		if s.Partial {
			mode += " partial"
		}
	case "page_api", "page_ui":
		req := map[string]query.Request{"page_api": apiPage, "page_ui": uiPage}[c.Path]
		resp, err := e.Run(ctx, req)
		n, runErr = len(resp.Events), err
		var body int64
		for _, ev := range resp.Events {
			body += int64(len(ev.Message.String) + len(ev.Raw) + len(ev.Attributes))
		}
		mode += fmt.Sprintf(" body_bytes=%d", body)
	case "event_fetch":
		// 20 fetches in turn from the page's rows, spread over it.
		var durs []time.Duration
		for i := 0; i < 20; i++ {
			s := time.Now()
			_, err := e.Event(ctx, ids[i*len(ids)/20])
			durs = append(durs, time.Since(s))
			if err != nil {
				runErr = err
				break
			}
			n++
		}
		if len(durs) > 0 {
			rest := append([]time.Duration{}, durs[1:]...)
			sort.Slice(rest, func(i, j int) bool { return rest[i] < rest[j] })
			mode += fmt.Sprintf(" first=%.3fs", durs[0].Seconds())
			if len(rest) > 0 {
				mode += fmt.Sprintf(" p50=%.3fs p95=%.3fs max=%.3fs", rest[len(rest)/2].Seconds(), rest[(len(rest)-1)*95/100].Seconds(), rest[len(rest)-1].Seconds())
			}
		}
	case "page_term", "page_all", "page_attr":
		req := map[string]query.Request{"page_term": term, "page_all": all, "page_attr": attr}[c.Path]
		var wg sync.WaitGroup
		durs := make([]time.Duration, c.Pages)
		errs := make([]error, c.Pages)
		for i := 0; i < c.Pages; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				s := time.Now()
				errs[i] = m173Page(ctx, e, req)
				durs[i] = time.Since(s)
			}(i)
		}
		wg.Wait()
		var parts []string
		for i := range durs {
			parts = append(parts, fmt.Sprintf("%.2fs", durs[i].Seconds()))
			if errs[i] != nil && runErr == nil {
				runErr = errs[i]
			}
		}
		mode += " pages=" + strings.Join(parts, ",")
	}
	el := time.Since(start).Seconds()
	mode += fc.String()
	if runErr != nil {
		return fmt.Sprintf("FAIL %s %s t=%.2fs", mode, m173OneLine(runErr.Error(), 160), el)
	}
	return fmt.Sprintf("ok %s n=%d t=%.2fs", mode, n, el)
}

// m142Paths are #142's cases, after search_all (whole rows): the API's
// page, the Search view's page and the event fetch.
var m142Paths = []string{"search_all", "page_api", "page_ui", "event_fetch"}

// m173Page is one search page load: the search with the four built-in
// facets, the histogram, the count and two value suggestions, at once.
func m173Page(ctx context.Context, e *query.Executor, req query.Request) error {
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	do := func(f func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f(); err != nil {
				errs <- err
			}
		}()
	}
	do(func() error {
		r := req
		for _, f := range []string{"service", "level", "host", "source"} {
			r.Facets = append(r.Facets, query.FacetSpec{Name: f, Field: f, CardinalityCap: 50})
		}
		_, err := e.Run(ctx, r)
		return err
	})
	do(func() error { _, err := e.Histogram(ctx, req); return err })
	do(func() error { _, _, _, _, err := e.Count(ctx, req, 10001); return err })
	for i := 0; i < 2; i++ {
		do(func() error {
			r := req
			r.Limit = 1
			r.Facets = []query.FacetSpec{{Name: "_suggest", Field: "host", CardinalityCap: 11}}
			_, err := e.Run(ctx, r)
			return err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		return err
	}
	return nil
}

var _ = sql.ErrNoRows

// measureSetup gives the executor the derived pool for the fixture's
// event size, threads capped at the container's CPUs, as main.go does;
// with LP173_UNBOUNDED set it leaves the executor without a pool.
func measureSetup(e *query.Executor, size int64, tmp string) string {
	if os.Getenv("LP173_UNBOUNDED") != "" {
		return "unbounded"
	}
	lim := limits.DeriveSealedReads(size)
	cpus := int(math.Ceil(limits.DetectHost().CPUs))
	if cpus <= 0 {
		cpus = runtime.NumCPU()
	}
	if err := e.SetSealedReads(query.SealedReadOptions{
		Limit: lim, EventSize: size, MaxThreads: cpus, Floor: limits.SealedReadFloor, TempDir: tmp,
	}); err != nil {
		return "setup failed: " + err.Error()
	}
	return fmt.Sprintf("pool=%dMB cpus=%d", lim/1_000_000, cpus)
}

// m173FooterCount counts a read's sealed statements and what became of
// their footers (#322): footer_first is the statements that parsed their
// file's footer in their request's instance, footer_hits those that
// reused one parsed before (#304's cache is per request, so these are
// the production figures), retries the statements run again after
// running out of memory, footer_bytes the largest footer seen, and
// closes the instance's closes by reason. Statements without a pool
// have no footer state and count as hits; every harness case has one.
type m173FooterCount struct {
	mu                          sync.Mutex
	stmts, first, hits, retries int
	footer                      int64
	closes                      map[string]int
}

func (f *m173FooterCount) stmt(r query.StmtRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stmts++
	// LP173_STMT_LOG=1 prints every statement's grant (#322), to tell
	// where a read's memory goes and which statement was retried.
	if os.Getenv("LP173_STMT_LOG") != "" {
		fmt.Printf("M173STMT n=%d form=%s threads=%d grant=%d limit=%d need=%d first=%d step=%d one=%d peak=%d max_threads=%d avail=%d attempt=%d footer=%d footer_state=%s spill=%d\n",
			f.stmts, r.Form, r.Threads, r.MemoryLimit, r.Limit, r.Need, r.First, r.Step, r.One, r.Peak, r.MaxThreads, r.Avail, r.Attempt, r.Footer, r.FooterState, r.Spill)
	}
	if r.FooterState == "first" {
		f.first++
	} else {
		f.hits++
	}
	if r.Attempt > 0 {
		f.retries++
	}
	f.footer = max(f.footer, r.Footer)
	return nil
}

func (f *m173FooterCount) close(reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes[reason]++
}

func (f *m173FooterCount) String() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var cl []string
	for r, n := range f.closes {
		cl = append(cl, fmt.Sprintf("%s:%d", r, n))
	}
	sort.Strings(cl)
	if len(cl) == 0 {
		cl = []string{"none"}
	}
	return fmt.Sprintf(" stmts=%d footer_first=%d footer_hits=%d retries=%d footer_bytes=%d closes=%s",
		f.stmts, f.first, f.hits, f.retries, f.footer, strings.Join(cl, ","))
}

func m173RespNotes(resp query.Response) string {
	var notes []string
	if len(resp.TooLarge) > 0 {
		notes = append(notes, fmt.Sprintf("too_large=%d", len(resp.TooLarge)))
	}
	for name, fr := range resp.Facets {
		if fr.Approximate {
			notes = append(notes, name+":approx")
		}
		if fr.Unavailable != "" {
			notes = append(notes, name+":"+fr.Unavailable)
		}
	}
	sort.Strings(notes)
	if len(notes) == 0 {
		return ""
	}
	return " " + strings.Join(notes, ",")
}

var s0Hour = time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)

const s0Cols = `CAST("timestamp" AS TIMESTAMPTZ) AS "timestamp", service, level, message, host, source, CAST(attributes AS JSON) AS attributes, raw`

func s0Exec(t *testing.T, db *sql.Conn, q string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", m173OneLine(q, 200), err)
	}
}

// s0Register adds a sealed segment row for path.
func s0Register(t *testing.T, cat *catalog.Catalog, id, path string, from, to time.Time, rows int64) {
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.InsertSegment(context.Background(), catalog.Segment{
		ID: id, State: catalog.StateSealed, TimeStart: from, TimeEnd: to, RowCount: rows,
		SizeBytes: fi.Size(), LocalPath: sql.NullString{String: path, Valid: true},
		SealedAt: sql.NullTime{Time: to, Valid: true},
	}); err != nil {
		t.Fatal(err)
	}
}

// s0Small writes hours sealed segments of rows 1KB events each into
// dir: random-word filler like loadgen's default (150 words a message
// from a 2,000-word vocabulary), raw holding the message as JSON, a
// unique host, request_id and message per row, the term in 1%.
func s0Small(t *testing.T, dir string, hours, rows int) { s0SmallW(t, dir, hours, rows, 150) }

// s0SmallW is s0Small with words words a message (150 is about 1KB,
// 600 about 4KB).
func s0SmallW(t *testing.T, dir string, hours, rows, words int) {
	stamp, kept := m173Kept(t, dir, fmt.Sprintf("s0SmallW hours=%d rows=%d words=%d", hours, rows, words))
	if kept {
		return
	}
	ctx := context.Background()
	if err := os.MkdirAll(filepath.Join(dir, "sealed"), 0o755); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "4GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	s0Exec(t, db, "SET threads=1")
	s0Exec(t, db, "SET preserve_insertion_order=false")
	s0Exec(t, db, "CREATE TABLE words (id INTEGER, w VARCHAR)")
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 2000; i++ {
		b := make([]byte, 2+r.Intn(9))
		for j := range b {
			b[j] = byte('a' + r.Intn(26))
		}
		s0Exec(t, db, "INSERT INTO words VALUES (?, ?)", i, string(b))
	}
	for h := 0; h < hours; h++ {
		from := s0Hour.Add(time.Duration(h-hours+1) * time.Hour)
		path := filepath.Join(dir, "sealed", fmt.Sprintf("segment-%s.parquet", from.Format("200601021504")))
		step := int64(time.Hour/time.Microsecond) / int64(rows)
		sel := fmt.Sprintf(`WITH wl AS (SELECT list(w ORDER BY id) AS l FROM words),
		b AS (SELECT i, 'req ' || i || CASE WHEN i %% 100 = 0 THEN ' needle173 ' ELSE ' ' END ||
			array_to_string(list_transform(range(%d), x -> wl.l[1 + (hash(i * 1000 + x + %d) %% 2000)::INTEGER]), ' ') AS body
			FROM range(%d) r(i), wl)
		SELECT
			(TIMESTAMP '%s' + to_microseconds(i * %d))::TIMESTAMP AS "timestamp",
			['api','web','worker','cron','db'][i %% 5 + 1] AS service,
			['info','warn','error','debug'][i %% 4 + 1] AS level,
			body AS message,
			'h-' || i AS host, 'default' AS source,
			'{"k":' || (i %% 8) || ',"request_id":"r-' || i || '","user":"u' || (i %% 1000) || '"}' AS attributes,
			'{"ts":' || i || ',"level":"info","msg":"' || body || '"}' AS raw
		FROM b`, words, h*100_000_000, rows, from.Format("2006-01-02 15:04:05"), step)
		s0Exec(t, db, fmt.Sprintf(`COPY (SELECT %s FROM (%s)) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '8MB')`, s0Cols, sel, path))
		s0Register(t, cat, from.Format("200601021504"), path, from, from.Add(time.Hour-time.Microsecond), int64(rows))
	}
	if err := os.WriteFile(filepath.Join(dir, "done"), []byte(stamp), 0o644); err != nil {
		t.Fatal(err)
	}
}

// s0Sample writes into dir a sample of the hour fixture in src: the rows
// whose host hashes to 0 modulo every, about one in every, as one sealed
// hour. A hash rather than the row number keeps the term in 1% of the
// rows (it is in every 100th row, so a row-number modulus would keep all
// of them or none). Its stamp is its own code and the hour's stamp, not
// m173GenDecls, so adding it left the other fixtures' stamps alone.
func s0Sample(t *testing.T, dir, src string, every int) {
	hourStamp, err := os.ReadFile(filepath.Join(src, "done"))
	if err != nil {
		t.Fatal(err)
	}
	shape := "" // m173Kept takes any finished fixture with LP173_REUSE
	if os.Getenv("LP173_REUSE") == "" {
		shape = fmt.Sprintf("s0Sample every=%d src=%s code=%s", every, hourStamp, m173DeclHash(t, "s0Sample"))
	}
	stamp, kept := m173Kept(t, dir, shape)
	if kept {
		return
	}
	ctx := context.Background()
	if err := os.MkdirAll(filepath.Join(dir, "sealed"), 0o755); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "4GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	s0Exec(t, db, "SET threads=1")
	s0Exec(t, db, "SET preserve_insertion_order=false")
	from := s0Hour
	in := filepath.Join(src, "sealed", fmt.Sprintf("segment-%s.parquet", from.Format("200601021504")))
	path := filepath.Join(dir, "sealed", filepath.Base(in))
	s0Exec(t, db, fmt.Sprintf(`COPY (SELECT %s FROM read_parquet('%s') WHERE hash(host) %% %d = 0 ORDER BY "timestamp") TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '8MB')`, s0Cols, in, every, path))
	var rows int64
	if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM read_parquet('%s')", path)).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	t.Logf("M173 fixture %s holds %d rows", filepath.Base(dir), rows)
	s0Register(t, cat, from.Format("200601021504"), path, from, from.Add(time.Hour-time.Microsecond), rows)
	if err := os.WriteFile(filepath.Join(dir, "done"), []byte(stamp), 0o644); err != nil {
		t.Fatal(err)
	}
}

// s0Large writes one sealed segment of rows events of size bytes,
// random bodies in message (or attributes.pad) and raw.
func s0Large(t *testing.T, dir string, size, rows int, attrs bool) {
	stamp, kept := m173Kept(t, dir, fmt.Sprintf("s0Large size=%d rows=%d attrs=%t", size, rows, attrs))
	if kept {
		return
	}
	ctx := context.Background()
	if err := os.MkdirAll(filepath.Join(dir, "sealed"), 0o755); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "8GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	s0Exec(t, db, "SET threads=1")
	s0Exec(t, db, "SET preserve_insertion_order=false")
	s0Exec(t, db, `CREATE TABLE ev ("timestamp" TIMESTAMP, service VARCHAR, level VARCHAR, message VARCHAR, host VARCHAR, source VARCHAR, attributes VARCHAR, raw VARCHAR)`)
	r := rand.New(rand.NewSource(int64(size)))
	for i := 0; i < rows; i++ {
		body := randomText(r, size-200)
		if i%100 == 0 {
			body = body[:100] + " needle173 " + body[111:]
		}
		msg, at := body, fmt.Sprintf(`{"k":%d,"user":"u%d"}`, i%8, i%5)
		if attrs {
			pad, _ := json.Marshal(body)
			msg, at = fmt.Sprintf("m%d", i), fmt.Sprintf(`{"k":%d,"user":"u%d","pad":%s}`, i%8, i%5, pad)
		}
		s0Exec(t, db, "INSERT INTO ev VALUES (?, ?, ?, ?, ?, 'default', ?, ?)",
			s0Hour.Add(time.Duration(i)*time.Hour/time.Duration(rows)), []string{"api", "web", "worker"}[i%3], []string{"info", "warn", "error"}[i%3],
			msg, "h1", at, randomText(r, size))
	}
	path := filepath.Join(dir, "sealed", "segment-202605121000.parquet")
	s0Exec(t, db, fmt.Sprintf(`COPY (SELECT %s FROM ev) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '8MB')`, s0Cols, path))
	s0Register(t, cat, "202605121000", path, s0Hour, s0Hour.Add(time.Hour-time.Microsecond), int64(rows))
	if err := os.WriteFile(filepath.Join(dir, "done"), []byte(stamp), 0o644); err != nil {
		t.Fatal(err)
	}
}

// m173Kept reports whether dir holds a finished fixture of shape to
// measure: one whose done file holds its stamp, or with LP173_REUSE set
// any finished one, without reading the generator (a tree that predates
// it may not have it). Otherwise it removes dir and returns the stamp
// for the caller to write the fixture again.
func m173Kept(t *testing.T, dir, shape string) (string, bool) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(dir, "done"))
	if os.Getenv("LP173_REUSE") != "" && os.Getenv("LP173_REGENERATE") != "" {
		t.Fatal("LP173_REUSE and LP173_REGENERATE are both set; set one")
	}
	if os.Getenv("LP173_REUSE") != "" {
		if err != nil {
			t.Fatalf("LP173_REUSE is set but %s has no finished fixture: %v", dir, err)
		}
		t.Logf("M173 fixture %s reused as it is", filepath.Base(dir))
		return "", true
	}
	stamp := m173Stamp(t, shape)
	if err == nil && string(got) == stamp && os.Getenv("LP173_REGENERATE") == "" {
		t.Logf("M173 fixture %s reused (%.12s)", filepath.Base(dir), stamp)
		return stamp, true
	}
	why := "missing"
	switch {
	case os.Getenv("LP173_REGENERATE") != "":
		why = "LP173_REGENERATE"
	case err == nil:
		why = "generator or shape changed"
	}
	t.Logf("M173 fixture %s written (%s, %.12s)", filepath.Base(dir), why, stamp)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	return stamp, false
}

// m173GenDecls are the declarations in this package that decide a
// fixture's bytes, and m173GenPackages the packages (relative to this
// one) whose non-test files the generator writes through; a change to
// any of them changes every fixture's stamp.
var (
	m173GenDecls    = []string{"randomText", "s0Cols", "s0Exec", "s0Hour", "s0Large", "s0Register", "s0SmallW"}
	m173GenPackages = []string{"../catalog", "../storage/duckdb"}
)

var (
	m173GenOnce sync.Once
	m173Gen     string
	m173GenWarn string
	m173GenErr  error
	// m173Decls is the source of each top-level declaration in the
	// package's files, as m173Generator read them.
	m173Decls map[string]string
)

// m173DeclHash is a hash of one declaration's source, for a fixture whose
// stamp covers its own code rather than m173GenDecls.
func m173DeclHash(t *testing.T, name string) string {
	t.Helper()
	m173Stamp(t, "")
	src, ok := m173Decls[name]
	if !ok {
		t.Fatalf("fixture fingerprint: %s not found in the package's files", name)
	}
	sum := sha256.Sum256([]byte(src))
	return hex.EncodeToString(sum[:])
}

// m173Stamp is the fingerprint of a fixture of shape: the source of
// m173GenDecls, read from the package's files, the non-test source of
// m173GenPackages, the DuckDB modules the test binary was built with,
// and the shape.
func m173Stamp(t *testing.T, shape string) string {
	t.Helper()
	m173GenOnce.Do(func() {
		m173Gen, m173GenWarn, m173GenErr = m173Generator()
		if m173GenWarn != "" {
			t.Logf("M173 warning: %s", m173GenWarn)
		}
	})
	if m173GenErr != nil {
		t.Fatalf("fixture fingerprint: %v", m173GenErr)
	}
	sum := sha256.Sum256([]byte(m173Gen + "\nshape " + shape))
	return hex.EncodeToString(sum[:])
}

func m173Generator() (gen, warn string, err error) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		return "", "", err
	}
	src := map[string]string{}
	fset := token.NewFileSet()
	for _, name := range files {
		b, err := os.ReadFile(name)
		if err != nil {
			return "", "", err
		}
		f, err := goparser.ParseFile(fset, name, b, 0)
		if err != nil {
			return "", "", err
		}
		text := func(n ast.Node) string {
			return string(b[fset.Position(n.Pos()).Offset:fset.Position(n.End()).Offset])
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					src[d.Name.Name] = text(d)
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					if vs, ok := s.(*ast.ValueSpec); ok {
						for _, id := range vs.Names {
							src[id.Name] = text(vs)
						}
					}
				}
			}
		}
	}
	m173Decls = src
	var sb strings.Builder
	for _, name := range m173GenDecls {
		s, ok := src[name]
		if !ok {
			return "", "", fmt.Errorf("%s not found in the package's files", name)
		}
		sb.WriteString(s + "\n")
	}
	// The catalog rows and the DuckDB connection the generator writes
	// through: every non-test file of those packages.
	for _, pkg := range m173GenPackages {
		files, err := filepath.Glob(filepath.Join(pkg, "*.go"))
		if err != nil {
			return "", "", err
		}
		sort.Strings(files)
		n := 0
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			b, err := os.ReadFile(name)
			if err != nil {
				return "", "", err
			}
			sb.WriteString("file " + filepath.ToSlash(name) + "\n")
			sb.Write(b)
			n++
		}
		if n == 0 {
			return "", "", fmt.Errorf("no source files in %s", pkg)
		}
	}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return sb.String(), "build info unavailable: the fingerprint leaves out the DuckDB version", nil
	}
	for _, m := range bi.Deps {
		if strings.Contains(m.Path, "duckdb") {
			sb.WriteString(m.Path + "@" + m.Version + "\n")
			if m.Replace != nil {
				sb.WriteString("=> " + m.Replace.Path + "@" + m.Replace.Version + "\n")
			}
		}
	}
	return sb.String(), "", nil
}

func m173OneLine(s string, n int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > n {
		s = s[:n]
	}
	return s
}

func m173LastLines(s string, n int) string {
	l := strings.Split(strings.TrimSpace(s), "\n")
	if len(l) > n {
		l = l[len(l)-n:]
	}
	return strings.Join(l, " | ")
}

// TestMeasure173Self checks the harness on a small hour: the sample's
// size and term share, that it is kept, and that a case is stopped at
// the gate against a baseline it cannot meet (TestM173BaselineLive
// covers a live baseline). Run it with
// `go test -tags measure173 ./internal/query -run '^TestMeasure173Self$'`.
func TestMeasure173Self(t *testing.T) {
	root := t.TempDir()
	hour, sample := filepath.Join(root, "s0-1kb-hour"), filepath.Join(root, "s0-1kb-hour-sample")
	s0SmallW(t, hour, 1, 20_000, 20)
	s0Sample(t, sample, hour, 10)

	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "1GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var rows, terms int64
	q := fmt.Sprintf("SELECT count(*), count(*) FILTER (WHERE message LIKE '%%needle173%%') FROM read_parquet('%s')", filepath.Join(sample, "sealed", "*.parquet"))
	if err := conn.Conn().QueryRowContext(ctx, q).Scan(&rows, &terms); err != nil {
		t.Fatal(err)
	}
	if rows < 1_600 || rows > 2_400 || terms == 0 || terms > rows/40 {
		t.Fatalf("sample holds %d rows, %d with the term; want about 2,000 and about 1%%", rows, terms)
	}
	// Kept on a second call.
	before, _ := os.ReadFile(filepath.Join(sample, "done"))
	s0Sample(t, sample, hour, 10)
	if after, _ := os.ReadFile(filepath.Join(sample, "done")); string(after) != string(before) {
		t.Fatal("sample written again with nothing changed")
	}

	// Main took the floor, 5s; a case held 10s past its start marker is
	// stopped 6s after the marker, not counting the child's startup.
	key := fmt.Sprintf("M173 shape=1kb-hour path=search_term pages=0 peak_rss=1MiB ok n=50 t=%.2fs", m173StopFloor)
	bl := filepath.Join(root, "baseline.txt")
	if err := os.WriteFile(bl, []byte(key+"\nM173 done\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	slow := m173Case{Dir: hour, Shape: "1kb-hour", Path: "search_term", Size: 1024, Hold: 10 * time.Second}
	line := m173Child(t, slow, m173OpenBaseline(bl, false))
	_, r, ok := m173ParseLine(line)
	if !ok || !r.Stopped || r.T < 6 || r.T > 6.5 {
		t.Fatalf("not stopped at 6s after the start marker: %s", line)
	}
	// Without a baseline it runs to the end.
	if _, r, _ := m173ParseLine(m173Child(t, m173Case{Dir: hour, Shape: "1kb-hour", Path: "search_term", Size: 1024}, nil)); !r.OK {
		t.Fatalf("search failed: %+v", r)
	}
}

// m173Done prints a statement's end (#359).
func m173Done(d query.StmtDone) {
	msg := ""
	if d.Err != nil {
		msg = strings.SplitN(d.Err.Error(), "\n", 2)[0]
	}
	fmt.Printf("M173DONE form=%s threads=%d limit=%d attempt=%d secs=%.1f err=%q\n", d.Form, d.Threads, d.Limit, d.Attempt, d.Duration.Seconds(), msg)
}

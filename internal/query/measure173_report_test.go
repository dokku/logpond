package query_test

// Result parsing, the 20% gate, the early-stop deadline and the combined
// report of the sealed-read measurement harness (measure173_test.go,
// build tag measure173). They are in an untagged file so that `go test`
// and CI check them; the harness itself only runs on a droplet.

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// m173GateRatio is the gate from the #173 plan: a branch case passes when
// it takes at most 20% longer than main's.
const m173GateRatio = 1.2

// m173StopFloor is main's time, in seconds, under which a case is never
// stopped early (the user's decision on #278): the time saved is small
// and the gate is mostly noise there. The two-droplet A/A check leaves
// out the same cases.
const m173StopFloor = 5.0

type m173Key struct {
	Shape, Path string
	Pages       int
}

type m173Result struct {
	T       float64 // seconds; for a crashed child, 0
	RSS     int64   // MiB
	OK      bool    // the harness line said ok
	Crashed bool
	Stopped bool   // stopped early at the gate
	Status  string // the line after peak_rss
}

// m173Results is one tree's result file: its cases in order, the header
// the harness logs once its fixtures are ready, and whether it finished.
type m173Results struct {
	Tier, Part, Fixtures string
	Order                []m173Key
	Cases                map[m173Key]m173Result
	Done                 bool   // the harness logged "M173 done"
	End                  bool   // a two-droplet driver appended "M173 baseline end"
	Origin               string // a stored baseline's "M173 baseline ..." header
}

var (
	m173LineRe   = regexp.MustCompile(`M173 shape=(\S+) path=(\S+) pages=(\d+) peak_rss=(\d+)MiB (.*)$`)
	m173TimeRe   = regexp.MustCompile(`(?:^|\s)t=([0-9.]+)s(?:\s|$)`)
	m173HeaderRe = regexp.MustCompile(`M173 tier=(\S+) part=(\S+) fixtures=(\S+)`)
)

// m173ParseLine reads one M173 case line, as the harness logs it (with
// or without go test's file:line prefix).
func m173ParseLine(line string) (m173Key, m173Result, bool) {
	m := m173LineRe.FindStringSubmatch(strings.TrimRight(line, "\r\n"))
	if m == nil {
		return m173Key{}, m173Result{}, false
	}
	pages, _ := strconv.Atoi(m[3])
	rss, _ := strconv.ParseInt(m[4], 10, 64)
	r := m173Result{RSS: rss, Status: m[5]}
	r.OK = strings.HasPrefix(r.Status, "ok ")
	r.Crashed = strings.HasPrefix(r.Status, "child crashed")
	r.Stopped = strings.HasPrefix(r.Status, "FAIL gate: stopped")
	if t := m173TimeRe.FindAllStringSubmatch(r.Status, -1); len(t) > 0 {
		r.T, _ = strconv.ParseFloat(t[len(t)-1][1], 64)
	}
	return m173Key{Shape: m[1], Path: m[2], Pages: pages}, r, true
}

// m173Parse reads a result file. A case logged twice keeps its last line.
func m173Parse(text string) m173Results {
	res := m173Results{Cases: map[m173Key]m173Result{}}
	for _, line := range strings.Split(text, "\n") {
		if k, r, ok := m173ParseLine(line); ok {
			if _, seen := res.Cases[k]; !seen {
				res.Order = append(res.Order, k)
			}
			res.Cases[k] = r
			continue
		}
		if m := m173HeaderRe.FindStringSubmatch(line); m != nil {
			res.Tier, res.Part, res.Fixtures = m[1], m[2], m[3]
			continue
		}
		if i := strings.Index(line, "M173 baseline key="); i >= 0 {
			res.Origin = strings.TrimSpace(line[i+len("M173 baseline "):])
			continue
		}
		switch {
		case strings.HasSuffix(strings.TrimSpace(line), "M173 done"):
			res.Done = true
		case strings.HasSuffix(strings.TrimSpace(line), "M173 baseline end"):
			res.End = true
		}
	}
	return res
}

// m173Deadline is how long a branch case may run before it has failed
// the gate: 1.2 times main's time. Main cases that did not finish ok have
// no deadline, since there is no time to hold the branch to, and nor do
// cases main ran in under m173StopFloor.
func m173Deadline(base m173Result) (time.Duration, bool) {
	if !base.OK || base.T < m173StopFloor {
		return 0, false
	}
	return time.Duration(base.T * m173GateRatio * float64(time.Second)), true
}

// m173Gate is a case's gate cell.
func m173Gate(base m173Result, haveBase bool, br m173Result) string {
	switch {
	case !haveBase:
		return "n/a (no main result)"
	case !base.OK:
		return "n/a (main did not finish ok)"
	case br.Stopped:
		return fmt.Sprintf("fail (stopped at %.2fs, past %.2fs)", br.T, base.T*m173GateRatio)
	case !br.OK:
		return "fail (branch did not finish ok)"
	case br.T <= base.T*m173GateRatio:
		return "pass"
	default:
		return fmt.Sprintf("fail (%.0f%% over main)", (br.T/base.T-1)*100)
	}
}

func m173Cell(r m173Result, have bool) string {
	switch {
	case !have:
		return "not run"
	case r.Crashed:
		return fmt.Sprintf("crashed / %d", r.RSS)
	case r.Stopped:
		// The peak up to the stop, not the case's.
		return fmt.Sprintf("stopped at %.2f / >=%d", r.T, r.RSS)
	case !r.OK:
		return fmt.Sprintf("FAIL %.2f / %d", r.T, r.RSS)
	}
	return fmt.Sprintf("%.2f / %d", r.T, r.RSS)
}

func m173PathCell(k m173Key) string {
	switch k.Pages {
	case 0:
		return k.Path
	case 1:
		return k.Path + ", 1 page"
	}
	return fmt.Sprintf("%s, %d pages", k.Path, k.Pages)
}

// m173Report is the combined report of a baseline (main) and a branch
// result file: a markdown table in the branch's case order, then any
// case only main ran. A fixture fingerprint that differs between the
// two is called out first, since then the times are not comparable.
func m173Report(base, branch m173Results) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "Tier %s, part %s.", m173Or(branch.Tier, base.Tier), m173Or(branch.Part, base.Part))
	switch {
	case base.Fixtures == "" || branch.Fixtures == "":
		sb.WriteString(" Fixture fingerprints unknown (a harness from before #278): check by hand that both measured the same fixtures.")
	case base.Fixtures != branch.Fixtures:
		fmt.Fprintf(&sb, " Fixtures differ (main %.12s, branch %.12s): the times are not comparable.", base.Fixtures, branch.Fixtures)
	default:
		fmt.Fprintf(&sb, " Fixtures %.12s.", branch.Fixtures)
	}
	if !base.Done {
		sb.WriteString(" Main's run did not finish.")
	}
	if base.Origin != "" {
		fmt.Fprintf(&sb, " Main from the stored baseline %s.", base.Origin)
	}
	if pct, k, ok := m173MaxDiff(base, branch); ok {
		fmt.Fprintf(&sb, "\n\nLargest difference on cases of %.0fs or more: %.1f%% (%s %s).", m173StopFloor, pct, k.Shape, m173PathCell(k))
	} else {
		fmt.Fprintf(&sb, "\n\nLargest difference on cases of %.0fs or more: none (no such case ok in both).", m173StopFloor)
	}
	one := m173OneSided(base, branch)
	fmt.Fprintf(&sb, " Ok on one side only: %d.", len(one))
	if len(one) > 0 {
		fmt.Fprintf(&sb, " First: %s %s.", one[0].Shape, m173PathCell(one[0]))
	}
	sb.WriteString("\n\n| Fixture | Path | Main t / RSS | Branch t / RSS | Gate |\n|---|---|---|---|---|\n")
	keys := append([]m173Key{}, branch.Order...)
	for _, k := range base.Order {
		if _, ok := branch.Cases[k]; !ok {
			keys = append(keys, k)
		}
	}
	for _, k := range keys {
		b, haveBase := base.Cases[k]
		r, haveBr := branch.Cases[k]
		gate := "n/a (branch did not run it)"
		if haveBr {
			gate = m173Gate(b, haveBase, r)
		}
		fmt.Fprintf(&sb, "| %s | %s | %s | %s | %s |\n", k.Shape, m173PathCell(k), m173Cell(b, haveBase), m173Cell(r, haveBr), gate)
	}
	return sb.String()
}

// m173MaxDiff is the largest difference between the two runs' times,
// |a-b| / min(a,b) as a percentage, over the cases both finished ok, at
// least one of them in m173StopFloor or more. The two-droplet A/A check,
// main against main, refuses a pair when it is over 5%.
func m173MaxDiff(a, b m173Results) (float64, m173Key, bool) {
	var max float64
	var at m173Key
	found := false
	for _, k := range a.Order {
		x, y := a.Cases[k], b.Cases[k]
		if !x.OK || !y.OK || (x.T < m173StopFloor && y.T < m173StopFloor) || x.T <= 0 || y.T <= 0 {
			continue
		}
		d := (y.T - x.T) / x.T
		if x.T > y.T {
			d = (x.T - y.T) / y.T
		}
		if !found || d*100 > max {
			max, at, found = d*100, k, true
		}
	}
	return max, at, found
}

// m173OneSided is the cases that finished ok in one run and not in the
// other, or that only one run has. The A/A check refuses a pair with any.
func m173OneSided(a, b m173Results) []m173Key {
	var out []m173Key
	for _, k := range a.Order {
		x := a.Cases[k]
		y, ok := b.Cases[k]
		if !ok || x.OK != y.OK {
			out = append(out, k)
		}
	}
	for _, k := range b.Order {
		if _, ok := a.Cases[k]; !ok {
			out = append(out, k)
		}
	}
	return out
}

// m173Baseline is the result file a run is compared with: main's stored
// result, or with live set a file another droplet's run of main is still
// writing into, which is read again until it ends.
type m173Baseline struct {
	path  string
	live  bool
	every time.Duration // how often a live file is read again
	mu    sync.Mutex
	res   m173Results
	read  time.Time
}

func m173OpenBaseline(path string, live bool) *m173Baseline {
	if path == "" {
		return nil
	}
	return &m173Baseline{path: path, live: live, every: time.Second}
}

// get is the baseline as last read; in live mode it reads the file again,
// at most once every b.every, until the file ends.
func (b *m173Baseline) get() m173Results {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.res.Cases == nil || (b.live && !b.res.Done && !b.res.End && time.Since(b.read) >= b.every) {
		raw, _ := os.ReadFile(b.path)
		text := string(raw)
		if b.live {
			// A line still being written is read next time.
			text = text[:strings.LastIndexByte(text, '\n')+1]
		}
		b.res, b.read = m173Parse(text), time.Now()
	}
	return b.res
}

// wait is the whole baseline: in live mode, once the other run ended or
// once the file has gained no case for idle, whichever is first, so a
// slow main that is still running is waited for and a dead copier is
// not. The report marks the cases main has not reached by then.
func (b *m173Baseline) wait(idle time.Duration) m173Results {
	until, seen := time.Now().Add(idle), -1
	for {
		r := b.get()
		if len(r.Cases) > seen {
			until, seen = time.Now().Add(idle), len(r.Cases)
		}
		if !b.live || r.Done || r.End || time.Now().After(until) {
			return r
		}
		time.Sleep(b.every)
	}
}

func m173Or(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

const m173SampleMain = `=== RUN   TestMeasure173
    measure173_test.go:90: M173 tier=quick part=1kb fixtures=aaaaaaaaaaaaaaaa
    measure173_test.go:138: M173 shape=1kb-hour path=search_term pages=0 peak_rss=150MiB ok pool=109MB cpus=2 n=50 t=10.00s
    measure173_test.go:138: M173 shape=1kb-hour path=count pages=0 peak_rss=90MiB ok pool=109MB cpus=2 n=10001 t=5.00s
    measure173_test.go:138: M173 shape=1h-sample path=page_term pages=1 peak_rss=200MiB ok pool=109MB cpus=2 pages=30.00s n=0 t=30.00s
    measure173_test.go:138: M173 shape=1kb-hour path=sampler pages=0 peak_rss=80MiB FAIL pool=109MB cpus=2 sealed_reads_busy t=31.00s
    measure173_test.go:138: M173 shape=1kb-hour path=histogram pages=0 peak_rss=100MiB ok pool=109MB cpus=2 n=3 t=2.00s
    measure173_test.go:200: M173 done
--- PASS: TestMeasure173 (78.00s)
`

func TestM173ParseLine(t *testing.T) {
	k, r, ok := m173ParseLine("    measure173_test.go:138: M173 shape=1h-sample path=page_term pages=1 peak_rss=200MiB ok pool=109MB cpus=2 pages=30.00s n=0 t=31.25s")
	if !ok || k != (m173Key{"1h-sample", "page_term", 1}) || r.RSS != 200 || !r.OK || r.T != 31.25 {
		t.Fatalf("got %v %+v %v", k, r, ok)
	}
	_, r, ok = m173ParseLine("M173 shape=1kb-hour path=count pages=0 peak_rss=12MiB child crashed: signal: killed")
	if !ok || !r.Crashed || r.OK || r.T != 0 {
		t.Fatalf("crashed: %+v %v", r, ok)
	}
	_, r, _ = m173ParseLine("M173 shape=1kb-hour path=count pages=0 peak_rss=12MiB FAIL gate: stopped at 12.00s, main 10.00s t=12.00s")
	if !r.Stopped || r.OK || r.T != 12 {
		t.Fatalf("stopped: %+v", r)
	}
	if _, _, ok := m173ParseLine("M173 fixture s0-1kb-hour reused (abc)"); ok {
		t.Fatal("fixture line parsed as a case")
	}
}

func TestM173Parse(t *testing.T) {
	res := m173Parse(m173SampleMain)
	if res.Tier != "quick" || res.Part != "1kb" || res.Fixtures != "aaaaaaaaaaaaaaaa" || !res.Done || res.End {
		t.Fatalf("header: %+v", res)
	}
	if len(res.Order) != 5 || res.Order[0].Path != "search_term" {
		t.Fatalf("order: %v", res.Order)
	}
	if end := m173Parse("x\nM173 baseline end\n"); !end.End || end.Done {
		t.Fatalf("baseline end: %+v", end)
	}
}

func TestM173Deadline(t *testing.T) {
	d, ok := m173Deadline(m173Result{OK: true, T: 10})
	if !ok || d != 12*time.Second {
		t.Fatalf("got %v %v", d, ok)
	}
	if _, ok := m173Deadline(m173Result{OK: true, T: 4.99}); ok {
		t.Fatal("a main case under 5s has a deadline")
	}
	if _, ok := m173Deadline(m173Result{OK: false, T: 10}); ok {
		t.Fatal("a failed main case has no deadline")
	}
	if _, ok := m173Deadline(m173Result{OK: true}); ok {
		t.Fatal("a zero main time has no deadline")
	}
}

func TestM173Gate(t *testing.T) {
	base := m173Result{OK: true, T: 10}
	for _, c := range []struct {
		base     m173Result
		haveBase bool
		br       m173Result
		want     string
	}{
		{base, true, m173Result{OK: true, T: 12}, "pass"},
		{base, true, m173Result{OK: true, T: 12.5}, "fail (25% over main)"},
		{base, true, m173Result{Stopped: true, T: 12}, "fail (stopped at 12.00s, past 12.00s)"},
		{base, true, m173Result{Status: "FAIL x"}, "fail (branch did not finish ok)"},
		{m173Result{}, true, m173Result{OK: true, T: 1}, "n/a (main did not finish ok)"},
		{m173Result{}, false, m173Result{OK: true, T: 1}, "n/a (no main result)"},
	} {
		if got := m173Gate(c.base, c.haveBase, c.br); got != c.want {
			t.Errorf("%+v vs %+v: got %q, want %q", c.base, c.br, got, c.want)
		}
	}
}

func TestM173Report(t *testing.T) {
	base := m173Parse(m173SampleMain)
	branch := m173Parse(`M173 tier=quick part=1kb fixtures=aaaaaaaaaaaaaaaa
M173 shape=1kb-hour path=count pages=0 peak_rss=50MiB ok n=10001 t=4.00s
M173 shape=1kb-hour path=search_term pages=0 peak_rss=60MiB FAIL gate: stopped at 12.00s, main 10.00s t=12.00s
M173 shape=1h-sample path=page_term pages=1 peak_rss=70MiB ok pages=40.00s n=0 t=40.00s
M173 shape=1kb-hour path=sampler pages=0 peak_rss=80MiB ok n=24 t=1.00s
M173 done`)
	got := m173Report(base, branch)
	for _, want := range []string{
		"Tier quick, part 1kb. Fixtures aaaaaaaaaaaa.",
		"| 1kb-hour | count | 5.00 / 90 | 4.00 / 50 | pass |",
		"| 1kb-hour | search_term | 10.00 / 150 | stopped at 12.00 / >=60 | fail (stopped at 12.00s, past 12.00s) |",
		"| 1h-sample | page_term, 1 page | 30.00 / 200 | 40.00 / 70 | fail (33% over main) |",
		"| 1kb-hour | sampler | FAIL 31.00 / 80 | 1.00 / 80 | n/a (main did not finish ok) |",
		"| 1kb-hour | histogram | 2.00 / 100 | not run | n/a (branch did not run it) |",
		"Largest difference on cases of 5s or more: 33.3% (1h-sample page_term, 1 page).",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("report lacks %q:\n%s", want, got)
		}
	}
	if strings.Index(got, "| count |") > strings.Index(got, "| search_term |") {
		t.Error("report is not in the branch's case order")
	}

	branch.Fixtures = "bbbbbbbbbbbbbbbb"
	if got := m173Report(base, branch); !strings.Contains(got, "Fixtures differ (main aaaaaaaaaaaa, branch bbbbbbbbbbbb)") {
		t.Errorf("fingerprint mismatch not flagged:\n%s", got)
	}
	base.Origin = "key=k measured=2026-12-01T00:00:00Z"
	if got := m173Report(base, branch); !strings.Contains(got, "Main from the stored baseline key=k measured=2026-12-01T00:00:00Z.") {
		t.Errorf("baseline origin not shown:\n%s", got)
	}
	base.Done = false
	if got := m173Report(base, branch); !strings.Contains(got, "Main's run did not finish.") {
		t.Errorf("unfinished main not flagged:\n%s", got)
	}
}

func TestM173MaxDiff(t *testing.T) {
	a := m173Parse(`M173 shape=s path=x pages=0 peak_rss=1MiB ok t=10.00s
M173 shape=s path=y pages=0 peak_rss=1MiB ok t=1.00s
M173 shape=s path=z pages=0 peak_rss=1MiB ok t=20.00s`)
	b := m173Parse(`M173 shape=s path=x pages=0 peak_rss=1MiB ok t=9.00s
M173 shape=s path=y pages=0 peak_rss=1MiB ok t=3.00s
M173 shape=s path=z pages=0 peak_rss=1MiB ok t=20.50s`)
	pct, k, ok := m173MaxDiff(a, b)
	// x: 10 against 9 is 11.1% of the faster; y is under the floor.
	if !ok || k.Path != "x" || pct < 11.1 || pct > 11.2 {
		t.Fatalf("got %.2f %v %v", pct, k, ok)
	}
	if _, _, ok := m173MaxDiff(m173Parse(""), b); ok {
		t.Fatal("no common case should give no difference")
	}
	// Symmetric.
	if p2, _, _ := m173MaxDiff(b, a); p2 != pct {
		t.Fatalf("a against b %.3f, b against a %.3f", pct, p2)
	}
	// One side over the floor counts.
	c := m173Parse("M173 shape=s path=y pages=0 peak_rss=1MiB ok t=6.00s")
	if p, k, ok := m173MaxDiff(a, c); !ok || k.Path != "y" || p != 500 {
		t.Fatalf("one side over the floor: %.2f %v %v", p, k, ok)
	}
}

func TestM173OneSided(t *testing.T) {
	a := m173Parse(`M173 shape=s path=x pages=0 peak_rss=1MiB ok t=10.00s
M173 shape=s path=y pages=0 peak_rss=1MiB FAIL busy t=1.00s
M173 shape=s path=z pages=0 peak_rss=1MiB ok t=1.00s`)
	b := m173Parse(`M173 shape=s path=x pages=0 peak_rss=1MiB ok t=9.00s
M173 shape=s path=y pages=0 peak_rss=1MiB FAIL busy t=1.00s
M173 shape=s path=z pages=0 peak_rss=1MiB child crashed: killed
M173 shape=s path=w pages=0 peak_rss=1MiB ok t=1.00s`)
	got := m173OneSided(a, b)
	if len(got) != 2 || got[0].Path != "z" || got[1].Path != "w" {
		t.Fatalf("got %v", got)
	}
}

func TestM173BaselineLive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.txt")
	line := "M173 shape=1kb-hour path=count pages=0 peak_rss=1MiB ok n=1 t=1.00s\n"
	if err := os.WriteFile(path, []byte(line), 0o644); err != nil {
		t.Fatal(err)
	}
	stored := m173OpenBaseline(path, false)
	live := m173OpenBaseline(path, true)
	live.every = time.Millisecond
	if len(stored.get().Cases) != 1 || len(live.get().Cases) != 1 {
		t.Fatal("first read")
	}
	more := line + "M173 shape=1kb-hour path=histogram pages=0 peak_rss=1MiB ok n=1 t=1.00s\nM173 baseline end\n"
	if err := os.WriteFile(path, []byte(more), 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if len(stored.get().Cases) != 1 {
		t.Error("a stored baseline was read again")
	}
	if r := live.wait(time.Minute); len(r.Cases) != 2 || !r.End {
		t.Errorf("live baseline after it ended: %+v", r)
	}
	// A partial last line is left for the next read; an unended file is
	// given up on after the limit.
	if err := os.WriteFile(path, []byte(line+"M173 shape=1kb-hour path=sampler pages=0 peak_rss=1MiB ok n=1 t=1"), 0o644); err != nil {
		t.Fatal(err)
	}
	slow := m173OpenBaseline(path, true)
	slow.every = time.Millisecond
	if r := slow.wait(20 * time.Millisecond); len(r.Cases) != 1 || r.End {
		t.Errorf("partial line or wait limit: %+v", r)
	}
	// The limit is on time without a new case: a file that keeps gaining
	// cases is waited for past it.
	growing := m173OpenBaseline(path, true)
	growing.every = time.Millisecond
	go func() {
		text := ""
		for i := 0; i < 6; i++ {
			time.Sleep(30 * time.Millisecond)
			text += fmt.Sprintf("M173 shape=s path=p%d pages=0 peak_rss=1MiB ok n=1 t=1.00s\n", i)
			_ = os.WriteFile(path, []byte(text), 0o644)
		}
	}()
	if r := growing.wait(400 * time.Millisecond); len(r.Cases) < 6 {
		t.Errorf("gave up on a live file that kept gaining cases: %d cases", len(r.Cases))
	}
	if m173OpenBaseline("", true) != nil {
		t.Error("no path should mean no baseline")
	}
}

// Command querybench drives the query API with a representative set of
// requests and verifies the §8.1 performance envelope:
//
//   - 1h core-column filter: < 500ms p95
//   - 24h core-column filter: < 2s p95
//   - attribute-filter dominant: 2-5x slower than core (best-effort)
//   - search-suggest: < 100ms p95
//   - count: < 100ms p95
//   - parse-query: < 5ms p99
//   - the 1h and 24h searches again with the event-count histogram
//     (§7.12.5) running alongside each request: same targets
//   - the histogram itself over 1h and 24h (best-effort), and the 24h
//     search and histogram with no filter (best-effort, #130)
//   - attribute filters, an attribute count, attribute facets and an
//     attribute value suggestion over the demodata fields (best-effort),
//     for comparing a data dir sealed without and with those fields in
//     promoted_attributes (#77). The facet case needs the custom facets
//     status_code (attributes.http.status_code) and endpoint
//     (attributes.http.endpoint); the case errors without them.
//   - large events (#142): the bytes of a page of /api/query at the
//     default body limit and at body_limit 0, the Search view's page
//     (/ui/query), a free-text term (no target), and the event fetch
//     (GET /api/events/{id}, < 500ms p95) for ids from the last page,
//     from the open hour, and for events that share one timestamp.
//
// -end moves "now" to a fixed time, so the 1h and 24h cases read
// prebuilt data that ended there; the open-hour fetch still uses the
// real time. Each case also reports the mean response size in bytes.
//
// Each case is repeated -iterations times. The tool prints per-case p50,
// p95, p99 and a PASS/FAIL against its target. A non-zero exit code is
// returned when any required case fails.
//
// Run against a populated Logpond:
//
//	go run ./cmd/querybench -url http://localhost:8080 -iterations 50
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

type flags struct {
	URL         string
	Iterations  int
	HTTPTimeout time.Duration
	Skip        string
	Only        string
	Strict      bool
	End         string
	Term        string
	TiesAt      string
	TiesIDs     string
	SaveIDs     string
}

func parseFlags() flags {
	var f flags
	flag.StringVar(&f.URL, "url", "http://localhost:8080", "Logpond base URL")
	flag.IntVar(&f.Iterations, "iterations", 50, "iterations per case")
	flag.DurationVar(&f.HTTPTimeout, "http-timeout", 30*time.Second, "per-request HTTP timeout")
	flag.StringVar(&f.Skip, "skip", "", "comma-separated case names to skip")
	flag.StringVar(&f.Only, "only", "", "comma-separated case names to run, skipping the rest")
	flag.BoolVar(&f.Strict, "strict", true, "exit non-zero if any required case misses its target")
	flag.StringVar(&f.End, "end", "", "RFC 3339 time the 1h and 24h ranges end at (default: now)")
	flag.StringVar(&f.Term, "term", "needle142", "free-text term for query_1h_term")
	flag.StringVar(&f.TiesAt, "ties-at", "", "RFC 3339 timestamp many events share, for event_fetch_ties: its ids are taken from a query at that time")
	flag.StringVar(&f.TiesIDs, "ties-ids", "", "file of ids, one a line, for event_fetch_ties in place of -ties-at")
	flag.StringVar(&f.SaveIDs, "save-ids", "", "write the ids event_fetch_ties used to this file, to fetch them again after their segment seals")
	flag.Parse()
	return f
}

func main() {
	cfg := parseFlags()
	skipSet := buildSet(cfg.Skip)

	onlySet := buildSet(cfg.Only)

	client := &http.Client{Timeout: cfg.HTTPTimeout}
	defer client.CloseIdleConnections()

	now := time.Now().UTC()
	end := now
	if cfg.End != "" {
		t, err := time.Parse(time.RFC3339Nano, cfg.End)
		if err != nil {
			fmt.Fprintf(os.Stderr, "querybench: -end: %v\n", err)
			os.Exit(2)
		}
		end = t.UTC()
	}
	cases := buildCases(end)
	cases = append(cases, largeEventCases(end, now, cfg)...)

	failures := 0
	for _, c := range cases {
		if _, only := onlySet[c.Name]; len(onlySet) > 0 && !only {
			continue
		}
		if _, skip := skipSet[c.Name]; skip {
			fmt.Fprintf(os.Stdout, "case=%s SKIPPED\n", c.Name)
			continue
		}
		if c.Fetch {
			ids, err := caseIDs(context.Background(), client, cfg.URL, c)
			if err == nil && len(ids) == 0 {
				err = fmt.Errorf("no events in the range")
			}
			if err != nil {
				fmt.Fprintf(os.Stdout, "case=%s SKIPPED (%v)\n", c.Name, err)
				continue
			}
			c.IDs = ids
			if c.Name == "event_fetch_ties" && cfg.SaveIDs != "" {
				if err := os.WriteFile(cfg.SaveIDs, []byte(strings.Join(ids, "\n")+"\n"), 0o644); err != nil {
					fmt.Fprintf(os.Stderr, "querybench: -save-ids: %v\n", err)
				}
			}
		}
		stats := run(context.Background(), client, cfg.URL, c, cfg.Iterations)
		verdict := "PASS"
		if c.Target > 0 && stats.p95 > c.Target {
			verdict = "FAIL"
			if c.Required {
				failures++
			} else {
				verdict = "MISS (best-effort)"
			}
		}
		if c.Target == 0 {
			verdict = "RECORDED (no target)"
		}
		extra := ""
		if c.Fetch {
			extra = fmt.Sprintf(" ids=%d", len(c.IDs))
		}
		fmt.Fprintf(os.Stdout, "case=%s endpoint=%s p50=%s p95=%s p99=%s target_p95=%s ok=%d errors=%d bytes=%d%s %s\n",
			c.Name, c.Path,
			stats.p50, stats.p95, stats.p99,
			c.Target,
			stats.ok, stats.errors,
			stats.bytes, extra,
			verdict,
		)
	}

	if cfg.Strict && failures > 0 {
		os.Exit(1)
	}
}

type benchCase struct {
	Name     string
	Path     string
	Body     map[string]any
	Target   time.Duration
	Required bool
	// Alongside, when set, is a path that AlongsideBody is sent to at the same
	// time as each measured request, and is not measured itself.
	Alongside     string
	AlongsideBody map[string]any
	// Form, when set, is sent as a form POST in place of Body (the
	// Search view's /ui/query).
	Form url.Values
	// Fetch cases GET Path + "/" + id for each id in turn. The ids are
	// IDs when set, else read from IDsFile, else taken from the events
	// IDsFrom (a /api/query body) returns.
	Fetch   bool
	IDs     []string
	IDsFile string
	IDsFrom map[string]any
}

func buildCases(now time.Time) []benchCase {
	hourAgo := now.Add(-1 * time.Hour)
	dayAgo := now.Add(-24 * time.Hour)

	core := func(from, to time.Time, q string) map[string]any {
		return map[string]any{
			"time_range": map[string]string{
				"from": from.Format(time.RFC3339Nano),
				"to":   to.Format(time.RFC3339Nano),
			},
			"q":     q,
			"limit": 100,
		}
	}

	return []benchCase{
		{
			Name:     "query_1h_core",
			Path:     "/api/query",
			Body:     core(hourAgo, now, "level:error"),
			Target:   500 * time.Millisecond,
			Required: true,
		},
		{
			Name:     "query_24h_core",
			Path:     "/api/query",
			Body:     core(dayAgo, now, "level:(error OR warn)"),
			Target:   2 * time.Second,
			Required: true,
		},
		{
			Name:     "query_1h_attribute",
			Path:     "/api/query",
			Body:     core(hourAgo, now, "@user_id:>500 @duration_ms:>1000"),
			Target:   2500 * time.Millisecond, // best-effort, 5x core
			Required: false,
		},
		{
			Name:     "query_count_1h",
			Path:     "/api/query/count",
			Body:     core(hourAgo, now, "level:error"),
			Target:   100 * time.Millisecond,
			Required: true,
		},
		{
			Name: "search_suggest_field",
			Path: "/api/search-suggest",
			Body: map[string]any{
				"q":          "lev",
				"cursor_pos": 3,
				"max":        10,
				"time_range": map[string]string{
					"from": hourAgo.Format(time.RFC3339Nano),
					"to":   now.Format(time.RFC3339Nano),
				},
			},
			Target:   100 * time.Millisecond,
			Required: true,
		},
		{
			Name: "search_suggest_value",
			Path: "/api/search-suggest",
			Body: map[string]any{
				"q":          "service:",
				"cursor_pos": 8,
				"max":        10,
				"time_range": map[string]string{
					"from": hourAgo.Format(time.RFC3339Nano),
					"to":   now.Format(time.RFC3339Nano),
				},
			},
			Target:   100 * time.Millisecond,
			Required: true,
		},
		{
			Name: "parse_query",
			Path: "/api/parse-query",
			Body: map[string]any{
				"q": "level:error AND @user_id:>500 AND service:(api OR worker)",
			},
			Target:   5 * time.Millisecond,
			Required: true,
		},
		{
			Name:     "histogram_1h",
			Path:     "/api/query/histogram",
			Body:     core(hourAgo, now, "level:error"),
			Target:   500 * time.Millisecond, // best-effort, no §8.1 target
			Required: false,
		},
		{
			Name:     "histogram_24h",
			Path:     "/api/query/histogram",
			Body:     core(dayAgo, now, "level:(error OR warn)"),
			Target:   2 * time.Second, // best-effort, no §8.1 target
			Required: false,
		},
		{
			// #130: the Search view's histogram before any filter.
			Name:     "histogram_24h_all",
			Path:     "/api/query/histogram",
			Body:     core(dayAgo, now, ""),
			Target:   2 * time.Second, // best-effort, no §8.1 target
			Required: false,
		},
		{
			Name:     "query_1h_attr_eq",
			Path:     "/api/query",
			Body:     core(hourAgo, now, "@http.status_code:503"),
			Target:   2500 * time.Millisecond, // best-effort, 5x core
			Required: false,
		},
		{
			Name:     "query_24h_attr_eq",
			Path:     "/api/query",
			Body:     core(dayAgo, now, "@http.status_code:503"),
			Target:   10 * time.Second, // best-effort, 5x core
			Required: false,
		},
		{
			Name:     "query_24h_attr_range",
			Path:     "/api/query",
			Body:     core(dayAgo, now, "@duration_ms:>20000"),
			Target:   10 * time.Second, // best-effort, 5x core
			Required: false,
		},
		{
			Name:     "query_24h_attr_string",
			Path:     "/api/query",
			Body:     core(dayAgo, now, `@http.endpoint:"/api/payments" @http.status_code:>=500`),
			Target:   10 * time.Second, // best-effort, 5x core
			Required: false,
		},
		{
			Name:     "query_count_24h_attr",
			Path:     "/api/query/count",
			Body:     core(dayAgo, now, "@http.status_code:[500 TO 599]"),
			Target:   500 * time.Millisecond, // best-effort, 5x the 1h count
			Required: false,
		},
		{
			Name:     "query_24h_attr_facets",
			Path:     "/api/query",
			Body:     withFacets(core(dayAgo, now, "service:api"), "status_code", "endpoint"),
			Target:   10 * time.Second, // best-effort, 5x core
			Required: false,
		},
		{
			Name: "search_suggest_attr_value",
			Path: "/api/search-suggest",
			Body: map[string]any{
				"q":          "@http.status_code:",
				"cursor_pos": 18,
				"max":        10,
				"time_range": map[string]string{
					"from": hourAgo.Format(time.RFC3339Nano),
					"to":   now.Format(time.RFC3339Nano),
				},
			},
			Target:   100 * time.Millisecond, // best-effort, the §8.1 suggest target
			Required: false,
		},
		{
			Name:          "query_1h_core_with_histogram",
			Path:          "/api/query",
			Body:          core(hourAgo, now, "level:error"),
			Target:        500 * time.Millisecond,
			Required:      true,
			Alongside:     "/api/query/histogram",
			AlongsideBody: core(hourAgo, now, "level:error"),
		},
		{
			Name:          "query_24h_core_with_histogram",
			Path:          "/api/query",
			Body:          core(dayAgo, now, "level:(error OR warn)"),
			Target:        2 * time.Second,
			Required:      true,
			Alongside:     "/api/query/histogram",
			AlongsideBody: core(dayAgo, now, "level:(error OR warn)"),
		},
		{
			// #130: the Search view's first page with no filter.
			Name:          "query_24h_core_with_histogram_all",
			Path:          "/api/query",
			Body:          core(dayAgo, now, ""),
			Target:        2 * time.Second,
			Required:      false,
			Alongside:     "/api/query/histogram",
			AlongsideBody: core(dayAgo, now, ""),
		},
	}
}

// withFacets sets the facets a query body asks for.
func withFacets(body map[string]any, names ...string) map[string]any {
	body["facets"] = names
	return body
}

type caseStats struct {
	p50, p95, p99 time.Duration
	ok, errors    int
	bytes         int64 // mean response size
}

func run(ctx context.Context, client *http.Client, base string, c benchCase, iterations int) caseStats {
	body, _ := json.Marshal(c.Body)
	alongside, _ := json.Marshal(c.AlongsideBody)
	lats := make([]time.Duration, 0, iterations)
	ok, errs := 0, 0
	var total int64
	for i := 0; i < iterations; i++ {
		if c.Fetch || c.Form != nil {
			var req *http.Request
			if c.Fetch {
				req, _ = http.NewRequestWithContext(ctx, http.MethodGet, base+c.Path+"/"+url.PathEscape(c.IDs[i%len(c.IDs)]), nil)
			} else {
				req, _ = http.NewRequestWithContext(ctx, http.MethodPost, base+c.Path, strings.NewReader(c.Form.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}
			d, n, success := do(client, req)
			lats = append(lats, d)
			total += n
			if success {
				ok++
			} else {
				errs++
			}
			continue
		}
		var done chan struct{}
		if c.Alongside != "" {
			done = make(chan struct{})
			go func() {
				defer close(done)
				requestOnce(ctx, client, base+c.Alongside, alongside)
			}()
		}
		d, n, success := requestOnce(ctx, client, base+c.Path, body)
		if done != nil {
			<-done
		}
		lats = append(lats, d)
		total += n
		if success {
			ok++
		} else {
			errs++
		}
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	st := caseStats{
		p50:    pct(lats, 0.50),
		p95:    pct(lats, 0.95),
		p99:    pct(lats, 0.99),
		ok:     ok,
		errors: errs,
	}
	if len(lats) > 0 {
		st.bytes = total / int64(len(lats))
	}
	return st
}

func requestOnce(ctx context.Context, client *http.Client, url string, body []byte) (time.Duration, int64, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, 0, false
	}
	req.Header.Set("Content-Type", "application/json")
	return do(client, req)
}

// do sends req and reads the whole response: the time to the last
// byte, the bytes read and whether the status was 2xx.
func do(client *http.Client, req *http.Request) (time.Duration, int64, bool) {
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return time.Since(start), 0, false
	}
	defer resp.Body.Close()
	n, _ := io.Copy(io.Discard, resp.Body)
	return time.Since(start), n, resp.StatusCode >= 200 && resp.StatusCode < 300
}

// largeEventCases are #142's cases. end is where the ranges end, now
// the real time for the open hour's fetch.
func largeEventCases(end, now time.Time, cfg flags) []benchCase {
	hourAgo := end.Add(-time.Hour)
	page := func(from, to time.Time, q string, limit int) map[string]any {
		return map[string]any{
			"time_range": map[string]string{"from": from.Format(time.RFC3339Nano), "to": to.Format(time.RFC3339Nano)},
			"q":          q,
			"limit":      limit,
		}
	}
	full := page(hourAgo, end, "", 100)
	full["body_limit"] = 0
	cases := []benchCase{
		{
			// The bytes of a page at the default query.result_body_limit.
			Name:   "query_1h_page_bytes",
			Path:   "/api/query",
			Body:   page(hourAgo, end, "", 100),
			Target: 500 * time.Millisecond, // best-effort, the 1h target
		},
		{
			Name:   "query_1h_page_bytes_full",
			Path:   "/api/query",
			Body:   full,
			Target: 500 * time.Millisecond, // best-effort, the 1h target
		},
		{
			// The Search view's page: rows with no raw or attributes.
			Name: "ui_query_1h_page",
			Path: "/ui/query",
			Form: url.Values{
				"q":           {""},
				"time_preset": {"custom"},
				"from":        {hourAgo.Format(time.RFC3339Nano)},
				"to":          {end.Format(time.RFC3339Nano)},
			},
			Target: 500 * time.Millisecond, // best-effort, the 1h target
		},
		{
			// A free-text term reads message and raw (D10): recorded, no
			// target.
			Name: "query_1h_term",
			Path: "/api/query",
			Body: page(hourAgo, end, cfg.Term, 100),
		},
		{
			// Expanding a row of the last hour's page (D12).
			Name:     "event_fetch",
			Path:     "/api/events",
			Fetch:    true,
			IDsFrom:  page(hourAgo, end, "", 50),
			Target:   500 * time.Millisecond,
			Required: true,
		},
		{
			// Expanding a row of the open hour, which has time ids.
			Name:    "event_fetch_open",
			Path:    "/api/events",
			Fetch:   true,
			IDsFrom: page(now.Add(-time.Hour), now, "", 50),
			Target:  500 * time.Millisecond, // best-effort, D12's target
		},
	}
	ties := benchCase{
		Name:    "event_fetch_ties",
		Path:    "/api/events",
		Fetch:   true,
		IDsFile: cfg.TiesIDs,
		Target:  500 * time.Millisecond, // best-effort, D12's target
	}
	if cfg.TiesAt != "" {
		if at, err := time.Parse(time.RFC3339Nano, cfg.TiesAt); err == nil {
			ties.IDsFrom = page(at, at.Add(time.Microsecond), "", 50)
		}
	}
	if ties.IDsFile != "" || ties.IDsFrom != nil {
		cases = append(cases, ties)
	}
	return cases
}

// caseIDs are the ids a fetch case reads.
func caseIDs(ctx context.Context, client *http.Client, base string, c benchCase) ([]string, error) {
	if len(c.IDs) > 0 {
		return c.IDs, nil
	}
	if c.IDsFile != "" {
		b, err := os.ReadFile(c.IDsFile)
		if err != nil {
			return nil, err
		}
		var ids []string
		for _, l := range strings.Split(string(b), "\n") {
			if l = strings.TrimSpace(l); l != "" {
				ids = append(ids, l)
			}
		}
		return ids, nil
	}
	body, _ := json.Marshal(c.IDsFrom)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/query", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("query for ids: %s: %s", resp.Status, b)
	}
	var out struct {
		Events []struct {
			ID string `json:"id"`
		} `json:"events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	var ids []string
	for _, e := range out.Events {
		if e.ID != "" {
			ids = append(ids, e.ID)
		}
	}
	return ids, nil
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func buildSet(csv string) map[string]struct{} {
	out := map[string]struct{}{}
	if csv == "" {
		return out
	}
	cur := 0
	for i := 0; i <= len(csv); i++ {
		if i == len(csv) || csv[i] == ',' {
			tok := trim(csv[cur:i])
			if tok != "" {
				out[tok] = struct{}{}
			}
			cur = i + 1
		}
	}
	return out
}

func trim(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

package query_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// #305: a sealed file a statement's own WHERE rules out from its column
// statistics is not read, and every request answers exactly as when
// it is read and found to hold no matching row.

// ruledHours seals hours 10, 11 and 12 with level warn, error and warn,
// so level:error rules out the first and last (the file's values sort above
// "error": a case-insensitive bound needs that, R1.2).
func ruledHours(t *testing.T, limit int64, threads int) *sealedEnv {
	t.Helper()
	e := newSealedEnv(t)
	for h, level := range map[int]string{10: "warn", 11: "error", 12: "warn"} {
		e.hour(h, 600, 200, func(i int) ingest.Event {
			return ingest.Event{
				Service: []string{"api", "web"}[i%2], Level: level, Source: "default", Host: fmt.Sprintf("h%d", i%3),
				Message:    fmt.Sprintf("m%05d needle", i),
				Attributes: map[string]any{"k": fmt.Sprintf("v%d", i%5), "i": i},
			}
		})
	}
	e.pool(limit, threads)
	return e
}

var ruledHourIDs = []string{"202605121000", "202605121100", "202605121200"}

// ruledReq is req for q over the three hours.
func ruledReq(t *testing.T, q string) query.Request {
	req := sealedReq(t, q, hm(10, 0), hm(13, 0))
	req.Limit = 50
	return req
}

// answers is what every kind of request gives for req: the pages of a
// search with facets (the fold, the facet scan and their cursor), a
// search sorted on another key, the histogram, the count and both
// exports.
func answers(t *testing.T, e *sealedEnv, req query.Request) map[string]any {
	t.Helper()
	out := map[string]any{}
	var pages []any
	page := req
	page.Facets = foldFacets
	for i := 0; i < 40; i++ {
		resp, err := e.exec.Run(e.ctx, page)
		if err != nil {
			t.Fatalf("page %d: %v", i, err)
		}
		resp.Stats.DurationMs, resp.Stats.FacetDurationMs = 0, 0
		pages = append(pages, resp)
		if resp.NextCursor == "" {
			break
		}
		page.Cursor = resp.NextCursor
	}
	out["pages"] = pages
	other := req
	other.Sort = []query.SortKey{{Field: "level", Order: "asc"}, {Field: "timestamp", Order: "desc"}}
	resp, err := e.exec.Run(e.ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	resp.Stats.DurationMs, resp.Stats.FacetDurationMs = 0, 0
	out["other sort"] = resp
	h, err := e.exec.Histogram(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	h.DurationMs = 0
	out["histogram"] = h
	n, exact, segs, _, err := e.exec.Count(e.ctx, req, 0)
	if err != nil {
		t.Fatal(err)
	}
	out["count"] = []any{n, exact, segs}
	for _, sort := range [][]query.SortKey{nil, {{Field: "service", Order: "asc"}}} {
		x := req
		x.Limit = 5000
		x.Sort = sort
		var rows []query.ResultEvent
		got, err := e.exec.Stream(e.ctx, x, query.StreamAll, func(ev query.ResultEvent) error {
			rows = append(rows, ev)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		out[fmt.Sprint("export ", sort)] = []any{got, rows}
	}
	return out
}

// diffAnswers reports the answers that differ.
func diffAnswers(t *testing.T, label string, got, want map[string]any) {
	t.Helper()
	for k, w := range want {
		if !reflect.DeepEqual(got[k], w) {
			t.Errorf("%s: %s differs:\n got %+v\nwant %+v", label, k, got[k], w)
		}
	}
}

// statementsOn is the forms run on segment id.
func statementsOn(recs []query.StmtRecord, id string) []string {
	var out []string
	for _, r := range recs {
		if r.Segment == id {
			out = append(out, r.Form)
		}
	}
	return out
}

func TestRuledOut_SameAnswers(t *testing.T) {
	csWarn := query.Leaf{Field: "level", Op: query.OpEq, Value: "error", CaseSensitive: true}
	for _, c := range []struct {
		name string
		req  func(t *testing.T) query.Request
		// read is the hours the branch reads.
		read []string
	}{
		{"case-insensitive level", func(t *testing.T) query.Request { return ruledReq(t, "level:error") }, ruledHourIDs[1:2]},
		{"case-sensitive level", func(t *testing.T) query.Request {
			r := ruledReq(t, "")
			r.Filter = csWarn
			return r
		}, ruledHourIDs[1:2]},
		{"attribute and level", func(t *testing.T) query.Request { return ruledReq(t, "@k:v3 level:error") }, ruledHourIDs[1:2]},
		{"search and absent level", func(t *testing.T) query.Request { return ruledReq(t, "needle level:debug") }, nil},
		{"or of out and in", func(t *testing.T) query.Request { return ruledReq(t, "level:debug OR service:api") }, ruledHourIDs},
		{"level in", func(t *testing.T) query.Request { return ruledReq(t, "level:(error OR alpha)") }, ruledHourIDs[1:2]},
	} {
		for _, threads := range []int{1, 4} {
			label := fmt.Sprintf("%s, %d threads", c.name, threads)
			// Reading every file, as before #305 (both the passes and
			// the skip off), then with the passes off, then the branch.
			var want map[string]any
			for _, mode := range []string{"main", "passes off", "branch"} {
				restore := []func(){
					query.SetSealedOptimizersOffForTest(mode != "main"),
					query.SetRuleSkipsForTest(mode == "branch"),
				}
				e := ruledHours(t, 1_000_000_000, threads)
				rec := recordStmts(t)
				got := answers(t, e, c.req(t))
				for _, r := range restore {
					r()
				}
				if want == nil {
					want = got
					continue
				}
				diffAnswers(t, label+", "+mode, got, want)
				if mode == "branch" {
					recs := rec.take()
					for _, id := range ruledHourIDs {
						ran := len(statementsOn(recs, id)) > 0
						if ran != slices.Contains(c.read, id) {
							t.Errorf("%s: hour %s ran %v", label, id, statementsOn(recs, id))
						}
					}
				}
			}
		}
	}
}

// A ruled-out too-large file is skipped without its warning: the one
// deliberate difference from reading it (#305).
func TestRuledOut_TooLargeNotReported(t *testing.T) {
	tooLarge := func(skip bool) []string {
		defer query.SetRuleSkipsForTest(skip)()
		e := ruledHours(t, 8_000_000, 1)
		resp, err := e.exec.Run(e.ctx, ruledReq(t, "level:error"))
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, s := range resp.TooLarge {
			ids = append(ids, s.ID)
		}
		slices.Sort(ids)
		return ids
	}
	if got := tooLarge(false); !reflect.DeepEqual(got, ruledHourIDs) {
		t.Fatalf("reading every file: too large %v, want every hour", got)
	}
	if got := tooLarge(true); !reflect.DeepEqual(got, ruledHourIDs[1:2]) {
		t.Errorf("skipping: too large %v, want only the hour the filter keeps", got)
	}
}

// The file under the id changes after the grant to one the rule rules
// out: the try gives its grant and hold back and answers as a statement
// that found nothing on the new file does (#305 R3.4).
func TestRuledOut_FileChangedAfterGrant(t *testing.T) {
	for _, form := range []string{"keys", "count", "histogram", "facets"} {
		t.Run(form, func(t *testing.T) {
			e := ruledHours(t, 1_000_000_000, 2)
			// The file every later statement on hour 11 finds: hour 10's
			// rows, all info.
			hour10, err := e.cat.GetSegment(e.ctx, ruledHourIDs[0])
			if err != nil {
				t.Fatal(err)
			}
			other := filepath.Join(e.dir, "other.parquet")
			copyFile(t, hour10.LocalPath.String, other)
			swapped := false
			defer query.SetGrantedHookForTest(func(id string) {
				if id != ruledHourIDs[1] || swapped {
					return
				}
				swapped = true
				if err := e.cat.MarkSegmentRehydrated(e.ctx, id, catalog.RehydrateUpdate{LocalPath: other, ParquetSHA256: "another"}); err != nil {
					t.Error(err)
				}
			})()
			rec := recordStmts(t)
			req := ruledReq(t, "level:error")
			if form == "histogram" {
				// A search, so the minutes are not answered from stored counts.
				req = ruledReq(t, "needle level:error")
			}
			var got any
			switch form {
			case "keys":
				resp, err := e.exec.Run(e.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				got = len(resp.Events)
			case "count":
				got = countOf(t, e.exec, e.ctx, req)
			case "histogram":
				h, err := e.exec.Histogram(e.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				got = h.Total
			case "facets":
				req.Facets = foldFacets
				resp, err := e.exec.Run(e.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				got = fmt.Sprint(len(resp.Events), resp.Facets["level"].Values)
			}
			if !swapped {
				t.Fatalf("no try was granted on hour 11")
			}
			if ran := statementsOn(rec.take(), ruledHourIDs[1]); len(ran) != 0 {
				t.Errorf("hour 11 ran %v on the ruled-out file", ran)
			}
			if inUse := e.exec.SealedPoolInUseForTest(); inUse != 0 {
				t.Errorf("%d bytes of the pool still in use", inUse)
			}
			if e.exec.IsSegmentBusy(ruledHourIDs[1]) {
				t.Errorf("hour 11 is still held")
			}
			// What reading the new file gives.
			defer query.SetRuleSkipsForTest(false)()
			e.exec.Close()
			var want any
			switch form {
			case "keys":
				resp, err := e.exec.Run(e.ctx, ruledReq(t, "level:error"))
				if err != nil {
					t.Fatal(err)
				}
				want = len(resp.Events)
			case "count":
				want = countOf(t, e.exec, e.ctx, ruledReq(t, "level:error"))
			case "histogram":
				h, err := e.exec.Histogram(e.ctx, ruledReq(t, "needle level:error"))
				if err != nil {
					t.Fatal(err)
				}
				want = h.Total
			case "facets":
				r := ruledReq(t, "level:error")
				r.Facets = foldFacets
				resp, err := e.exec.Run(e.ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				want = fmt.Sprint(len(resp.Events), resp.Facets["level"].Values)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%v, want %v", got, want)
			}
		})
	}
}

// A facet statement that ran out of memory is run again: alone, after
// the shared grant (retry alone, and facet_scan's plain route), or as
// today's statements after facet_scan or facet_positions ran out (their
// OOM route, #329). When the
// file changed to one its WHERE rules out, the second run skips it as a
// statement that found nothing does (#305 R3.4).
func TestRuledOut_FacetRetryAlone(t *testing.T) {
	for _, route := range []string{"retry alone", "facet_scan out of memory", "facet_scan plain", "facet_positions out of memory"} {
		t.Run(route, func(t *testing.T) {
			defer query.SetFoldOffForTest(true)()
			switch route {
			case "retry alone":
				defer query.SetFacetScanOffForTest(true)()
			case "facet_scan plain":
				defer query.SetFacetScanRowsForTest(func(int64) int64 { return 0 })()
				defer query.SetFacetPositionsOffForTest(true)()
			case "facet_positions out of memory":
				defer query.SetFacetScanRowsForTest(func(int64) int64 { return 0 })()
			}
			// trigger is the statement that runs out of memory.
			trigger := func(form string) bool {
				switch route {
				case "facet_scan out of memory", "facet_positions out of memory":
					return form == strings.TrimSuffix(route, " out of memory")
				default:
					return form != "facet_scan"
				}
			}
			run := func(skip bool) any {
				defer query.SetRuleSkipsForTest(skip)()
				e := ruledHours(t, 1_000_000_000, 2)
				hour10, err := e.cat.GetSegment(e.ctx, ruledHourIDs[0])
				if err != nil {
					t.Fatal(err)
				}
				other := filepath.Join(e.dir, "other.parquet")
				copyFile(t, hour10.LocalPath.String, other)
				failed := false
				var forms []string
				defer query.SetFacetStmtHookForTest(func(segment, form string) error {
					if segment != ruledHourIDs[1] {
						return nil
					}
					forms = append(forms, form)
					if failed || !trigger(form) {
						return nil
					}
					failed = true
					if err := e.cat.MarkSegmentRehydrated(e.ctx, segment, catalog.RehydrateUpdate{LocalPath: other, ParquetSHA256: "another"}); err != nil {
						return err
					}
					return errors.New("Out of Memory Error: forced by a test")
				})()
				req := ruledReq(t, "level:error")
				req.Facets = foldFacets
				resp, err := e.exec.Run(e.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				if !failed {
					t.Fatalf("no facet statement ran out of memory on hour 11: %v", forms)
				}
				// The rest of the shared try runs on the file it holds;
				// nothing runs again on the new one.
				again := slices.Index(forms[1:], forms[0]) >= 0
				if strings.HasSuffix(route, " out of memory") {
					again = len(forms) > 1
				}
				if skip && again {
					t.Errorf("hour 11 ran %v after its file changed", forms)
				}
				if !skip && !again {
					t.Errorf("reading every file, hour 11 ran %v: want the statement run again", forms)
				}
				return resp.Facets
			}
			got := run(true)
			want := run(false)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%+v, want %+v", got, want)
			}
		})
	}
}

// Every sealed statement runs with the two planner passes off.
func TestRuledOut_SettingApplied(t *testing.T) {
	e := ruledHours(t, 1_000_000_000, 2)
	var seen []string
	defer query.SetFacetConnHookForTest(func(conn *sql.Conn) {
		var v string
		if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('disabled_optimizers')").Scan(&v); err != nil {
			t.Error(err)
		}
		seen = append(seen, v)
	})()
	defer query.SetFoldOffForTest(true)()
	defer query.SetFacetScanOffForTest(true)()
	req := ruledReq(t, "")
	req.Facets = foldFacets
	if _, err := e.exec.Run(e.ctx, req); err != nil {
		t.Fatal(err)
	}
	if len(seen) == 0 {
		t.Fatal("no sealed facet statement ran")
	}
	for _, v := range seen {
		if v != query.SealedDisabledOptimizers {
			t.Errorf("disabled_optimizers %q, want %q", v, query.SealedDisabledOptimizers)
		}
		// A filter on raw depends on this one (#394): with it on, DuckDB
		// copies a vector's texts for the function that answers the
		// filter, outside memory_limit (TestRawLeaf394_MemoryOfRawFilters
		// measures that).
		if !strings.Contains(v, "statistics_propagation") {
			t.Errorf("disabled_optimizers %q leaves statistics_propagation on", v)
		}
	}
}

// A failed setting fails the request and leaves no instance behind: the
// next request opens one that works.
func TestRuledOut_SettingFails(t *testing.T) {
	e := ruledHours(t, 1_000_000_000, 2)
	restore := query.SetSealedDisabledOptimizersForTest("no_such_pass_305")
	_, err := e.exec.Run(e.ctx, ruledReq(t, ""))
	restore()
	if err == nil || !strings.Contains(err.Error(), "planner passes") {
		t.Fatalf("a failed setting gave %v", err)
	}
	if inUse := e.exec.SealedPoolInUseForTest(); inUse != 0 {
		t.Errorf("%d bytes of the pool still in use", inUse)
	}
	resp, err := e.exec.Run(e.ctx, ruledReq(t, ""))
	if err != nil || len(resp.Events) != 50 {
		t.Fatalf("after: %d events, %v", len(resp.Events), err)
	}
}

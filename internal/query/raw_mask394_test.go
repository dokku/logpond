package query_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #394: every condition on raw of a statement is answered by one call
// of a function in the statement's source, and the clause reads the
// answers as columns. These tests hold every kind of statement to that:
// a filter on raw must give what a filter on other columns that keeps
// the same rows gives.

// maskLine394 is the i-th line of an hour: one in eleven has a message
// that is not in the canonical encoding and is stored whole, and the
// others are split, with a message that the canonical encoding escapes
// in one in seven.
func maskLine394(i int) string {
	if i%11 == 0 {
		return fmt.Sprintf(`{"a":%d,"message":"plain\u0020line %05d needle"}`, i, i)
	}
	message := fmt.Sprintf("m%05d needle", i)
	if i%7 == 0 {
		message += "\tboom \"q\" \x1b[0m"
	}
	return fmt.Sprintf(`{"n":%d,"service":%q,"level":%q,"host":"h%d","message":%s,"k":"v%d"}`,
		i, []string{"api", "web"}[i%2], []string{"info", "warn", "error"}[i%3], i%3, ingest.AppendCanonicalString(nil, message), i%5)
}

// maskEnv394 is two sealed hours and an open one of maskLine394's
// lines, with a pool, so that the match cache is on.
func maskEnv394(t *testing.T) *sealedEnv {
	t.Helper()
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	mk := func(i int) ingest.Event {
		line := maskLine394(i)
		ev, err := ex.Extract([]byte(line))
		if err != nil || ev.RawLine() != line || ev.IsSplit() == (i%11 == 0) {
			t.Fatalf("line %q: split %v: %v", line, ev.IsSplit(), err)
		}
		ev.Source = "default"
		return ev
	}
	e.hour(10, 600, 0, mk)
	e.hour(11, 600, 0, mk)
	e.now = hm(12, 30)
	evs := make([]ingest.Event, 0, 300)
	for i := range 300 {
		ev := mk(i)
		ev.Timestamp = hm(12, 0).Add(time.Duration(i) * time.Second)
		evs = append(evs, ev)
	}
	if err := e.mgr.Flush(e.ctx, evs); err != nil {
		t.Fatal(err)
	}
	e.pool(1_000_000_000, 2)
	return e
}

// maskRows394 is what answers gave, without what tells two requests for
// the same rows apart: the events of each page, each page's facets, the
// other sort's events, the histogram's buckets, the count and each
// export's rows.
func maskRows394(t *testing.T, a map[string]any) map[string]any {
	t.Helper()
	events := func(evs []query.ResultEvent) []string {
		out := make([]string, len(evs))
		for i, ev := range evs {
			out[i] = ev.Timestamp.UTC().Format("15:04:05.000000 ") + ev.Raw
		}
		return out
	}
	out := map[string]any{"count": a["count"]}
	var pages [][]string
	var facets []any
	for _, p := range a["pages"].([]any) {
		resp := p.(query.Response)
		pages = append(pages, events(resp.Events))
		facets = append(facets, resp.Facets)
	}
	out["pages"], out["facets"] = pages, facets
	out["other sort"] = events(a["other sort"].(query.Response).Events)
	h := a["histogram"].(query.HistogramResult)
	out["histogram"] = []any{h.Total, h.Buckets}
	for k, v := range a {
		if strings.HasPrefix(k, "export") {
			pair := v.([]any)
			out[k] = []any{pair[0], events(pair[1].([]query.ResultEvent))}
		}
	}
	return out
}

func TestRawMask394_EveryStatementForm(t *testing.T) {
	e := maskEnv394(t)
	leaf := func(field string, op query.Op, v any) query.Leaf {
		return query.Leaf{Field: field, Op: op, Value: v, CaseSensitive: true}
	}
	and := func(n ...query.Node) query.Node { return query.Group{Op: query.OpAnd, Children: n} }
	or := func(n ...query.Node) query.Node { return query.Group{Op: query.OpOr, Children: n} }
	not := func(n ...query.Node) query.Node { return query.Group{Op: query.OpAnd, Not: true, Children: n} }
	rawAPI, rawError, rawH1 := leaf("raw", query.OpContains, `"service":"api"`), leaf("raw", query.OpContains, `"level":"error"`), leaf("raw", query.OpContains, `"host":"h1"`)
	api, isError, h1 := leaf("service", query.OpEq, "api"), leaf("level", query.OpEq, "error"), leaf("host", query.OpEq, "h1")
	warn := leaf("level", query.OpEq, "warn")
	plain := leaf("message", query.OpStartsWith, "plain line")
	for _, c := range []struct {
		name      string
		raw, same query.Node
		search    string
	}{
		{"one condition", rawAPI, api, ""},
		// Two parts with conditions on raw around one without, whose
		// argument goes inside the fence with the time range's.
		{"two parts of an AND", and(rawAPI, warn, rawH1), and(api, warn, h1), ""},
		{"the same condition twice", and(rawAPI, or(rawAPI, rawError)), api, ""},
		{"an OR with another column", or(rawError, h1), or(isError, h1), ""},
		{"nested", and(or(rawAPI, and(warn, rawH1)), not(rawError)), and(or(api, and(warn, h1)), not(isError)), ""},
		{"negated", not(rawAPI), not(api), ""},
		{"with free text", and(rawH1, warn), and(h1, warn), "m000*"},
		{"starts with, in rest", leaf("raw", query.OpStartsWith, `{"a":`), plain, ""},
		{"starts with, into the message", leaf("raw", query.OpStartsWith, `{"n":7,"service":"web","level":"warn","host":"h1","message":"m00007 needle\tb`),
			and(leaf("message", query.OpStartsWith, "m00007 needle\tb")), ""},
		{"a range", leaf("raw", query.OpGte, `{"n`), not(plain), ""},
		{"a range and a contains", and(leaf("raw", query.OpLt, `{"n`), leaf("raw", query.OpContains, "line 0001")), and(plain, leaf("message", query.OpContains, "line 0001")), ""},
		{"not in with a null", query.Leaf{Field: "raw", Op: query.OpNotIn, Value: []any{maskLine394(22), maskLine394(3), nil}, CaseSensitive: true},
			query.Leaf{Field: "message", Op: query.OpNotIn, Value: []any{"plain line 00022 needle", "m00003 needle", nil}, CaseSensitive: true}, ""},
		{"eq without case", query.Leaf{Field: "raw", Op: query.OpEq, Value: strings.ToUpper(maskLine394(33))}, query.Leaf{Field: "message", Op: query.OpEq, Value: "PLAIN LINE 00033 NEEDLE"}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			req := query.Request{From: hm(10, 0), To: hm(13, 0), Limit: 50, MaxTimeRange: 48 * time.Hour, FacetSampleSize: 48, Search: c.search}
			req.Filter = c.raw
			got := maskRows394(t, answers(t, e, req))
			req.Filter = c.same
			want := maskRows394(t, answers(t, e, req))
			if n := want["count"].([]any)[0].(int64); n == 0 || n == 1500 {
				t.Fatalf("the filter keeps %d of 1500 rows: it tells nothing apart", n)
			}
			for k, w := range want {
				if !reflect.DeepEqual(got[k], w) {
					t.Errorf("%s differs:\n got %+v\nwant %+v", k, got[k], w)
				}
			}
		})
	}
}

// Two filters on raw that differ only in their value must not share
// rows through the match cache: the facet request of one runs first,
// and the count, the histogram and the pages of the other follow.
func TestRawMask394_MatchCacheTellsFiltersApart(t *testing.T) {
	e := maskEnv394(t)
	req := func(f query.Node) query.Request {
		return query.Request{From: hm(10, 0), To: hm(12, 0), Limit: 50, MaxTimeRange: 48 * time.Hour, FacetSampleSize: 48, Filter: f}
	}
	raw := func(v string) query.Node {
		return query.Leaf{Field: "raw", Op: query.OpContains, Value: v, CaseSensitive: true}
	}
	first := req(raw(`"service":"api"`))
	first.Facets = foldFacets
	for range 2 {
		resp, err := e.exec.Run(e.ctx, first)
		if err != nil || len(resp.Events) != 50 {
			t.Fatalf("the first filter: %d events, %v", len(resp.Events), err)
		}
	}
	other := req(raw(`"level":"error"`))
	got := maskRows394(t, answers(t, e, other))
	want := maskRows394(t, answers(t, e, req(query.Leaf{Field: "level", Op: query.OpEq, Value: "error", CaseSensitive: true})))
	for k, w := range want {
		if !reflect.DeepEqual(got[k], w) {
			t.Errorf("%s differs:\n got %+v\nwant %+v", k, got[k], w)
		}
	}
	// And the first again, after the other's rows are held.
	got = maskRows394(t, answers(t, e, req(raw(`"service":"api"`))))
	want = maskRows394(t, answers(t, e, req(query.Leaf{Field: "service", Op: query.OpEq, Value: "api", CaseSensitive: true})))
	for k, w := range want {
		if !reflect.DeepEqual(got[k], w) {
			t.Errorf("the first filter again: %s differs:\n got %+v\nwant %+v", k, got[k], w)
		}
	}
}

// maskSwap394 writes the sealed hour's file again as the statement
// over read_parquet of the old one gives it, as an import of a file
// from elsewhere would hold it.
func maskSwap394(t *testing.T, e *sealedEnv, id, selectSQL string) {
	t.Helper()
	seg, err := e.cat.GetSegment(e.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	path := seg.LocalPath.String
	split394Exec(t, `COPY (`+strings.ReplaceAll(selectSQL, "FILE", `read_parquet('`+path+`')`)+`) TO '`+path+`.new' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)`)
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
}

// A file whose footer tells of shorter lines than it holds was written
// by no Logpond. A filter on raw is given memory for the longest line
// the footer tells of, so the function stops at a longer one and the
// hour is left out, with what is wrong with it, while the others answer.
func TestRawMask394_FalseFooter(t *testing.T) {
	e := maskEnv394(t)
	const id = "202605121000"
	maskSwap394(t, e, id, `SELECT * REPLACE (CASE WHEN line_bytes IS NULL THEN NULL ELSE 12 END::BIGINT AS line_bytes) FROM FILE`)
	req := query.Request{From: hm(10, 0), To: hm(12, 0), Limit: 2000, MaxTimeRange: 48 * time.Hour,
		Filter: query.Leaf{Field: "raw", Op: query.OpContains, Value: `"service":"api"`, CaseSensitive: true}}
	resp, err := e.exec.Run(e.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if why := resp.WrongColumns[id]; why != "a line is longer than its footer says" || len(resp.Events) != 272 {
		t.Errorf("%d events, left out %v", len(resp.Events), resp.WrongColumns)
	}
	for _, ev := range resp.Events {
		if ev.Timestamp.Before(hm(11, 0)) {
			t.Fatalf("an event of the hour left out: %s", ev.Raw)
		}
	}
}

// A column named as the columns the function's answers are read
// through would answer a filter on raw itself. A file that holds one is
// from elsewhere, and searches leave it out.
func TestRawMask394_ReservedColumn(t *testing.T) {
	for _, name := range []string{"__logpond_raw_mask", "__LOGPOND_RAW_0123456789abcdef0123456789abcdef"} {
		t.Run(name, func(t *testing.T) {
			e := maskEnv394(t)
			const id = "202605120800"
			seg, err := e.cat.GetSegment(e.ctx, "202605121000")
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "import.parquet")
			split394Exec(t, `COPY (SELECT * REPLACE ("timestamp" - INTERVAL 2 HOUR AS "timestamp"), '1111111111111111' AS "`+name+`"
				FROM read_parquet('`+seg.LocalPath.String+`')) TO '`+path+`' (FORMAT PARQUET)`)
			if err := e.cat.InsertImportedSegment(e.ctx, catalog.ImportedSegment{ID: id, TimeStart: hm(8, 0), TimeEnd: hm(9, 0),
				RowCount: 600, LocalPath: path, ParquetSHA256: strings.Repeat("0", 64), SchemaVersion: 2}); err != nil {
				t.Fatal(err)
			}
			for _, f := range []query.Node{
				query.Leaf{Field: "raw", Op: query.OpContains, Value: "no line holds this", CaseSensitive: true},
				query.Leaf{Field: "service", Op: query.OpEq, Value: "api", CaseSensitive: true},
			} {
				resp, err := e.exec.Run(e.ctx, query.Request{From: hm(8, 0), To: hm(9, 0), Limit: 50, MaxTimeRange: 48 * time.Hour, Filter: f})
				if err != nil {
					t.Fatal(err)
				}
				if why := resp.WrongColumns[id]; !strings.Contains(why, "has a name that Logpond uses itself") || len(resp.Events) != 0 {
					t.Errorf("%d events, left out %v", len(resp.Events), resp.WrongColumns)
				}
			}
		})
	}
}

// #394: DuckDB computes the function once a row, in a projection of its
// own, and the clause reads its result: no filter holds a call. A call
// in a filter runs once for each condition, behind the clause's other
// conditions. That the function is volatile keeps it where it is
// written (maskSource), and this fails when it stops to.
func TestRawMask394_OneCallARow(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, s := range []string{
		"SET disabled_optimizers = '" + query.SealedDisabledOptimizers + "'",
		`CREATE TEMP TABLE ev AS SELECT 'a message' AS message, '{"message":,"service":"api"}' AS rest, 11 AS message_at, 39 AS line_bytes, 'api' AS service, 'h1' AS host, '{}' AS attributes FROM range(5000)`,
	} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	raw := func(v string) query.Node {
		return query.Leaf{Field: "raw", Op: query.OpContains, Value: v, CaseSensitive: true}
	}
	layout := query.Layout(nil).WithSchema(segments.SchemaVersion2)
	c, err := query.CompileWith(query.Group{Op: query.OpAnd, Children: []query.Node{
		query.Group{Op: query.OpOr, Children: []query.Node{
			query.Leaf{Field: "service", Op: query.OpEq, Value: "api", CaseSensitive: true},
			query.Leaf{Field: "attributes.user", Op: query.OpContains, Value: "u", CaseSensitive: true}}},
		raw(`"message":"a message"`), raw(`"service":"api"`), raw(`a mess`),
	}}, promote.Snapshot{}, layout)
	if err != nil || query.MaskCondsForTest(c) != 3 {
		t.Fatalf("%d conditions: %v", query.MaskCondsForTest(c), err)
	}
	for _, threads := range []int{1, 2} {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET threads = %d", threads)); err != nil {
			t.Fatal(err)
		}
		q := "SELECT count(*) FROM " + query.MaskedForTest("ev", layout, c) + " WHERE " + c.SQL
		var n int
		if err := conn.QueryRowContext(ctx, q, c.Args...).Scan(&n); err != nil || n != 5000 {
			t.Fatalf("%d threads: counted %d: %v", threads, n, err)
		}
		rows, err := conn.QueryContext(ctx, "EXPLAIN "+q, c.Args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan string
		for rows.Next() {
			var key, text string
			if err := rows.Scan(&key, &text); err != nil {
				t.Fatal(err)
			}
			plan += text
		}
		rows.Close()
		// A projection shows the call by the name it is given, and a
		// filter that holds a call shows the call.
		if strings.Contains(plan, duckdb.MaskFunction+"(") || !strings.Contains(plan, "__logpond_raw_mask") || !strings.Contains(plan, " Filter ") {
			t.Errorf("%d threads: the function is not computed in a projection of its own:\n%s", threads, plan)
		}
	}
}

// #394: a page with a filter on raw of a sealed hour that stores the
// message apart picks its rows by their keys and then fetches them, two
// statements where a page with a filter on message runs one. It must
// give the pages a filter on other columns that keeps the same rows
// gives: in the UI's form, the API's and whole, in both directions and
// by another field, page after page, through rows of one timestamp,
// over split and whole rows, and in an imported file. Each statement's
// grant covers its need.
func TestRawMask394_PagesPickRowsFirst(t *testing.T) {
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	mk := func(i int) ingest.Event {
		ev, err := ex.Extract([]byte(maskLine394(i)))
		if err != nil {
			t.Fatal(err)
		}
		ev.Source = "default"
		return ev
	}
	e.hour(10, 600, 0, mk)
	// Seven rows a second, so every page of 37 ends inside a second.
	e.now = hm(11, 30)
	tied := make([]ingest.Event, 0, 600)
	for i := range 600 {
		ev := mk(i)
		ev.Timestamp = hm(11, 0).Add(time.Duration(i/7) * time.Second)
		tied = append(tied, ev)
	}
	if err := e.mgr.Flush(e.ctx, tied); err != nil {
		t.Fatal(err)
	}
	e.now = hm(12, 30)
	if _, err := e.mgr.SealOnce(e.ctx); err != nil {
		t.Fatal(err)
	}
	// Hour 10 again as an imported file, two hours earlier.
	seg, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	imported := filepath.Join(t.TempDir(), "import.parquet")
	split394Exec(t, `COPY (SELECT * REPLACE ("timestamp" - INTERVAL 2 HOUR AS "timestamp") FROM read_parquet('`+seg.LocalPath.String+`')) TO '`+imported+`' (FORMAT PARQUET)`)
	if err := e.cat.InsertImportedSegment(e.ctx, catalog.ImportedSegment{ID: "202605120800", TimeStart: hm(8, 0), TimeEnd: hm(9, 0),
		RowCount: 600, LocalPath: imported, ParquetSHA256: strings.Repeat("0", 64), SchemaVersion: 2}); err != nil {
		t.Fatal(err)
	}
	e.pool(1_000_000_000, 2)

	leaf := func(field string, op query.Op, v any) query.Node {
		return query.Leaf{Field: field, Op: op, Value: v, CaseSensitive: true}
	}
	and := func(n ...query.Node) query.Node { return query.Group{Op: query.OpAnd, Children: n} }
	filters := []struct {
		name      string
		raw, same query.Node
	}{
		{"contains", leaf("raw", query.OpContains, `"service":"api"`), leaf("service", query.OpEq, "api")},
		{"starts with, in rest", leaf("raw", query.OpStartsWith, `{"a":`), leaf("message", query.OpStartsWith, "plain line")},
		{"a range and another column", and(leaf("raw", query.OpGte, `{"n`), leaf("level", query.OpEq, "warn")),
			and(query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{leaf("message", query.OpStartsWith, "plain line")}}, leaf("level", query.OpEq, "warn"))},
	}
	sorts := map[string][]query.SortKey{
		"newest first": nil,
		"oldest first": {{Field: "timestamp", Order: "asc"}},
		"by level":     {{Field: "level", Order: "asc"}, {Field: "timestamp", Order: "desc"}},
	}
	// pages is every page's events, as ids, and the statements run.
	pages := func(t *testing.T, req query.Request, rec *stmts) ([][]string, []query.StmtRecord) {
		t.Helper()
		var out [][]string
		rec.take()
		for i := 0; i < 100; i++ {
			resp, err := e.exec.Run(e.ctx, req)
			if err != nil {
				t.Fatalf("page %d: %v", i, err)
			}
			if len(resp.Unavailable) > 0 || len(resp.TooLarge) > 0 {
				t.Fatalf("page %d: left out %v %v %v", i, resp.Unavailable, resp.WrongColumns, resp.TooLarge)
			}
			ids := make([]string, len(resp.Events))
			for k, ev := range resp.Events {
				ids[k] = ev.ID
			}
			out = append(out, ids)
			if resp.NextCursor == "" {
				return out, rec.take()
			}
			req.Cursor = resp.NextCursor
		}
		t.Fatal("no last page")
		return nil, nil
	}
	rec := recordStmts(t)
	for _, f := range filters {
		for name, sort := range sorts {
			for form, label := range map[query.Form]string{query.FormUI: "ui", query.FormAPI: "api", query.FormFull: "full"} {
				t.Run(f.name+", "+name+", "+label, func(t *testing.T) {
					req := query.Request{From: hm(8, 0), To: hm(12, 0), Limit: 37, MaxTimeRange: 48 * time.Hour, Sort: sort, Form: form, DisplayLimit: 300}
					req.Filter = f.same
					want, _ := pages(t, req, rec)
					req.Filter = f.raw
					got, recs := pages(t, req, rec)
					if len(want) < 3 {
						t.Fatalf("%d pages: nothing follows page 2", len(want))
					}
					if !reflect.DeepEqual(got, want) {
						t.Errorf("pages differ: %d pages against %d", len(got), len(want))
					}
					seen := map[string]bool{}
					for _, r := range recs {
						seen[r.Form] = true
						if r.MemoryLimit < r.Need || r.Threads < 1 {
							t.Errorf("statement %s on %s: grant %d on %d threads for a need of %d", r.Form, r.Segment, r.MemoryLimit, r.Threads, r.Need)
						}
					}
					if !seen["keys"] || !seen["fetch"] || seen["full_row"] {
						t.Errorf("statements %v, want keys and a fetch", seen)
					}
				})
			}
		}
	}

	// The file goes away, or another takes its place, after the keys
	// are read and before the rows are fetched: the hour's rows are
	// left out and the other hours' are the same, as on a page with a
	// filter on another column, which picks its rows first too.
	for _, change := range []string{"evicted", "rehydrated"} {
		for kind, filter := range map[string]query.Node{"raw": filters[0].raw, "another column": filters[0].same} {
			t.Run(change+" between the statements, "+kind, func(t *testing.T) {
				const id = "202605121000"
				before, err := e.cat.GetSegment(e.ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				req := query.Request{From: hm(8, 0), To: hm(12, 0), Limit: 2000, MaxTimeRange: 48 * time.Hour, Filter: filter, Form: query.FormAPI}
				whole, err := e.exec.Run(e.ctx, req)
				if err != nil || len(whole.Unavailable) > 0 {
					t.Fatalf("before: %v, left out %v", err, whole.Unavailable)
				}
				done := false
				var changeErr error
				restore := query.SetSealedStmtDoneHookForTest(func(d query.StmtDone) {
					if d.Segment != id || d.Form != "keys" || done {
						return
					}
					done = true
					if change == "evicted" {
						changeErr = e.cat.ClearLocalFile(e.ctx, id, catalog.StateArchived)
						return
					}
					moved := filepath.Join(t.TempDir(), "rehydrated.parquet")
					split394Exec(t, `COPY (SELECT * FROM read_parquet('`+before.LocalPath.String+`') WHERE "timestamp" < TIMESTAMPTZ '2026-05-12 10:01:00+00') TO '`+moved+`' (FORMAT PARQUET)`)
					changeErr = e.cat.MarkSegmentRehydrated(e.ctx, id, catalog.RehydrateUpdate{LocalPath: moved, RowCount: 240, ParquetSHA256: strings.Repeat("1", 64), SchemaVersion: 2})
				})
				resp, err := e.exec.Run(e.ctx, req)
				restore()
				// The hour's row as it was, for what follows.
				if rerr := e.cat.MarkSegmentRehydrated(e.ctx, id, catalog.RehydrateUpdate{LocalPath: before.LocalPath.String, RowCount: before.RowCount,
					ParquetSHA256: before.ParquetSHA256.String, SchemaVersion: 2}); rerr != nil {
					t.Fatal(rerr)
				}
				if err != nil || !done || changeErr != nil {
					t.Fatalf("the page: %v; changed %v: %v", err, done, changeErr)
				}
				var want, got []string
				for _, ev := range whole.Events {
					if ev.SegmentID != id {
						want = append(want, ev.ID)
					}
				}
				for _, ev := range resp.Events {
					got = append(got, ev.ID)
				}
				if len(want) == len(whole.Events) || !reflect.DeepEqual(got, want) {
					t.Errorf("%d events, want the %d of the other hours, of %d", len(got), len(want), len(whole.Events))
				}
			})
		}
	}
}

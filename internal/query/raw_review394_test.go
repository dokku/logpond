package query_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// What the first review of #394's function found.

// importHour394 adds hour 08 to e: hour 10's file as another writer
// could have left it, its columns replaced as replace says.
func importHour394(t *testing.T, e *sealedEnv, replace string) {
	t.Helper()
	src, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/import.parquet"
	split394Exec(t, `COPY (SELECT * REPLACE ("timestamp" - INTERVAL 2 HOUR AS "timestamp", `+replace+`) FROM read_parquet('`+src.LocalPath.String+`')) TO '`+path+`' (FORMAT PARQUET)`)
	if err := query.CheckImport(e.ctx, segments.Manifest{SchemaVersion: 2, ManifestVersion: 2}, path); err != nil {
		t.Fatal(err)
	}
	sum, _, err := segments.ParquetSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.cat.InsertImportedSegment(e.ctx, catalog.ImportedSegment{ID: "202605120800", TimeStart: hm(8, 0), TimeEnd: hm(9, 0), RowCount: 600, LocalPath: path, ParquetSHA256: sum, SchemaVersion: 2}); err != nil {
		t.Fatal(err)
	}
}

// A file Logpond did not seal can give a row any line_bytes. A filter
// that compares the whole line does not go by it: the row is found
// alone as it is next to another condition, and its line is not
// reported shorter than what was read.
func TestRawReview394_ImportedLengthIsNotTrusted(t *testing.T) {
	e := maskEnv394(t)
	importHour394(t, e, `CASE WHEN "message" = 'm00001 needle' THEN 12 ELSE line_bytes END AS line_bytes`)
	line := maskLine394(1)
	eq := query.Leaf{Field: "raw", Op: query.OpEq, Value: line, CaseSensitive: true}
	never := query.Leaf{Field: "raw", Op: query.OpContains, Value: "never-here"}
	for name, f := range map[string]query.Node{
		"eq":         eq,
		"in":         query.Leaf{Field: "raw", Op: query.OpIn, Value: []any{line, "x"}, CaseSensitive: true},
		"eq or":      query.Group{Op: "or", Children: []query.Node{eq, never}},
		"not not eq": query.Group{Op: "and", Not: true, Children: []query.Node{query.Group{Op: "and", Not: true, Children: []query.Node{eq}}}},
	} {
		resp, err := e.exec.Run(e.ctx, query.Request{From: hm(8, 0), To: hm(8, 59), MaxTimeRange: 48 * time.Hour, Limit: 50, Filter: f})
		if err != nil || len(resp.Events) != 1 || resp.Events[0].Raw != line {
			t.Errorf("%s: %d rows, warnings %v %v, error %v", name, len(resp.Events), resp.WrongColumns, resp.Unavailable, err)
			continue
		}
	}
	// The API's cut goes by the line's length: a length of 12 would
	// leave a line of 80 bytes whole under a limit of 20.
	resp, err := e.exec.Run(e.ctx, query.Request{From: hm(8, 0), To: hm(8, 59), MaxTimeRange: 48 * time.Hour, Limit: 50, Filter: eq, Form: query.FormAPI, DisplayLimit: 20})
	if err != nil || len(resp.Events) != 1 {
		t.Fatalf("%d rows: %v", len(resp.Events), err)
	}
	if ev := resp.Events[0]; ev.Cut.Raw != int64(len(line)) || len(ev.Raw) > 20 {
		t.Errorf("a line of %d bytes cut at 20: %d bytes, said to be %d", len(line), len(ev.Raw), ev.Cut.Raw)
	}
	// Every other row but the one: 599 of 600, by the negation.
	req := sealedReq(t, "", hm(8, 0), hm(8, 59))
	req.Filter = query.Group{Op: "and", Not: true, Children: []query.Node{eq}}
	if n, _, _, _, err := e.exec.Count(e.ctx, req, 0); err != nil || n != 599 {
		t.Errorf("not eq: %d rows: %v", n, err)
	}
}

// searchHours394 is three sealed hours of the same 200 lines, whose
// rest holds text on both sides of the message: hour 9 as a version 1
// file, hour 10 as Logpond sealed it, and hour 8 as a file from
// elsewhere.
func searchHours394(t *testing.T) *sealedEnv {
	t.Helper()
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	for _, h := range []int{9, 10} {
		e.hour(h, 200, 0, func(i int) ingest.Event {
			ev, err := ex.Extract([]byte(searchLine394(i)))
			if err != nil || !ev.IsSplit() {
				t.Fatalf("split %v: %v", ev.IsSplit(), err)
			}
			return ev
		})
	}
	seg, err := e.cat.GetSegment(e.ctx, "202605120900")
	if err != nil {
		t.Fatal(err)
	}
	if err := schema2test.Version1(e.ctx, seg.LocalPath.String); err != nil {
		t.Fatal(err)
	}
	importHour394(t, e, `line_bytes AS line_bytes`)
	e.pool(1_000_000_000, 2)
	return e
}

func searchLine394(i int) string {
	return fmt.Sprintf(`{"n":%d,"tags": [1, 2],"message":"héllo %d","k": 7}`, i, i)
}

// Free text is looked for in the message and in the line around it. A
// split row's rest is the line with the message taken out, so a term
// can be found across the place it was taken from, in text that is in
// no line: `":,"` in `"message":,"k"`. Every reader gives the answer a
// version 1 file's whole line gives, and still finds a term that could
// lie across the place but lies beside it.
func TestRawReview394_SearchDoesNotJoinTheTwoParts(t *testing.T) {
	e := searchHours394(t)
	ex := ingest.NewExtractor(split394Source)
	ev, err := ex.Extract([]byte(searchLine394(1)))
	if err != nil {
		t.Fatal(err)
	}
	for term, want := range map[string]int64{
		`":,"`:        0,   // across the place
		`"e\":,\"k"`:  0,   // across it, with text of both sides
		`", 2],"`:     200, // before it
		`"\"k\": 7"`:  200, // after it
		`"2],\"mes"`:  200, // before it, up to the place
		`*ssage*:,*k`: 0,   // a wildcard across it
		`tag*`:        200, // a wildcard before it
		`héllo`:       200, // in the message
		`"héllo 1\""`: 0,   // the message's own quote is in no part
	} {
		for h, name := range map[int]string{8: "imported", 9: "version 1", 10: "sealed"} {
			if h == 9 && term == `"héllo 1\""` {
				// A version 1 row's line holds the message in its quotes.
				continue
			}
			req := sealedReq(t, "", hm(h, 0), hm(h, 59))
			req.Search = term
			n, _, _, _, err := e.exec.Count(e.ctx, req, 0)
			if err != nil || n != want {
				t.Errorf("%s, %s: %d rows, want %d: %v", term, name, n, want, err)
			}
		}
		live := query.MatchSearch(term, ev)
		if live != (want > 0) || query.PrepareSearch(term).Match(ev) != live {
			t.Errorf("%s: the live tail says %v, prepared %v", term, live, query.PrepareSearch(term).Match(ev))
		}
		if whole := query.MatchSearch(term, ev.WholeLine()); whole != live && term != `"héllo 1\""` {
			t.Errorf("%s: %v on the split event, %v on its whole line", term, live, whole)
		}
	}
}

// An imported file can hold an offset inside a character, which cuts
// its rest into two parts that are no text. Such a row is matched on
// its rest as a whole, and the statement does not fail.
func TestRawReview394_SearchOnAnOffsetInsideACharacter(t *testing.T) {
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	e.hour(10, 200, 0, func(i int) ingest.Event {
		ev, err := ex.Extract([]byte(fmt.Sprintf(`{"n":%d,"é": [1, 2],"message":"m %d","k": 7}`, i, i)))
		if err != nil || !ev.IsSplit() {
			t.Fatalf("split %v: %v", ev.IsSplit(), err)
		}
		return ev
	})
	// Byte 5 of `{"n":0,"é"...` with a one-digit n is inside the é
	// only from offset 9 on; 10 is its second byte.
	importHour394(t, e, `CASE WHEN "message" = 'm 3' THEN 10 ELSE message_at END AS message_at`)
	e.pool(1_000_000_000, 2)
	for term, want := range map[string]int64{`", 2],"`: 200, `":,"`: 1} {
		req := sealedReq(t, "", hm(8, 0), hm(8, 59))
		req.Search = term
		n, _, _, _, err := e.exec.Count(e.ctx, req, 0)
		if err != nil || n != want {
			t.Errorf("%s: %d rows, want %d: %v", term, n, want, err)
		}
	}
}

// A statement's need counts the columns its conditions on raw read,
// and the statement reads those: an hour of whole lines has no message
// to put back, and a prefix or a range that ends before every message
// reads none. Such hours are answered where their version 1 file is.
// An hour that is left out says how large its events are.
func TestRawReview394_NeedCountsWhatTheConditionsRead(t *testing.T) {
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	const whole1, whole2, split = 9, 10, 11
	for _, h := range []int{whole1, whole2, split} {
		pad := strings.Repeat("x", 8<<10)
		if h == split {
			pad = strings.Repeat("x", 26<<10)
		}
		e.hour(h, 2048, 0, func(i int) ingest.Event {
			// An escape Logpond does not write keeps the line whole.
			line := fmt.Sprintf(`{"message":"%d\u003c%s"}`, i, pad)
			if h == split {
				line = fmt.Sprintf(`{"n":%d,"message":"%d %s"}`, i, i, pad)
			}
			ev, err := ex.Extract([]byte(line))
			if err != nil || ev.IsSplit() != (h == split) {
				t.Fatalf("split %v: %v", ev.IsSplit(), err)
			}
			return ev
		})
	}
	seg, err := e.cat.GetSegment(e.ctx, "202605120900")
	if err != nil {
		t.Fatal(err)
	}
	if err := schema2test.Version1(e.ctx, seg.LocalPath.String); err != nil {
		t.Fatal(err)
	}
	limit := limits.DeriveSealedReads(1024)
	e.pool(limit, 1)
	for _, h := range []int{whole1, whole2, split} {
		req := sealedReq(t, "", hm(h, 0), hm(h, 59))
		for _, leaf := range []query.Leaf{
			{Field: "raw", Op: query.OpContains, Value: "xxx", CaseSensitive: true},
			{Field: "raw", Op: query.OpGte, Value: "a"},
			{Field: "raw", Op: query.OpStartsWith, Value: "{"},
		} {
			req.Filter = leaf
			ctx, skipped := query.WithUnavailable(e.ctx)
			n, _, _, _, err := e.exec.Count(ctx, req, 0)
			if err != nil {
				t.Fatal(err)
			}
			too := skipped.TooLarge()
			// Only the split hour's contains reads 26KB messages.
			if reads := h == split && leaf.Op == query.OpContains; !reads && (n != 2048 || len(too) != 0) {
				t.Errorf("hour %d, %s: %d rows, left out %+v", h, leaf.Op, n, too)
			}
			if len(too) > 0 && too[0].EventBytes < 20_000 {
				t.Errorf("hour %d, %s: events of 26KB are reported as %d bytes: %s", h, leaf.Op, too[0].EventBytes, query.TooLargeMessage(too, limit))
			}
		}
	}
	// The split hour's contains is left out here, so the size was seen.
	req := sealedReq(t, "", hm(split, 0), hm(split, 59))
	req.Filter = query.Leaf{Field: "raw", Op: query.OpContains, Value: "xxx", CaseSensitive: true}
	ctx, skipped := query.WithUnavailable(e.ctx)
	if _, _, _, _, err := e.exec.Count(ctx, req, 0); err != nil || len(skipped.TooLarge()) != 1 {
		t.Fatalf("left out %+v: %v", skipped.TooLarge(), err)
	}
}

// A sealed facet statement holds the function once. The clause form of
// facet_positions and fold_positions would hold it in every pass, each
// with a line buffer of its own where the grant counts one a thread,
// so a file too large for the bitmap runs the separate statements.
func TestRawReview394_SealedFacetsHoldTheFunctionOnce(t *testing.T) {
	e := maskEnv394(t)
	defer query.SetFacetScanRowsForTest(func(int64) int64 { return 0 })()
	forms := recordFacetForms(t)
	run := func(filter query.Node) (string, int) {
		t.Helper()
		req := sealedReq(t, "", hm(10, 0), hm(10, 59))
		req.Facets, req.Limit, req.Filter = foldFacets, 40, filter
		forms.take()
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return forms.take(), len(resp.Events)
	}
	raw := query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"}
	other := query.Leaf{Field: "level", Op: query.OpExists}
	if got, n := run(raw); !strings.Contains(got, "fold_positions") || n != 40 {
		t.Fatalf("with the bitmap: %s, %d rows", got, n)
	}
	defer query.SetPositionsMaxRowsForTest(10)()
	if got, n := run(raw); strings.Contains(got, "positions") || n != 40 {
		t.Errorf("a filter on raw in the clause form: %s, %d rows", got, n)
	}
	if got, n := run(other); !strings.Contains(got, "positions") || n != 40 {
		t.Errorf("another filter in the clause form: %s, %d rows", got, n)
	}
}

// countedMatcher394 counts the rows the function is called for.
type countedMatcher394 struct {
	duckdb.LineMatcher
	n *atomic.Int64
}

func (m countedMatcher394) Match(line string, whole bool, out []byte) {
	m.n.Add(1)
	m.LineMatcher.Match(line, whole, out)
}

// On the open hour too a statement calls the function once a row:
// where the search and its facets share a statement that reads the
// rows in several passes, one pass finds the matching rows.
func TestRawReview394_OpenFacetsCallTheFunctionOnceARow(t *testing.T) {
	e := maskEnv394(t)
	defer query.SetFacetScanRowsForTest(func(int64) int64 { return 0 })()
	forms := recordFacetForms(t)
	var calls atomic.Int64
	old := duckdb.LineMatch
	defer func() { duckdb.LineMatch = old }()
	duckdb.LineMatch = func(s string) (duckdb.LineMatcher, error) {
		m, err := old(s)
		return countedMatcher394{m, &calls}, err
	}
	raw := query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"}
	same := query.Leaf{Field: "message", Op: query.OpContains, Value: "needle"}
	run := func(filter query.Node, limit int) query.Response {
		t.Helper()
		req := sealedReq(t, "", hm(12, 0), hm(13, 0))
		req.Facets, req.Limit, req.Filter = foldFacets, limit, filter
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	want := run(same, 40)
	forms.take()
	calls.Store(0)
	got := run(raw, 40)
	if got := forms.take(); !strings.Contains(got, "fold_positions") {
		t.Fatalf("statements %s", got)
	}
	if n := calls.Load(); n != 300 {
		t.Errorf("%d calls on 300 rows", n)
	}
	if len(got.Events) != 40 || !reflect.DeepEqual(got.Facets, want.Facets) {
		t.Errorf("%d rows; facets %+v, want %+v", len(got.Events), got.Facets, want.Facets)
	}
	for i := range got.Events {
		if got.Events[i].Raw != want.Events[i].Raw {
			t.Fatalf("row %d: %s, want %s", i, got.Events[i].Raw, want.Events[i].Raw)
		}
	}
}

// partsMatcher394 is countedMatcher394 that still answers from the
// parts of rest, as the matcher under it does.
type partsMatcher394 struct {
	countedMatcher394
	tried *atomic.Int64
}

func (m partsMatcher394) MatchParts(before, after string, out []byte) bool {
	m.tried.Add(1)
	return m.LineMatcher.(duckdb.PartsMatcher).MatchParts(before, after, out)
}

// A contains whose value is in the rest of a split row's line is
// answered without building the line; one whose value is in the
// message, or in no line, still reads every line, and the rest of only
// a few of them is searched first.
func TestRawReview394_ContainsInRestBuildsNoLine(t *testing.T) {
	e := maskEnv394(t)
	var calls, tried atomic.Int64
	old := duckdb.LineMatch
	defer func() { duckdb.LineMatch = old }()
	duckdb.LineMatch = func(s string) (duckdb.LineMatcher, error) {
		m, err := old(s)
		return partsMatcher394{countedMatcher394{m, &calls}, &tried}, err
	}
	// A sealed hour has 600 rows, 55 of them whole lines, and the open
	// hour 300 with 28: a whole line is compared as it is stored.
	for _, tc := range []struct {
		value                 string
		rows, built, openRows int64
		openBuilt             int64
	}{
		{`"host":"h`, 545, 55, 272, 28},
		{`,"k":"v`, 545, 55, 272, 28},
		{`needle"`, 522, 600, 261, 300},
		{`":,"`, 0, 600, 0, 300},
	} {
		for h := 10; h <= 12; h++ {
			rows, built := tc.rows, tc.built
			if h == 12 {
				rows, built = tc.openRows, tc.openBuilt
			}
			req := sealedReq(t, "", hm(h, 0), hm(h, 59))
			req.Filter = query.Leaf{Field: "raw", Op: query.OpContains, Value: tc.value, CaseSensitive: h == 11}
			calls.Store(0)
			tried.Store(0)
			n, _, _, _, err := e.exec.Count(e.ctx, req, 0)
			if err != nil || n != rows || calls.Load() != built {
				t.Errorf("%s, hour %d: %d rows (want %d), %d lines compared (want %d): %v", tc.value, h, n, rows, calls.Load(), built, err)
			}
			// A value that the rest never holds is looked for there in a
			// few rows of each vector, not in every row.
			if split := int64(545); h != 12 && (tc.built == 55) != (tried.Load() == split) || tc.built != 55 && tried.Load() > built/2 {
				t.Errorf("%s, hour %d: the rest of %d rows was searched, of %d split rows", tc.value, h, tried.Load(), split)
			}
		}
	}
}

// A contains that is answered from the parts of rest gives what the
// whole line gives: for values at, across and beside the place of the
// message, with the line's escapes, in both cases, negated, joined with
// other conditions, and on rows stored whole.
func TestRawReview394_ContainsFromPartsIsTheLinesAnswer(t *testing.T) {
	e := maskEnv394(t)
	values := []string{
		`"message":`, `"message":"`, `"message":"m0`, `:"m00007 needle\tboom`,
		`,"k":"v1`, `","k"`, `needle","k":"v2"}`, `m","k":"v0"`, `\u001b[0m","k"`,
		`"HOST":"H1"`, `"host":"h1"`, `\tboom \"q\"`, `boom \"Q\" `,
		`"level":"warn","host":"h1","message":"m00007 needle\tboom`,
		`plain\u0020line`, `"a":`, `}`, `{"n":`, `"service":"api","level":"info"`,
		`needle`, `M00014`, `"k":"v4"}`, `xyz`, `""`, `:"`, `",`, `":,"k"`, `"message":,`,
	}
	contains := func(line, v string, sensitive bool) bool {
		if !sensitive {
			line, v = strings.ToLower(line), strings.ToLower(v)
		}
		return strings.Contains(line, v)
	}
	type form struct {
		name   string
		filter func(v string, sensitive bool) query.Node
		want   func(line, v string, sensitive bool) bool
	}
	leaf := func(v string, sensitive bool) query.Leaf {
		return query.Leaf{Field: "raw", Op: query.OpContains, Value: v, CaseSensitive: sensitive}
	}
	forms := []form{
		{"contains", func(v string, s bool) query.Node { return leaf(v, s) }, contains},
		{"not", func(v string, s bool) query.Node {
			return query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{leaf(v, s)}}
		}, func(line, v string, s bool) bool { return !contains(line, v, s) }},
		{"and one in rest", func(v string, s bool) query.Node {
			return query.Group{Op: query.OpAnd, Children: []query.Node{leaf(`"level":"`, true), leaf(v, s)}}
		}, func(line, v string, s bool) bool { return contains(line, `"level":"`, true) && contains(line, v, s) }},
		{"or not one in the message", func(v string, s bool) query.Node {
			return query.Group{Op: query.OpOr, Children: []query.Node{
				query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{leaf(`boom`, false)}}, leaf(v, s)}}
		}, func(line, v string, s bool) bool { return !contains(line, `boom`, false) || contains(line, v, s) }},
	}
	for _, h := range []int{10, 12} {
		rows := 600
		if h == 12 {
			rows = 300
		}
		for _, v := range values {
			for _, sensitive := range []bool{true, false} {
				for _, f := range forms {
					var want int64
					for i := range rows {
						if f.want(maskLine394(i), v, sensitive) {
							want++
						}
					}
					req := sealedReq(t, "", hm(h, 0), hm(h, 59))
					req.Filter = f.filter(v, sensitive)
					n, _, _, _, err := e.exec.Count(e.ctx, req, 0)
					if err != nil || n != want {
						t.Errorf("hour %d, %s %s (case sensitive %v): %d rows, the lines give %d: %v", h, f.name, v, sensitive, n, want, err)
					}
				}
			}
		}
	}
}

// A search on a segment that is being sealed runs on the seal's reader,
// whose memory memory_limits.duckdb does not set. Out of memory there,
// the error does not name that setting.
func TestRawReview394_SealingReaderNamesNoOpenLimit(t *testing.T) {
	ctx := context.Background()
	oldLimit := hourFixtureLimit
	defer func() { hourFixtureLimit = oldLimit }()
	hourFixtureLimit = "512MB"
	fx := newHourFixture(t, 0)
	ex := ingest.NewExtractor(split394Source)
	pad := strings.Repeat("a", 28<<10)
	for j := range 13 {
		var batch []ingest.Event
		for i := range 100 {
			ev, err := ex.Extract([]byte(fmt.Sprintf(`{"service":"%d %s","message":"needle"}`, 100*j+i, pad)))
			if err != nil {
				t.Fatal(err)
			}
			ev.Timestamp = hm(13, 10).Add(time.Duration(100*j+i) * time.Millisecond)
			batch = append(batch, ev)
		}
		if err := fx.mgr.Flush(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	fx.clock = hm(14, 5)
	exec := query.NewExecutor(fx.cat, fx.mgr, nil)
	defer exec.Close()
	if err := exec.SetSealedReads(query.SealedReadOptions{Limit: 193_000_000, MaxThreads: 1, Floor: 64_000_000, SpillAllowed: func() bool { return false }}); err != nil {
		t.Fatal(err)
	}
	fx.mgr.SetSealingReads(execGate{exec})
	req := range209
	req.Filter = query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"}
	req.Sort = []query.SortKey{{Field: "service", Order: "asc"}}
	req.Limit = 1000
	reached, release := holdSeal209(fx)
	done := startSeal209(fx)
	select {
	case <-reached:
	case err := <-done:
		t.Fatalf("seal: %v", err)
	case <-time.After(20 * time.Second):
		release()
		t.Fatal("the seal did not start")
	}
	_, err := exec.Run(ctx, req)
	release()
	if serr := <-done; serr != nil {
		t.Fatal(serr)
	}
	var oom *query.OutOfMemoryError
	if !errors.As(err, &oom) || !oom.Open || !oom.Sealing {
		t.Fatalf("the sealing reader's statement: %v", err)
	}
	if msg := err.Error(); strings.Contains(msg, "memory_limits.duckdb") || !strings.Contains(msg, "try again once it is sealed") {
		t.Error(msg)
	}
}

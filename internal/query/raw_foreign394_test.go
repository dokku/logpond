package query_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// rehydrate394 marks sealed hour h as rehydrated, its file where it is.
func rehydrate394(t *testing.T, e *sealedEnv, h int) {
	t.Helper()
	id := fmt.Sprintf("20260512%02d00", h)
	seg, err := e.cat.GetSegment(e.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	sum, _, err := segments.ParquetSHA256(seg.LocalPath.String)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.cat.MarkSegmentRehydrated(e.ctx, id, catalog.RehydrateUpdate{LocalPath: seg.LocalPath.String, ParquetSHA256: sum, SchemaVersion: 2}); err != nil {
		t.Fatal(err)
	}
}

// import394 adds hour to as an import of hour from's file, written
// again by another writer with its times moved.
func import394(t *testing.T, e *sealedEnv, from, to, rows int) {
	t.Helper()
	src, err := e.cat.GetSegment(e.ctx, fmt.Sprintf("20260512%02d00", from))
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/import.parquet"
	split394Exec(t, fmt.Sprintf(`COPY (SELECT * REPLACE ("timestamp" + INTERVAL (%d) HOUR AS "timestamp") FROM read_parquet('%s')) TO '%s' (FORMAT PARQUET)`, to-from, src.LocalPath.String, path))
	if err := query.CheckImport(e.ctx, segments.Manifest{SchemaVersion: 2, ManifestVersion: 2}, path); err != nil {
		t.Fatal(err)
	}
	sum, _, err := segments.ParquetSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.cat.InsertImportedSegment(e.ctx, catalog.ImportedSegment{ID: fmt.Sprintf("20260512%02d00", to), TimeStart: hm(to, 0), TimeEnd: hm(to+1, 0), RowCount: int64(rows), LocalPath: path, ParquetSHA256: sum, SchemaVersion: 2}); err != nil {
		t.Fatal(err)
	}
}

// answers394 is what each kind of request gives for the hour with the
// filter, every kind or those named: its rows, or that the hour was
// left out as too large.
func answers394(t *testing.T, e *sealedEnv, h int, filter query.Node, kinds ...string) map[string]string {
	t.Helper()
	out := map[string]string{}
	say := func(kind string, n int64, too int, err error) {
		switch {
		case err != nil:
			out[kind] = "error: " + err.Error()
		case too > 0:
			out[kind] = "too large"
		default:
			out[kind] = fmt.Sprint(n)
		}
	}
	req := sealedReq(t, "", hm(h, 0), hm(h, 59))
	req.Filter = filter
	page := req
	page.Limit = 50
	for _, kind := range kinds394(kinds) {
		switch kind {
		case "count":
			ctx, skipped := query.WithUnavailable(e.ctx)
			n, _, _, _, err := e.exec.Count(ctx, req, 0)
			say(kind, n, len(skipped.TooLarge()), err)
		case "histogram":
			hist, err := e.exec.Histogram(e.ctx, req)
			say(kind, hist.Total, len(hist.TooLarge), err)
		case "page":
			resp, err := e.exec.Run(e.ctx, page)
			say(kind, int64(len(resp.Events)), len(resp.TooLarge), err)
		case "export":
			rows, err := e.exec.Stream(e.ctx, page, query.StreamAll, func(query.ResultEvent) error { return nil })
			var too *query.TooLargeError
			if errors.As(err, &too) {
				say(kind, 0, 1, nil)
			} else {
				say(kind, int64(rows), 0, err)
			}
		}
	}
	return out
}

func kinds394(kinds []string) []string {
	if len(kinds) == 0 {
		return []string{"count", "histogram", "page", "export"}
	}
	return kinds
}

// An hour of whole lines that came back from the archive or was
// imported is answered where the same file is as Logpond sealed it: at
// the default limits a filter on raw reads its rest alone, as it reads
// raw alone on main. Its footer says that no row is split, and each
// row is checked as it is read (#394 review).
func TestRawForeign394_WholeLineHoursAtTheDefaultLimits(t *testing.T) {
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	const own, rehydrated, imported, rows = 9, 10, 12, 2048
	pad := strings.Repeat("x", 8<<10)
	for _, h := range []int{own, rehydrated} {
		e.hour(h, rows, 0, func(i int) ingest.Event {
			// An escape Logpond does not write keeps the line whole.
			ev, err := ex.Extract([]byte(fmt.Sprintf(`{"message":"%d\u003c%s"}`, i, pad)))
			if err != nil || ev.IsSplit() {
				t.Fatalf("split %v: %v", ev.IsSplit(), err)
			}
			return ev
		})
	}
	import394(t, e, rehydrated, imported, rows)
	rehydrate394(t, e, rehydrated)
	e.pool(limits.DeriveSealedReads(1024), 1)
	for name, filter := range map[string]query.Node{
		"contains":    query.Leaf{Field: "raw", Op: query.OpContains, Value: "xxx", CaseSensitive: true},
		"gte":         query.Leaf{Field: "raw", Op: query.OpGte, Value: "a"},
		"starts with": query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: "{"},
	} {
		want := answers394(t, e, own, filter)
		if want["count"] != fmt.Sprint(rows) || want["histogram"] != fmt.Sprint(rows) {
			t.Fatalf("%s: the hour Logpond sealed: %v", name, want)
		}
		for kind, h := range map[string]int{"rehydrated": rehydrated, "imported": imported} {
			got := answers394(t, e, h, filter)
			for _, form := range []string{"count", "histogram", "page", "export"} {
				if got[form] != want[form] {
					t.Errorf("%s, %s hour, %s: %s, and %s for the hour Logpond sealed", name, kind, form, got[form], want[form])
				}
			}
		}
	}
	for kind, h := range map[string]int{"rehydrated": rehydrated, "imported": imported} {
		if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, fmt.Sprintf("20260512%02d00", h)); err != nil || !claimed {
			t.Errorf("the %s hour is not read as whole lines: %v", kind, err)
		}
	}
}

// A file from elsewhere whose footer says it holds whole lines only,
// and that has split rows: no statement takes a split row's rest for
// its line. The first that meets one fails inside, the file is read as
// any other from elsewhere from then on, and the request is answered.
func TestRawForeign394_FooterThatSaysWholeLinesOfSplitRows(t *testing.T) {
	e := maskEnv394(t)
	import394(t, e, 10, 8, 600)
	const id = "202605120800"
	for name, filter := range map[string]query.Node{
		// In the message, in the rest, and a whole line.
		"contains message": query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"},
		"contains rest":    query.Leaf{Field: "raw", Op: query.OpContains, Value: `"service":"api"`, CaseSensitive: true},
		"starts with":      query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: maskLine394(1)[:30], CaseSensitive: true},
		"eq":               query.Leaf{Field: "raw", Op: query.OpEq, Value: maskLine394(1), CaseSensitive: true},
		"gte":              query.Leaf{Field: "raw", Op: query.OpGte, Value: maskLine394(300)},
	} {
		want := answers394(t, e, 10, filter)
		if want["count"] == "0" || want["count"] != want["histogram"] {
			t.Fatalf("%s: no row of the hour Logpond sealed", name)
		}
		for _, form := range []string{"count", "histogram", "page", "export"} {
			if err := e.exec.ClaimWholeLinesForTest(e.ctx, id); err != nil {
				t.Fatal(err)
			}
			got := answers394(t, e, 8, filter, form)[form]
			if got != want[form] {
				t.Errorf("%s, %s: %s, and %s for the hour Logpond sealed", name, form, got, want[form])
			}
			if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed {
				t.Errorf("%s, %s: the file is still read as whole lines: %v", name, form, err)
			}
		}
	}
}

// The statement that finds the split row runs again once, and the file
// is remembered as one with split rows: the next request runs one
// statement. A request that was cancelled is not run again, and one
// cancelled while it runs again stops.
func TestRawForeign394_SplitFileIsReadAgainOnce(t *testing.T) {
	e := maskEnv394(t)
	import394(t, e, 10, 8, 600)
	const id = "202605120800"
	filter := query.Leaf{Field: "raw", Op: query.OpContains, Value: `"service":"api"`, CaseSensitive: true}
	req := sealedReq(t, "", hm(8, 0), hm(8, 59))
	req.Filter = filter
	want := answers394(t, e, 10, filter, "count")["count"]
	// ran counts with the claim set anew, and returns the statements
	// that ran on the file and the count's error; at is the statement
	// at whose start the request is cancelled, 0 for none.
	ran := func(claim bool, at int) (int, int64, error) {
		t.Helper()
		if claim {
			if err := e.exec.ClaimWholeLinesForTest(e.ctx, id); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(e.ctx)
		defer cancel()
		n := 0
		defer query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
			if r.Segment == id {
				if n++; n == at {
					cancel()
				}
			}
			return nil
		})()
		rows, _, _, _, err := e.exec.Count(ctx, req, 0)
		return n, rows, err
	}
	if n, rows, err := ran(true, 0); err != nil || n != 2 || fmt.Sprint(rows) != want {
		t.Errorf("the count that finds the split row: %d statements, %d rows of %s: %v", n, rows, want, err)
	}
	if n, rows, err := ran(false, 0); err != nil || n != 1 || fmt.Sprint(rows) != want {
		t.Errorf("the count after it: %d statements, %d rows of %s: %v", n, rows, want, err)
	}
	if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed {
		t.Errorf("the file is still read as whole lines: %v", err)
	}
	if n, _, err := ran(true, 1); !errors.Is(err, context.Canceled) || n != 1 {
		t.Errorf("cancelled as its first statement starts: %d statements: %v", n, err)
	}
	if n, _, err := ran(true, 2); !errors.Is(err, context.Canceled) || n != 2 {
		t.Errorf("cancelled as it starts again: %d statements: %v", n, err)
	}
	if n, rows, err := ran(false, 0); err != nil || fmt.Sprint(rows) != want {
		t.Errorf("a count after the cancelled ones: %d statements, %d rows of %s: %v", n, rows, want, err)
	}
}

// An export sends no row twice when it meets the split row. It reads
// the keys of a file's rows with the filter before it sends any of
// them, so the statement that fails has sent nothing and is run again;
// one that had sent rows would fail the export and not run again
// (sealedStmt.again). Either way every row is sent at most once, and
// the export after it sends every row once.
func TestRawForeign394_ExportSendsNoRowTwice(t *testing.T) {
	e := newSealedEnv(t)
	ex := ingest.NewExtractor(split394Source)
	const rows = 20000
	// Whole lines, and one split row at each end of the hour.
	e.hour(10, rows, 0, func(i int) ingest.Event {
		line := fmt.Sprintf(`{"n":%d,"message":"\u006d%05d kept whole"}`, i, i)
		if i == 0 || i == rows-1 {
			line = fmt.Sprintf(`{"n":%d,"message":"m%05d split"}`, i, i)
		}
		ev, err := ex.Extract([]byte(line))
		if err != nil || ev.IsSplit() != (i == 0 || i == rows-1) {
			t.Fatalf("event %d: split %v: %v", i, ev.IsSplit(), err)
		}
		return ev
	})
	import394(t, e, 10, 8, rows)
	e.pool(1_000_000_000, 2)
	const id = "202605120800"
	export := func(order string) (int, error) {
		t.Helper()
		seen := map[string]bool{}
		req := query.Request{From: hm(8, 0), To: hm(9, 30), Limit: rows, MaxTimeRange: 48 * time.Hour,
			Sort:   []query.SortKey{{Field: "timestamp", Order: order}},
			Filter: query.Leaf{Field: "raw", Op: query.OpContains, Value: `"message"`, CaseSensitive: true}}
		_, err := e.exec.Stream(e.ctx, req, query.StreamAll, func(ev query.ResultEvent) error {
			if seen[ev.Raw] {
				t.Errorf("%s was sent twice", ev.Raw)
			}
			seen[ev.Raw] = true
			return nil
		})
		return len(seen), err
	}
	for _, order := range []string{"asc", "desc"} {
		if err := e.exec.ClaimWholeLinesForTest(e.ctx, id); err != nil {
			t.Fatal(err)
		}
		n, err := export(order)
		if err == nil && n != rows {
			t.Errorf("%s: an export that did not fail sent %d of %d rows", order, n, rows)
		}
		t.Logf("%s: the export that meets the split row sent %d rows: %v", order, n, err)
		if n, err := export(order); err != nil || n != rows {
			t.Errorf("%s: the export after it sent %d of %d rows: %v", order, n, rows, err)
		}
	}
}

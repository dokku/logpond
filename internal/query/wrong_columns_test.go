package query_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// madeFiles are files DuckDB does not write, for wrongParquet's sel.
var madeFiles = map[string]func() []byte{
	"no footer":      func() []byte { return []byte("PAR1 this is no footer!!PAR1") },
	"garbage footer": func() []byte { return parquettest.Wrap("", []byte("not a footer")) },
	"deep": func() []byte {
		cols := parquettest.Columns()
		for range 5000 {
			cols = append(cols, parquettest.Column{Name: "g", Children: 1})
		}
		return parquettest.File("", parquettest.Schema{Columns: append(cols, parquettest.Int64("leaf"))})
	},
}

// wrongParquet is the 13:00 hour of mixedFormatEvents as Logpond sealed
// it in row schema version 1, with the columns sel.
func wrongParquet(t *testing.T, sel string) (path, sha string) {
	t.Helper()
	ctx := context.Background()
	_, mgr, cat, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 10, 0, 0, time.UTC))
	if err := mgr.Flush(ctx, mixedFormatEvents(t, 13)); err != nil {
		t.Fatal(err)
	}
	advance(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, "202605121300")
	if err != nil {
		t.Fatal(err)
	}
	// These files are what an older version imported: version 1, with a
	// raw column (#394 seals version 2).
	if err := schema2test.Version1(ctx, seg.LocalPath.String); err != nil {
		t.Fatal(err)
	}
	db, err := duckdb.Open(ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	path = filepath.Join(t.TempDir(), "made.parquet")
	if made, ok := madeFiles[sel]; ok {
		if err := os.WriteFile(path, made(), 0o600); err != nil {
			t.Fatal(err)
		}
		return path, fmt.Sprintf("%x", sha256.Sum256(made()))
	}
	if _, err := db.DB().ExecContext(ctx, fmt.Sprintf("COPY (SELECT %s FROM read_parquet('%s')) TO '%s' (FORMAT parquet)", sel, seg.LocalPath.String, path)); err != nil {
		t.Fatalf("%s: %v", sel, err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, fmt.Sprintf("%x", sha256.Sum256(b))
}

// wrongFixture seals the hour 12 and has the hour 13 imported from a
// file with the columns sel, as an older version stored it. pool turns
// on the pool of memory_limits.sealed_reads.
func wrongFixture(t *testing.T, sel string, pool bool) (*query.Executor, *catalog.Catalog, string) {
	t.Helper()
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	if pool {
		if err := exec.SetSealedReads(query.SealedReadOptions{Limit: 512 << 20, EventSize: 1024, MaxThreads: 2, Floor: 32 << 20, TempDir: t.TempDir()}); err != nil {
			t.Fatal(err)
		}
	}
	advance(time.Date(2026, 5, 12, 12, 10, 0, 0, time.UTC))
	if err := mgr.Flush(ctx, mixedFormatEvents(t, 12)); err != nil {
		t.Fatal(err)
	}
	advance(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	path, sha := wrongParquet(t, sel)
	from := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	if err := cat.InsertImportedSegment(ctx, catalog.ImportedSegment{ID: "202605121300", TimeStart: from, TimeEnd: from.Add(time.Hour),
		RowCount: 6, LocalPath: path, ParquetSHA256: sha, SchemaVersion: 1}); err != nil {
		t.Fatal(err)
	}
	return exec, cat, path
}

func wrongRange() query.Request {
	return query.Request{From: time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		Limit: 100, MaxTimeRange: 24 * time.Hour, MaxTermSortRange: 24 * time.Hour}
}

// #411: a segment whose columns searches cannot read is left out of
// every kind of search as unavailable, with the column named, and the
// other segment's events come back.
func TestWrongColumns_SegmentIsUnavailable(t *testing.T) {
	ctx := context.Background()
	cases := []struct{ name, sel, says string }{
		{"no footer", "no footer", "its footer is damaged"},
		{"garbage footer", "garbage footer", "its footer is damaged"},
		{"nested very deep", "deep", "its columns are nested too deep"},
		{"position column", "*, 1 AS File_Row_Number", `column "file_row_number" has a name that Logpond uses itself`},
		{"timestamp is text", "* REPLACE (timestamp::VARCHAR AS timestamp)", `column "timestamp" is VARCHAR and must be a timestamp`},
		{"timestamp is a number", "* REPLACE (epoch_ms(timestamp) AS timestamp)", `column "timestamp" is BIGINT and must be a timestamp`},
		{"no timestamp", "* EXCLUDE (timestamp)", `column "timestamp" is missing`},
		{"two columns", "* EXCLUDE (source) REPLACE (3 AS timestamp)", `column "timestamp" is INTEGER and must be a timestamp; column "source" is missing`},
	}
	for _, c := range cases {
		for _, pool := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s pool %v", c.name, pool), func(t *testing.T) {
				exec, cat, path := wrongFixture(t, c.sel, pool)
				var fe *query.FileError
				if err := query.CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path); !errors.As(err, &fe) || fe.Wrong != c.says {
					t.Fatalf("the import check says %v", err)
				}
				want := map[string]string{"202605121300": c.says}
				skipped := func(what string, ids []string, wrong map[string]string, err error) {
					t.Helper()
					if err != nil {
						t.Errorf("%s: %v", what, err)
					} else if !reflect.DeepEqual(ids, []string{"202605121300"}) || !reflect.DeepEqual(wrong, want) {
						t.Errorf("%s: unavailable %v, wrong columns %v", what, ids, wrong)
					}
				}
				for name, change := range map[string]func(*query.Request){
					"all":     func(*query.Request) {},
					"filter":  func(r *query.Request) { r.Filter = query.Leaf{Field: "host", Op: query.OpNeq, Value: "zzz"} },
					"search":  func(r *query.Request) { r.Search = "msg" },
					"facets":  func(r *query.Request) { r.Facets = []query.FacetSpec{{Name: "level", Field: "level"}} },
					"sort":    func(r *query.Request) { r.Sort = []query.SortKey{{Field: "service", Order: "asc"}} },
					"by time": func(r *query.Request) { r.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}} },
				} {
					r := wrongRange()
					change(&r)
					resp, err := exec.Run(ctx, r)
					skipped(name, resp.Unavailable, resp.WrongColumns, err)
					if len(resp.Events) != 6 {
						t.Errorf("%s: %d events, want the other segment's 6", name, len(resp.Events))
					}
					for _, ev := range resp.Events {
						if ev.SegmentID != "202605121200" {
							t.Errorf("%s: an event of %s", name, ev.SegmentID)
						}
					}
				}
				for _, what := range []string{"histogram", "histogram with stored counts"} {
					h, err := exec.Histogram(ctx, wrongRange())
					skipped(what, h.Unavailable, h.WrongColumns, err)
					if h.Total != 6 {
						t.Errorf("%s: %d", what, h.Total)
					}
					// An older version could count the file, whose timestamp
					// and level may be fine.
					seg, err := cat.GetSegment(ctx, "202605121300")
					if err != nil {
						t.Fatal(err)
					}
					sc := catalog.SegmentCounts{SHA: seg.ParquetSHA256.String, Rows: 6, Totals: true,
						Entries: []catalog.CountEntry{{Minute: time.Date(2026, 5, 12, 13, 20, 0, 0, time.UTC).Unix() / 60, Level: -1, Count: 6}}}
					if ok, err := cat.StoreSegmentCounts(ctx, "202605121300", sc); err != nil || !ok {
						t.Fatalf("storing counts: %v, %v", ok, err)
					}
				}
				cctx, un := query.WithUnavailable(ctx)
				r := wrongRange()
				r.Search = "msg"
				n, _, _, _, err := exec.Count(cctx, r, 0)
				skipped("count", un.IDs(), un.WrongColumns(), err)
				if n != 6 {
					t.Errorf("count: %d", n)
				}

				for _, limit := range []int{5, 100} {
					r := wrongRange()
					r.Limit = limit
					x, err := exec.PrepareExport(ctx, r)
					if err != nil {
						t.Fatal(err)
					}
					n, err := x.Stream(ctx, query.StreamAll, func(ev query.ResultEvent) error {
						if ev.SegmentID != "202605121200" {
							t.Errorf("exported an event of %s", ev.SegmentID)
						}
						return nil
					})
					if err != nil || n != min(6, limit) || !reflect.DeepEqual(x.Skipped(), []string{"202605121300"}) {
						t.Errorf("export of %d: %d rows, skipped %v, %v", limit, n, x.Skipped(), err)
					}
					x.Close()
				}
				if n, err := exec.Stream(ctx, wrongRange(), query.StreamAll, func(query.ResultEvent) error { return nil }); err != nil || n != 6 {
					t.Errorf("stream: %d, %v", n, err)
				}
			})
		}
	}
}

// #411, #425: a link to an event of such a segment answers that the
// segment cannot be searched, and why: not that the search failed, and
// not that the event is not there.
func TestWrongColumns_EventSaysWhy(t *testing.T) {
	ctx := context.Background()
	plain, _, _ := wrongFixture(t, "*", true)
	resp, err := plain.Run(ctx, wrongRange())
	if err != nil || len(resp.Events) != 12 {
		t.Fatalf("%d events, %v", len(resp.Events), err)
	}
	exec, _, _ := wrongFixture(t, "* EXCLUDE (timestamp)", true)
	for _, ev := range resp.Events {
		got, err := exec.Event(ctx, ev.ID)
		if ev.SegmentID == "202605121200" {
			if err != nil || got.Event.Message != ev.Message {
				t.Errorf("%s: %+v, %v", ev.ID, got.Event, err)
			}
		} else if want := `segment 202605121300 cannot be searched: column "timestamp" is missing`; err == nil || query.PublicMessage(err) != want {
			t.Errorf("%s: %v", ev.ID, err)
		}
	}
}

// #411: files whose columns differ from Logpond's own in ways that
// searches read correctly are neither refused nor skipped, and give the
// same events.
func TestWrongColumns_AcceptedVariations(t *testing.T) {
	ctx := context.Background()
	for name, sel := range map[string]string{
		"as written":       "*",
		"another order":    "raw, attributes, source, host, message, level, service, timestamp",
		"upper-case names": "timestamp AS \"TIMESTAMP\", service AS SERVICE, level AS \"LEVEL\", message AS \"Message\", host AS \"Host\", source AS SOURCE, attributes AS ATTRIBUTES, raw AS RAW",
		"more columns":     "*, 1 AS extra, {'a': [1, 2]} AS nested, 5 AS rest",
		// Every name Logpond's own statements give to something.
		"names Logpond uses":  "*, 'x' AS b, 'x' AS m, 'x' AS r, 'x' AS c, 'x' AS e, 'x' AS f, 'x' AS k, 'x' AS n, 'x' AS t, 'x' AS top, 'x' AS pv, 'x' AS v0, 'x' AS p0, 'x' AS lp_k, 'x' AS lp_b, 'x' AS lp_n, 'x' AS lp_ms, 'x' AS lp_pos, 'x' AS lp_frn, 'x' AS lp_t0, 'x' AS filename, 'x' AS rowid",
		"enum":                "* REPLACE (level::ENUM('debug', 'info', 'warn', 'error') AS level)",
		"JSON as text":        "* REPLACE (attributes::VARCHAR AS attributes)",
		"time without a zone": "* REPLACE (timestamp AT TIME ZONE 'UTC' AS timestamp)",
		"time in nanoseconds": "* REPLACE ((timestamp AT TIME ZONE 'UTC')::TIMESTAMP_NS AS timestamp)",
		// Past the microsecond, which a cast to one would round up.
		"nanoseconds, more digits": "* REPLACE (make_timestamp_ns(epoch_ns(timestamp) + 999) AS timestamp)",
		"nanoseconds with a zone":  "* REPLACE (make_timestamp_ns(epoch_ns(timestamp) + 999)::TIMESTAMPTZ_NS AS timestamp)",
	} {
		t.Run(name, func(t *testing.T) {
			plain, _, _ := wrongFixture(t, "*", true)
			exec, _, path := wrongFixture(t, sel, true)
			if name == "names Logpond uses" {
				// The facets of a large segment, through the rows' positions.
				t.Cleanup(query.SetFoldOffForTest(true))
				t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 2 }))
			}
			if err := query.CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path); err != nil {
				t.Fatal(err)
			}
			for _, search := range []string{"", "msg"} {
				r := wrongRange()
				r.Search = search
				r.Facets = []query.FacetSpec{{Name: "level", Field: "level"}, {Name: "host", Field: "host"}}
				// Before the page, whose matches a histogram reuses.
				gh, err := exec.Histogram(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				if wh, err := plain.Histogram(ctx, r); err != nil || !reflect.DeepEqual(gh.Buckets, wh.Buckets) || gh.Total != 12 {
					t.Errorf("histogram of %q: %v, want %v (%v)", search, gh.Buckets, wh.Buckets, err)
				}
				want, err := plain.Run(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				got, err := exec.Run(ctx, r)
				if err != nil || len(got.Unavailable) != 0 {
					t.Fatalf("unavailable %v, %v", got.Unavailable, err)
				}
				g, w := exportedFields(got.Events), exportedFields(want.Events)
				if len(g) != 12 || !reflect.DeepEqual(g, w) || !reflect.DeepEqual(got.Facets, want.Facets) {
					t.Errorf("search %q: %s\nwant %s", search, clip(g), clip(w))
				}
			}
		})
	}
}

// #411: the text of a warning, and what is left for the disk's.
func TestWrongColumnsMessage(t *testing.T) {
	wrong := map[string]string{"b": "two", "a": "one"}
	if got := query.WrongColumnsMessage(wrong); got != "segment a cannot be searched: one. segment b cannot be searched: two" {
		t.Error(got)
	}
	if got := query.WrongColumnsMessage(nil); got != "" {
		t.Error(got)
	}
	if got := strings.Join(query.ReadableLater([]string{"a", "c"}, wrong), ","); got != "c" {
		t.Error(got)
	}
}

// #411: an imported segment with a column of another type, which an
// import now refuses, goes on returning its events, through every form of
// a page, and a filter, a facet, a sort and a term on the column find
// them too.
func TestWrongColumns_CastWhenAlreadyImported(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		col, expr, typ, shows string
	}{
		{"host", "1.5::DOUBLE", "DOUBLE", "1.5"},
		{"host", "'nan'::DOUBLE", "DOUBLE", "nan"},
		{"host", "true", "BOOLEAN", "true"},
		{"host", "'0b0c1b7e-6b0e-4e0e-9a43-3f1f3b1a2c4d'::UUID", "UUID", "0b0c1b7e-6b0e-4e0e-9a43-3f1f3b1a2c4d"},
		{"host", "encode('h\u00e9')", "BLOB", "h\u00e9"},
		{"host", "'\\xFF'::BLOB", "BLOB", `\xFF`},
		{"host", "'\"a\"'::JSON", "JSON", "a"},
		{"service", "7", "INTEGER", "7"},
		{"level", "3", "INTEGER", "3"},
		{"source", "1.25::DECIMAL(5,2)", "DECIMAL", "1.25"},
		{"message", "encode(message)", "BLOB", "msg"},
		{"message", "7", "INTEGER", "7"},
		{"raw", "raw::JSON", "JSON", ""},
		{"raw", "encode(raw)", "BLOB", "msg"},
		{"host", "{'a': 1}", "STRUCT", `{"a":1}`},
		{"host", "MAP {'a': 1}", "MAP", `{"a":1}`},
		{"message", "[message]", "a list", "msg"},
		{"raw", "[1, 2]", "a list", "[1,2]"},
		{"attributes", "'nan'::DOUBLE", "DOUBLE", ""},
		{"attributes", "{'k': 'v'}", "STRUCT", ""},
		{"attributes", "MAP {'k': 'v'}", "MAP", ""},
		{"attributes", "encode(attributes::VARCHAR)", "BLOB", ""},
	} {
		for _, pool := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s %s pool %v", c.col, c.expr, pool), func(t *testing.T) {
				sel := "* REPLACE (" + c.expr + " AS " + c.col + ")"
				if c.expr == "raw::JSON" {
					sel = "* REPLACE (to_json(raw) AS raw)"
				}
				if c.col == "level" {
					// The facets of a large segment, through the rows' positions.
					t.Cleanup(query.SetFoldOffForTest(true))
					t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 2 }))
				}
				exec, _, path := wrongFixture(t, sel, pool)
				var fe *query.FileError
				if err := query.CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path); !errors.As(err, &fe) || !strings.Contains(fe.Wrong, fmt.Sprintf("column %q is %s and must be", c.col, c.typ)) {
					t.Fatalf("the import check says %v", err)
				}
				run := func(what string, want int, change func(*query.Request)) query.Response {
					t.Helper()
					r := wrongRange()
					change(&r)
					resp, err := exec.Run(ctx, r)
					if err != nil || len(resp.Events) != want || len(resp.Unavailable) != 0 {
						t.Errorf("%s: %d events, want %d, unavailable %v, %v", what, len(resp.Events), want, resp.Unavailable, err)
					}
					return resp
				}
				for form, name := range map[query.Form]string{query.FormFull: "full", query.FormAPI: "API", query.FormUI: "UI"} {
					run(name, 12, func(r *query.Request) { r.Form, r.DisplayLimit = form, 4096 })
				}
				run("facets", 12, func(r *query.Request) {
					r.Facets = []query.FacetSpec{{Name: "level", Field: "level"}, {Name: "k", Field: "attributes.k"}}
				})
				run("absent attribute", 12, func(r *query.Request) { r.Filter = query.Leaf{Field: "attributes.none", Op: query.OpNeq, Value: "x"} })
				if c.col != "attributes" && c.shows != "" {
					n := 6
					if c.shows == "msg" {
						n = 12
					}
					resp := run("filter", n, func(r *query.Request) { r.Filter = query.Leaf{Field: c.col, Op: query.OpContains, Value: c.shows} })
					if n == 6 {
						run("equal", n, func(r *query.Request) { r.Filter = query.Leaf{Field: c.col, Op: query.OpEq, Value: c.shows} })
					}
					if c.col == "host" && len(resp.Events) > 0 && resp.Events[0].Host.String != c.shows {
						t.Errorf("host is %q, want %q", resp.Events[0].Host.String, c.shows)
					}
				}
				if c.col == "attributes" && (strings.HasPrefix(c.expr, "{") || strings.HasPrefix(c.expr, "MAP")) {
					run("nested attribute", 6, func(r *query.Request) { r.Filter = query.Leaf{Field: "attributes.k", Op: query.OpEq, Value: "v"} })
				}
				if h, err := exec.Histogram(ctx, wrongRange()); err != nil || h.Total != 12 {
					t.Errorf("histogram: %v, %v", h.Total, err)
				}
				if n, err := exec.Stream(ctx, wrongRange(), query.StreamAll, func(query.ResultEvent) error { return nil }); err != nil || n != 12 {
					t.Errorf("stream: %d, %v", n, err)
				}
				x, err := exec.PrepareExport(ctx, wrongRange())
				if err != nil {
					t.Fatal(err)
				}
				defer x.Close()
				if n, err := x.Stream(ctx, query.StreamAll, func(query.ResultEvent) error { return nil }); err != nil || n != 12 || len(x.Skipped()) != 0 {
					t.Errorf("export: %d, skipped %v, %v", n, x.Skipped(), err)
				}
			})
		}
	}
}

// #411: a version 2 file has what each form of a page reads, line_bytes
// included, and one that has not is refused and skipped.
func TestWrongColumns_Version2(t *testing.T) {
	ctx := context.Background()
	const v2 = "* EXCLUDE (raw), raw AS rest, NULL::INTEGER AS message_at"
	for name, c := range map[string]struct{ sel, says string }{
		"right":      {v2 + ", NULL::INTEGER AS line_bytes", ""},
		"upper case": {"* EXCLUDE (raw), raw AS REST, NULL::INTEGER AS MESSAGE_AT, NULL::BIGINT AS LINE_BYTES", ""},
		// #394: integers the reader has no room for are read as none.
		"values out of range":     {"* EXCLUDE (raw), raw AS rest, 18446744073709551615::UBIGINT AS message_at, 18446744073709551615::UBIGINT AS line_bytes", ""},
		"no line_bytes":           {v2, `column "line_bytes" is missing`},
		"line_bytes is text":      {v2 + ", 'x' AS line_bytes", `column "line_bytes" is VARCHAR and must be an integer`},
		"line_bytes is a decimal": {v2 + ", 1.5::DOUBLE AS line_bytes", `column "line_bytes" is DOUBLE and must be an integer`},
		"no message_at":           {"* EXCLUDE (raw), raw AS rest, 1 AS line_bytes", `column "message_at" is missing`},
		"message_at is text":      {"* EXCLUDE (raw), raw AS rest, 'x' AS message_at, 1 AS line_bytes", `column "message_at" is VARCHAR and must be an integer`},
	} {
		t.Run(name, func(t *testing.T) {
			exec, _, path := wrongFixture(t, c.sel, true)
			err := query.CheckImport(ctx, segments.Manifest{SchemaVersion: 2}, path)
			var fe *query.FileError
			if c.says == "" && err != nil || c.says != "" && (!errors.As(err, &fe) || fe.Wrong != c.says) {
				t.Errorf("the import check says %v", err)
			}
			want := 12
			if c.says != "" {
				want = 6
			}
			for _, form := range []query.Form{query.FormFull, query.FormAPI, query.FormUI} {
				for _, term := range []string{"", "msg"} {
					r := wrongRange()
					r.Form, r.DisplayLimit, r.Search = form, 4096, term
					resp, err := exec.Run(ctx, r)
					if err != nil || len(resp.Events) != want || resp.WrongColumns["202605121300"] != c.says {
						t.Errorf("form %v, term %q: %d events, want %d, %v, %v", form, term, len(resp.Events), want, resp.WrongColumns, err)
					}
				}
			}
		})
	}
}

// #411: an imported segment without a text column or attributes goes on
// returning its events. Every filter, facet, term and page gives what it
// gives for the same file with NULL in that column.
func TestWrongColumns_MissingIsNull(t *testing.T) {
	ctx := context.Background()
	for _, col := range []string{"service", "level", "message", "host", "source", "attributes", "raw"} {
		for _, pool := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s pool %v", col, pool), func(t *testing.T) {
				if pool {
					// The facets of a large segment, through the rows' positions.
					t.Cleanup(query.SetFoldOffForTest(true))
					t.Cleanup(query.SetFacetScanRowsForTest(func(int64) int64 { return 2 }))
				}
				null, _, _ := wrongFixture(t, "* REPLACE (NULL::VARCHAR AS "+col+")", pool)
				exec, _, path := wrongFixture(t, "* EXCLUDE ("+col+")", pool)
				var fe *query.FileError
				if err := query.CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path); !errors.As(err, &fe) || fe.Wrong != fmt.Sprintf("column %q is missing", col) {
					t.Fatalf("the import check says %v", err)
				}
				field := col
				if col == "attributes" {
					field = "attributes.k"
				}
				leaf := func(op query.Op, v any) query.Node { return query.Leaf{Field: field, Op: op, Value: v} }
				not := func(n query.Node) query.Node {
					return query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{n}}
				}
				term := query.Leaf{Op: query.OpSearch, Value: "msg"}
				filters := map[string]query.Node{
					"none": nil, "eq": leaf(query.OpEq, "x"), "neq": leaf(query.OpNeq, "x"), "in": leaf(query.OpIn, []any{"x", "y"}),
					"not in": leaf(query.OpNotIn, []any{"x", "y"}), "contains": leaf(query.OpContains, "x"), "starts": leaf(query.OpStartsWith, "x"),
					"gt": leaf(query.OpGt, "1"), "exists": leaf(query.OpExists, nil), "not eq": not(leaf(query.OpEq, "x")),
					"not contains": not(leaf(query.OpContains, "x")), "not exists": not(leaf(query.OpExists, nil)), "term": term, "not term": not(term),
				}
				for name, n := range filters {
					for _, form := range []query.Form{query.FormFull, query.FormAPI, query.FormUI} {
						r := wrongRange()
						r.Filter, r.Form, r.DisplayLimit = n, form, 4096
						r.Facets = []query.FacetSpec{{Name: "col", Field: field}, {Name: "service", Field: "service"}}
						if col == "message" || col == "raw" {
							r.Facets = r.Facets[1:]
						}
						want, werr := null.Run(ctx, r)
						got, gerr := exec.Run(ctx, r)
						if werr != nil || gerr != nil {
							if werr == nil || gerr == nil || werr.Error() != gerr.Error() {
								t.Errorf("%s: %v, want %v", name, gerr, werr)
							}
							continue
						}
						if len(got.Unavailable) != 0 || !reflect.DeepEqual(exportedFields(got.Events), exportedFields(want.Events)) || !reflect.DeepEqual(got.Facets, want.Facets) {
							t.Errorf("%s, form %v: %d events, facets %v, want %d, %v; unavailable %v", name, form, len(got.Events), got.Facets, len(want.Events), want.Facets, got.Unavailable)
						}
						if name == "none" && len(got.Events) != 12 {
							t.Errorf("form %v: %d events", form, len(got.Events))
						}
					}
					r := wrongRange()
					r.Filter = n
					wh, werr := null.Histogram(ctx, r)
					gh, gerr := exec.Histogram(ctx, r)
					if (werr == nil) != (gerr == nil) || !reflect.DeepEqual(gh.Buckets, wh.Buckets) {
						t.Errorf("%s: histogram %v, %v, want %v, %v", name, gh.Total, gerr, wh.Total, werr)
					}
					wn, _, _, _, werr := null.Count(ctx, r, 0)
					gn, _, _, _, gerr := exec.Count(ctx, r, 0)
					if (werr == nil) != (gerr == nil) || wn != gn {
						t.Errorf("%s: count %d, %v, want %d, %v", name, gn, gerr, wn, werr)
					}
				}
			})
		}
	}
}

// #411: a segment whose file is put right in place is read as it is now,
// whether it was skipped, cast or filled in before.
func TestWrongColumns_RepairedInPlace(t *testing.T) {
	ctx := context.Background()
	// The rows the other way round, so that a position kept from the file
	// before shows.
	good, _ := wrongParquet(t, "*")
	db, err := duckdb.Open(ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, fmt.Sprintf("COPY (SELECT * FROM read_parquet('%s') ORDER BY timestamp DESC, message DESC) TO '%s.new' (FORMAT parquet)", good, good)); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	plain, _, _ := wrongFixture(t, "*", true)
	term := wrongRange()
	term.Search = `"msg 0 at"`
	// With facets the search keeps the positions of what it finds, which
	// the one without them reads.
	facets := term
	facets.Facets = []query.FacetSpec{{Name: "host", Field: "host", CardinalityCap: 50}}
	messages := func(resp query.Response) []string {
		var out []string
		for _, ev := range resp.Events {
			out = append(out, ev.Message.String)
		}
		sort.Strings(out)
		return out
	}
	want, err := plain.Run(ctx, term)
	if err != nil || len(want.Events) == 0 || len(want.Events) == 12 {
		t.Fatalf("%d events, %v", len(want.Events), err)
	}
	b, err := os.ReadFile(good + ".new")
	if err != nil {
		t.Fatal(err)
	}
	for _, sel := range []string{"* REPLACE (encode(host) AS host)", "* EXCLUDE (raw)", "* REPLACE (timestamp::VARCHAR AS timestamp)", "garbage footer"} {
		exec, _, path := wrongFixture(t, sel, true)
		r := wrongRange()
		r.Filter = query.Leaf{Field: "host", Op: query.OpNeq, Value: "zzz"}
		for _, r := range []query.Request{r, facets} {
			if _, err := exec.Run(ctx, r); err != nil {
				t.Fatalf("%s: %v", sel, err)
			}
		}
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, time.Now(), time.Now().Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, term)
		if err != nil || !slices.Equal(messages(got), messages(want)) {
			t.Errorf("%s, put right: %q with the term, want %q, %v", sel, messages(got), messages(want), err)
		}
		for _, search := range []string{"", "msg"} {
			r.Search = search
			resp, err := exec.Run(ctx, r)
			if err != nil || len(resp.Events) != 12 || len(resp.Unavailable) != 0 {
				t.Errorf("%s, put right: %d events, unavailable %v, %v", sel, len(resp.Events), resp.Unavailable, err)
			}
		}
	}
}

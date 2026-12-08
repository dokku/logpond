package query_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Attribute promotion (#77): a promoted field is read from its column on
// segments sealed with it and from the attributes JSON everywhere else
// (segments sealed before it was promoted, the active segment). Both
// must match the same rows, facet the same values, and agree with the
// live-tail matcher.

var promotedFields = []promote.Field{
	{Name: "attributes.status", Type: promote.TypeNumber},
	{Name: "attributes.http.method", Type: promote.TypeString},
	{Name: "attributes.ok", Type: promote.TypeBool},
}

// promotedAttrs is one window's attributes, as ingest decodes them
// (json.Number for numbers). Values cover lenient coercion: numeric
// strings, a float that equals an integer, text that is not a number,
// JSON null, missing keys, and bool-looking strings.
var promotedAttrs = []string{
	`{"status": 200, "http": {"method": "GET"}, "ok": true}`,
	`{"status": "404", "http": {"method": "post"}, "ok": "false"}`,
	`{"status": 500.0, "http": {"method": "GET"}, "ok": "TRUE"}`,
	`{"status": "abc", "http": {"method": 5}, "ok": 1}`,
	`{"status": null, "http": {}, "ok": "yes"}`,
	`{"http": {"method": "DELETE"}}`,
	`{"status": " 503 ", "ok": false}`,
	`{"status": 1e3, "http": {"method": null}, "ok": null}`,
	`{"status": true, "http": "flat", "ok": "False"}`,
	`{"status": {"code": 200}, "ok": [true]}`,
}

func promotedEvents(t *testing.T, hour int) []ingest.Event {
	t.Helper()
	out := make([]ingest.Event, 0, len(promotedAttrs))
	for i, a := range promotedAttrs {
		dec := json.NewDecoder(strings.NewReader(a))
		dec.UseNumber()
		var attrs map[string]any
		if err := dec.Decode(&attrs); err != nil {
			t.Fatalf("decode %s: %v", a, err)
		}
		ts := time.Date(2026, 5, 12, hour, 15+i, 0, 0, time.UTC).Format(time.RFC3339Nano)
		out = append(out, mkEvent(t, ts, "api", "info", fmt.Sprintf("row %d", i), attrs))
	}
	return out
}

type promotedFixture struct {
	exec   *query.Executor
	set    *promote.Set
	events []ingest.Event // one window's events
	cat    *catalog.Catalog
}

// newPromotedFixture writes the same events into three windows: 11:00
// sealed before any promotion, 12:00 sealed after the fields were
// promoted, and 13:00 left active.
func newPromotedFixture(t *testing.T) promotedFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 11, 10, 0, 0, time.UTC)
	set := promote.NewSet(nil)
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Now:         func() time.Time { return clock },
		Promoted:    set,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	for _, hour := range []int{11, 12, 13} {
		clock = time.Date(2026, 5, 12, hour, 10, 0, 0, time.UTC)
		if hour == 13 {
			// The 12:00 window is still active here; it seals with
			// the fields promoted, though its rows arrived before.
			set.Store(promotedFields)
		}
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatalf("seal: %v", err)
		}
		if err := mgr.Flush(ctx, promotedEvents(t, hour)); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}

	wantCols := map[string]int{"202605121100": 0, "202605121200": len(promotedFields)}
	for id, want := range wantCols {
		seg, err := cat.GetSegment(ctx, id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if seg.State != catalog.StateSealed {
			t.Fatalf("segment %s state %s, want sealed", id, seg.State)
		}
		if got := promotedColumns(t, seg.LocalPath.String); len(got) != want {
			t.Fatalf("segment %s promoted columns %v, want %d", id, got, want)
		}
	}

	exec := query.NewExecutor(cat, mgr, nil)
	exec.SetPromoted(set)
	return promotedFixture{exec: exec, set: set, events: promotedEvents(t, 11), cat: cat}
}

// promotedColumns lists the attributes.* columns and their types in a
// sealed file.
func promotedColumns(t *testing.T, path string) map[string]string {
	t.Helper()
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer conn.Close()
	rows, err := conn.DB().QueryContext(ctx, fmt.Sprintf("SELECT name, type FROM parquet_schema('%s')", path))
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name string
		var typ *string
		if err := rows.Scan(&name, &typ); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(name, "attributes.") && typ != nil {
			out[name] = *typ
		}
	}
	return out
}

func parseFilter(t *testing.T, q string) query.Node {
	t.Helper()
	res, err := parser.Parse(q)
	if err != nil {
		t.Fatalf("parse %q: %v", q, err)
	}
	return res.Filter
}

var allWindows = query.Request{
	From:         time.Date(2026, 5, 12, 11, 0, 0, 0, time.UTC),
	To:           time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
	Limit:        1000,
	MaxTimeRange: 24 * time.Hour,
}

// rowsBySegment runs q over all three windows and returns, per segment,
// the sorted messages ("row N") it matched.
func rowsBySegment(t *testing.T, exec *query.Executor, q string) map[string][]string {
	t.Helper()
	req := allWindows
	req.Filter = parseFilter(t, q)
	resp, err := exec.Run(context.Background(), req)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	out := map[string][]string{"202605121100": {}, "202605121200": {}, "202605121300": {}}
	for _, ev := range resp.Events {
		out[ev.SegmentID] = append(out[ev.SegmentID], ev.Message.String)
	}
	for k := range out {
		sort.Strings(out[k])
	}
	return out
}

func TestPromoted_MixedSegmentsMatchTheSameRows(t *testing.T) {
	fx := newPromotedFixture(t)
	snap := fx.set.Snapshot()
	cases := []struct {
		q    string
		want []int // matching row indexes in promotedAttrs
		// live, when set, is what the live-tail matcher matches. Search
		// negates a predicate with SQL NOT, under which a row without a
		// value stays unmatched; Match negates in Go and keeps it. That
		// difference predates promotion and applies to every field.
		live []int
	}{
		// number: lenient coercion, "404" and 500.0 and " 503 " and
		// 1e3 are numbers; "abc", true, an object and null are not.
		{"@status:200", []int{0}, nil},
		{"@status:404", []int{1}, nil},
		{"@status:500", []int{2}, nil},
		{`@status:"500"`, []int{2}, nil},
		{"@status:1000", []int{7}, nil},
		{"@status:abc", nil, nil},
		{"@status:[400 TO 599]", []int{1, 2, 6}, nil},
		{"@status:>=1000", []int{7}, nil},
		{"@status:>abc", nil, nil},
		{"@status:*", []int{0, 1, 2, 6, 7}, nil},
		{"-@status:*", []int{3, 4, 5, 8, 9}, nil},
		{"-@status:200", []int{1, 2, 6, 7}, []int{1, 2, 3, 4, 5, 6, 7, 8, 9}},
		{"@status:(200 OR 404 OR abc)", []int{0, 1}, nil},
		{"-@status:(200 OR 404)", []int{2, 6, 7}, []int{2, 3, 4, 5, 6, 7, 8, 9}},
		// contains / starts_with compare the text form.
		{"@status:5*", []int{2}, nil},
		{"@status:*bc*", []int{3}, nil},
		// string: the text form, case-insensitive; a JSON number is text.
		{"@http.method:get", []int{0, 2}, nil},
		{"@http.method:5", []int{3}, nil},
		{"@http.method:*", []int{0, 1, 2, 3, 5}, nil},
		{"@http.method:(post OR delete)", []int{1, 5}, nil},
		{"-@http.method:get", []int{1, 3, 5}, []int{1, 3, 4, 5, 6, 7, 8, 9}},
		// bool: "true"/"false" in any case; 1, "yes" and [true] are not.
		{"@ok:true", []int{0, 2}, nil},
		{"@ok:false", []int{1, 6, 8}, nil},
		{`@ok:"FALSE"`, []int{1, 6, 8}, nil},
		{"@ok:maybe", nil, nil},
		{"@ok:*", []int{0, 1, 2, 6, 8}, nil},
		{"@status:>300 @ok:true", []int{2}, nil},
		{"@status:404 OR @ok:true", []int{0, 1, 2}, nil},
	}
	rowNames := func(idx []int) []string {
		out := []string{}
		for _, i := range idx {
			out = append(out, fmt.Sprintf("row %d", i))
		}
		sort.Strings(out)
		return out
	}
	for _, tc := range cases {
		t.Run(tc.q, func(t *testing.T) {
			want := rowNames(tc.want)
			wantLive := want
			if tc.live != nil {
				wantLive = rowNames(tc.live)
			}
			got := rowsBySegment(t, fx.exec, tc.q)
			for seg, rows := range got {
				if !reflect.DeepEqual(rows, want) {
					t.Errorf("segment %s matched %v, want %v", seg, rows, want)
				}
			}
			// Live tail matches the same events.
			node := parseFilter(t, tc.q)
			live := []string{}
			for _, ev := range fx.events {
				if query.MatchWith(node, ev, snap) {
					live = append(live, ev.Message)
				}
			}
			sort.Strings(live)
			if !reflect.DeepEqual(live, wantLive) {
				t.Errorf("MatchWith matched %v, want %v", live, wantLive)
			}
		})
	}
}

// Without promotion every segment reads the attributes JSON, so the
// promoted column on the 12:00 segment is ignored and the unpromoted
// text semantics apply everywhere ("500" does not equal 500.0).
func TestPromoted_RemovedFieldFallsBackToJSON(t *testing.T) {
	fx := newPromotedFixture(t)
	fx.set.Store(nil)
	got := rowsBySegment(t, fx.exec, "@status:500")
	for seg, rows := range got {
		if len(rows) != 0 {
			t.Errorf("segment %s matched %v, want none (500.0 is text \"500.0\")", seg, rows)
		}
	}
	got = rowsBySegment(t, fx.exec, "@status:404")
	for seg, rows := range got {
		if !reflect.DeepEqual(rows, []string{"row 1"}) {
			t.Errorf("segment %s matched %v, want [row 1]", seg, rows)
		}
	}
}

// A segment whose column has a different type than the current
// configuration (the field was re-promoted with another type) reads
// the JSON instead of the column.
func TestPromoted_TypeChangeIgnoresOldColumn(t *testing.T) {
	fx := newPromotedFixture(t)
	fx.set.Store([]promote.Field{{Name: "attributes.status", Type: promote.TypeString}})
	got := rowsBySegment(t, fx.exec, "@status:abc")
	for seg, rows := range got {
		if !reflect.DeepEqual(rows, []string{"row 3"}) {
			t.Errorf("segment %s matched %v, want [row 3]", seg, rows)
		}
	}
}

func TestPromoted_CompileUsesColumnWhenPresent(t *testing.T) {
	snap := promote.NewSnapshot(promotedFields)
	node := parseFilter(t, "@status:>300 @http.method:get @ok:true @other:1")
	withCol, err := query.CompileWith(node, snap, query.Layout{
		"attributes.status":      "DOUBLE",
		"attributes.http.method": "VARCHAR",
		"attributes.ok":          "VARCHAR", // wrong type: not used
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"attributes.status" > ?`, `LOWER("attributes.http.method") = LOWER(?)`, `WHEN 'true' THEN true`, `json_extract_string(attributes, '$.other')`} {
		if !strings.Contains(withCol.SQL, want) {
			t.Errorf("SQL %s missing %s", withCol.SQL, want)
		}
	}
	without, err := query.CompileWith(node, snap, nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(without.SQL, `"attributes.`) {
		t.Errorf("SQL without layout reads a column: %s", without.SQL)
	}
	if !reflect.DeepEqual(withCol.Args, without.Args) {
		t.Errorf("args differ: %v vs %v", withCol.Args, without.Args)
	}
}

// Facets and value suggestions on a promoted field count the same
// values on each kind of segment, rendered the same way.
func TestPromoted_FacetsAgreeAcrossSegments(t *testing.T) {
	fx := newPromotedFixture(t)
	ctx := context.Background()
	want := map[string]map[string]int64{
		"attributes.status":      {"200": 1, "404": 1, "500": 1, "503": 1, "1000": 1},
		"attributes.http.method": {"GET": 2, "post": 1, "5": 1, "DELETE": 1},
		"attributes.ok":          {"true": 2, "false": 3},
	}
	for _, hour := range []int{11, 12, 13} {
		req := allWindows
		req.From = time.Date(2026, 5, 12, hour, 0, 0, 0, time.UTC)
		req.To = req.From.Add(time.Hour - time.Second)
		for field := range want {
			req.Facets = append(req.Facets, query.FacetSpec{Name: field, Field: field, CardinalityCap: 50})
		}
		resp, err := fx.exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("hour %d: %v", hour, err)
		}
		for field, values := range want {
			got := map[string]int64{}
			for _, v := range resp.Facets[field].Values {
				got[v.Value] = v.Count
			}
			if !reflect.DeepEqual(got, values) {
				t.Errorf("hour %d facet %s = %v, want %v", hour, field, got, values)
			}
		}
	}
}

// A range spanning the column segment, the JSON segment and the active
// segment counts all three, through Count and Histogram as well.
func TestPromoted_CountAndHistogramSpanBothFormats(t *testing.T) {
	fx := newPromotedFixture(t)
	ctx := context.Background()
	req := allWindows
	req.Filter = parseFilter(t, "@status:[400 TO 599]")
	n, exact, _, _, err := fx.exec.Count(ctx, req, 0)
	if err != nil {
		t.Fatal(err)
	}
	if n != 9 || !exact {
		t.Errorf("count = %d (exact %v), want 9", n, exact)
	}
	h, err := fx.exec.Histogram(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if h.Total != 9 {
		t.Errorf("histogram total = %d, want 9", h.Total)
	}
	var streamed int
	if _, err := fx.exec.Stream(ctx, req, query.StreamAll, func(query.ResultEvent) error {
		streamed++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if streamed != 9 {
		t.Errorf("stream sent %d rows, want 9", streamed)
	}
}

// Promoted values stay inside attributes, so results still show them.
func TestPromoted_AttributesKeepPromotedValues(t *testing.T) {
	fx := newPromotedFixture(t)
	req := allWindows
	req.Filter = parseFilter(t, "@status:200")
	resp, err := fx.exec.Run(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Events) != 3 {
		t.Fatalf("got %d events, want 3", len(resp.Events))
	}
	for _, ev := range resp.Events {
		if !strings.Contains(ev.Attributes, `"status":200`) {
			t.Errorf("segment %s attributes %s lost status", ev.SegmentID, ev.Attributes)
		}
	}
}

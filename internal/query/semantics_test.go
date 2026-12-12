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
	"github.com/dokku/logpond/internal/segments"
)

// Search and live tail must return the same rows for the same filter
// (#94, #95). Every query here runs through SQL on a segment sealed
// before promotion (JSON), a segment sealed with promoted columns, the
// active segment, and the live-tail matcher, and all four must agree.
// Each query is also run negated, which must return exactly the rows
// the query does not: a row without the field matches a negated filter.

var semanticsPromoted = []promote.Field{
	{Name: "attributes.status", Type: promote.TypeNumber},
	{Name: "attributes.method", Type: promote.TypeString},
}

// semanticsRows covers missing core fields (service, level and host
// are empty, stored as NULL), missing attributes, explicit JSON nulls
// on promoted and unpromoted fields, values that don't coerce, and
// objects.
var semanticsRows = []struct {
	service, level, host string
	attrs                string
}{
	{"api", "error", "h1", `{"status": 200, "method": "GET", "user": "alice", "n": 5}`},
	{"api", "", "", `{"status": "404", "method": "post", "user": null, "n": "12"}`},
	{"worker", "warn", "h2", `{"status": null, "method": null, "n": "abc"}`},
	{"", "info", "h1", `{}`},
	{"worker", "debug", "", `{"status": 500.0, "user": "bob", "n": null, "nested": {"k": "v"}}`},
	{"api", "error", "h2", `{"status": "abc", "method": "DELETE", "user": "", "n": 0}`},
	{"api", "info", "h1", `{"status": 503, "method": 5, "user": {"id": 1}, "nested": {"k": null}}`},
}

func semanticsEvents(t *testing.T, hour int) []ingest.Event {
	t.Helper()
	out := make([]ingest.Event, 0, len(semanticsRows))
	for i, r := range semanticsRows {
		dec := json.NewDecoder(strings.NewReader(r.attrs))
		dec.UseNumber()
		var attrs map[string]any
		if err := dec.Decode(&attrs); err != nil {
			t.Fatalf("decode %s: %v", r.attrs, err)
		}
		msg := fmt.Sprintf("row %d", i)
		out = append(out, ingest.Event{
			Timestamp:  time.Date(2026, 5, 12, hour, 15+i, 0, 0, time.UTC),
			Service:    r.service,
			Level:      r.level,
			Host:       r.host,
			Message:    msg,
			Source:     "default",
			Attributes: attrs,
			Raw:        fmt.Sprintf(`{"msg":%q}`, msg),
		})
	}
	return out
}

type semanticsFixture struct {
	exec   *query.Executor
	snap   promote.Snapshot
	events []ingest.Event
}

// newSemanticsFixture writes the rows into three windows: 11:00 sealed
// before promotion, 12:00 sealed with the promoted columns, 13:00
// active.
func newSemanticsFixture(t *testing.T) semanticsFixture {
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
			set.Store(semanticsPromoted)
		}
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatalf("seal: %v", err)
		}
		if err := mgr.Flush(ctx, semanticsEvents(t, hour)); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}
	seg, err := cat.GetSegment(ctx, "202605121200")
	if err != nil {
		t.Fatal(err)
	}
	if got := promotedColumns(t, seg.LocalPath.String); len(got) != len(semanticsPromoted) {
		t.Fatalf("12:00 segment promoted columns %v, want %d", got, len(semanticsPromoted))
	}
	exec := query.NewExecutor(cat, mgr, nil)
	exec.SetPromoted(set)
	return semanticsFixture{exec: exec, snap: set.Snapshot(), events: semanticsEvents(t, 11)}
}

var semanticsSegments = map[string]string{
	"202605121100": "sealed JSON",
	"202605121200": "sealed columns",
	"202605121300": "active",
}

// search returns, per source, the sorted row indexes node matches.
func (fx semanticsFixture) search(t *testing.T, node query.Node) map[string][]int {
	t.Helper()
	req := allWindows
	req.Filter = node
	resp, err := fx.exec.Run(context.Background(), req)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	out := map[string][]int{}
	for _, name := range semanticsSegments {
		out[name] = []int{}
	}
	for _, ev := range resp.Events {
		var i int
		if _, err := fmt.Sscanf(ev.Message.String, "row %d", &i); err != nil {
			t.Fatal(err)
		}
		out[semanticsSegments[ev.SegmentID]] = append(out[semanticsSegments[ev.SegmentID]], i)
	}
	live := []int{}
	for i, ev := range fx.events {
		if query.MatchWith(node, ev, fx.snap) {
			live = append(live, i)
		}
	}
	out["live tail"] = live
	for k := range out {
		sort.Ints(out[k])
	}
	return out
}

func negated(n query.Node) query.Node {
	return query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{n}}
}

func leaf(field string, op query.Op, v any) query.Node {
	return query.Leaf{Field: field, Op: op, Value: v}
}

func complement(rows []int) []int {
	in := map[int]bool{}
	for _, r := range rows {
		in[r] = true
	}
	out := []int{}
	for i := range semanticsRows {
		if !in[i] {
			out = append(out, i)
		}
	}
	return out
}

func TestSemantics_SearchAndLiveTailAgree(t *testing.T) {
	fx := newSemanticsFixture(t)
	all := []int{0, 1, 2, 3, 4, 5, 6}
	cases := []struct {
		name string
		node query.Node
		want []int // nil: only check that every source agrees
	}{
		// Core columns; empty service, level and host are missing.
		{"level:error", parseFilter(t, "level:error"), []int{0, 5}},
		{"-level:error", parseFilter(t, "-level:error"), []int{1, 2, 3, 4, 6}},
		{"NOT level:(error OR warn)", parseFilter(t, "NOT level:(error OR warn)"), []int{1, 3, 4, 6}},
		{"-host:h1", parseFilter(t, "-host:h1"), []int{1, 2, 4, 5}},
		{"-host:*", parseFilter(t, "-host:*"), []int{1, 4}},
		{"-service:work*", parseFilter(t, "-service:work*"), []int{0, 1, 3, 5, 6}},
		{"-host:*2*", parseFilter(t, "-host:*2*"), []int{0, 1, 3, 4, 6}},
		{"-level:>info", parseFilter(t, "-level:>info"), []int{0, 1, 3, 4, 5, 6}},
		{"service:api", parseFilter(t, "service:api"), nil},
		// Unpromoted attributes: exists ignores an explicit JSON null.
		{"@user:*", parseFilter(t, "@user:*"), []int{0, 4, 5, 6}},
		{"-@user:*", parseFilter(t, "-@user:*"), []int{1, 2, 3}},
		{"@n:*", parseFilter(t, "@n:*"), []int{0, 1, 2, 5}},
		{"@nested.k:*", parseFilter(t, "@nested.k:*"), []int{4}},
		{"-@nested.k:*", parseFilter(t, "-@nested.k:*"), []int{0, 1, 2, 3, 5, 6}},
		{"-@user:alice", parseFilter(t, "-@user:alice"), []int{1, 2, 3, 4, 5, 6}},
		{"-@user:(alice OR bob)", parseFilter(t, "-@user:(alice OR bob)"), []int{1, 2, 3, 5, 6}},
		{"-@user:al*", parseFilter(t, "-@user:al*"), []int{1, 2, 3, 4, 5, 6}},
		{"-@user:*o*", parseFilter(t, "-@user:*o*"), []int{0, 1, 2, 3, 5, 6}},
		{"-@n:>4", parseFilter(t, "-@n:>4"), []int{2, 3, 4, 5, 6}},
		{"-@n:[0 TO 10]", parseFilter(t, "-@n:[0 TO 10]"), []int{1, 2, 3, 4, 6}},
		// Promoted number (status) and string (method).
		{"@status:*", parseFilter(t, "@status:*"), []int{0, 1, 4, 6}},
		{"-@status:*", parseFilter(t, "-@status:*"), []int{2, 3, 5}},
		{"-@status:200", parseFilter(t, "-@status:200"), []int{1, 2, 3, 4, 5, 6}},
		{"-@status:(200 OR 404)", parseFilter(t, "-@status:(200 OR 404)"), []int{2, 3, 4, 5, 6}},
		{"-@status:[400 TO 599]", parseFilter(t, "-@status:[400 TO 599]"), []int{0, 2, 3, 5}},
		{"-@status:5*", parseFilter(t, "-@status:5*"), []int{0, 1, 2, 3, 5}},
		{"-@status:abc", parseFilter(t, "-@status:abc"), all},
		{"@method:*", parseFilter(t, "@method:*"), []int{0, 1, 5, 6}},
		{"-@method:*", parseFilter(t, "-@method:*"), []int{2, 3, 4}},
		{"-@method:get", parseFilter(t, "-@method:get"), []int{1, 2, 3, 4, 5, 6}},
		{"-@method:(post OR delete)", parseFilter(t, "-@method:(post OR delete)"), []int{0, 2, 3, 4, 6}},
		// Nested groups.
		{"service:api AND (level:error OR @status:>=500)", parseFilter(t, "service:api AND (level:error OR @status:>=500)"), []int{0, 5, 6}},
		{"-(level:error -@user:alice)", parseFilter(t, "-(level:error -@user:alice)"), []int{0, 1, 2, 3, 4, 6}},
		{"NOT (host:h1 OR -@status:*)", parseFilter(t, "NOT (host:h1 OR -@status:*)"), []int{1, 4}},
		{"@user:* OR -host:*", parseFilter(t, "@user:* OR -host:*"), []int{0, 1, 4, 5, 6}},
		// API leaves: neq and not_in are the complement of eq and in,
		// a null in an in list matches a missing or null value.
		{"neq user alice", leaf("attributes.user", query.OpNeq, "alice"), []int{1, 2, 3, 4, 5, 6}},
		{"neq host h1", leaf("host", query.OpNeq, "h1"), []int{1, 2, 4, 5}},
		{"neq status 200", leaf("attributes.status", query.OpNeq, int64(200)), []int{1, 2, 3, 4, 5, 6}},
		{"neq status abc", leaf("attributes.status", query.OpNeq, "abc"), all},
		{"neq method get", leaf("attributes.method", query.OpNeq, "get"), []int{1, 2, 3, 4, 5, 6}},
		{"not_in user", leaf("attributes.user", query.OpNotIn, []any{"alice", "bob"}), []int{1, 2, 3, 5, 6}},
		{"not_in user with null", leaf("attributes.user", query.OpNotIn, []any{"alice", nil}), []int{4, 5, 6}},
		{"not_in status with null", leaf("attributes.status", query.OpNotIn, []any{int64(200), nil}), []int{1, 4, 6}},
		{"not_in level", leaf("level", query.OpNotIn, []any{"error", "warn"}), []int{1, 3, 4, 6}},
		{"in status null", leaf("attributes.status", query.OpIn, []any{nil, "abc"}), []int{2, 3, 5}},
	}
	check := func(t *testing.T, got map[string][]int, want []int) {
		t.Helper()
		live := got["live tail"]
		for src, rows := range got {
			if !reflect.DeepEqual(rows, live) {
				t.Errorf("%s matched %v, live tail %v", src, rows, live)
			}
		}
		if want != nil && !reflect.DeepEqual(live, want) {
			t.Errorf("matched %v, want %v", live, want)
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fx.search(t, tc.node)
			check(t, got, tc.want)
			// The negation matches exactly the other rows.
			check(t, fx.search(t, negated(tc.node)), complement(got["live tail"]))
		})
	}
}

// exists ignores explicit JSON nulls in counts, the histogram and
// facets too, not only in the result rows (#95).
func TestSemantics_ExistsCountsIgnoreNull(t *testing.T) {
	fx := newSemanticsFixture(t)
	ctx := context.Background()
	for q, want := range map[string]int64{"@user:*": 4, "-@user:*": 3, "@n:*": 4, "@nested.k:*": 1, "@status:*": 4, "@method:*": 4} {
		t.Run(q, func(t *testing.T) {
			req := allWindows
			req.Filter = parseFilter(t, q)
			// source is set on every row; message and raw are not
			// facets (#173).
			req.Facets = []query.FacetSpec{{Name: "source", Field: "source", CardinalityCap: 50}}
			n, exact, _, _, err := fx.exec.Count(ctx, req, 0)
			if err != nil {
				t.Fatal(err)
			}
			if n != 3*want || !exact {
				t.Errorf("count = %d (exact %v), want %d", n, exact, 3*want)
			}
			h, err := fx.exec.Histogram(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			if h.Total != 3*want {
				t.Errorf("histogram total = %d, want %d", h.Total, 3*want)
			}
			resp, err := fx.exec.Run(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			var facetTotal int64
			for _, v := range resp.Facets["source"].Values {
				facetTotal += v.Count
			}
			if facetTotal != 3*want {
				t.Errorf("facet total = %d, want %d", facetTotal, 3*want)
			}
		})
	}
}

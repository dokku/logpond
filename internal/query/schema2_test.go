package query_test

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
)

// #143: a row schema version 2 file stores an event's line as message
// and rest. Every reader must give the same answers for a version 2
// file as for a version 1 file holding the same events, except for the
// two free-text changes accepted on split rows.

// schema2Lines are (message, line) pairs. %s in a line is where the
// message's canonical encoding goes; a line without it is stored
// whole.
var schema2Lines = []struct{ message, line string }{
	{"connection refused by upstream", `{"row":0,"msg":%s,"reason":"none"}`},
	{"plain", `{"row":1,"héllo wörld ünïcode":"before","msg":%s}`},               // multi-byte text before the message
	{"quote \" backslash \\ newline \n tab \t done", `{"row":2,"msg":%s,"k":1}`}, // escapes
	{"ctl \x01 del \x7f sep \u2028 end", `{"row":3,"msg":%s}`},
	{"", `{"row":4,"msg":"","reason":"refused"}`},                     // empty message: whole line
	{"slash a/b", `{"row":5,"msg":"slash a\/b","note":"connection"}`}, // not canonical: whole line
	{strings.Repeat("é", 3000) + " tail", `{"row":6,"pad":"` + strings.Repeat("x", 2000) + `","msg":%s,"after":"needle"}`},
	{"Connection REFUSED again", `{"row":7,"msg":%s}`},
	{"timeout", `{"row":8,"msg":%s,"msg2":"timeout"}`},
	{"short", `{"row":9,"msg":%s}` + strings.Repeat(" ", 4000)},
}

func schema2Events() []ingest.Event {
	out := make([]ingest.Event, 0, len(schema2Lines))
	for i, l := range schema2Lines {
		line := l.line
		if strings.Contains(line, "%s") {
			line = strings.Replace(line, "%s", string(ingest.AppendCanonicalString(nil, l.message)), 1)
		}
		out = append(out, ingest.Event{
			Timestamp:  time.Date(2026, 5, 12, 13, 10+i, 0, i*1000, time.UTC),
			Service:    []string{"api", "worker"}[i%2],
			Level:      []string{"info", "error", "warn"}[i%3],
			Message:    l.message,
			Host:       "h1",
			Source:     "default",
			Attributes: map[string]any{"row": i, "user": fmt.Sprintf("u%d", i%3)},
			Rest:       line,
		})
	}
	return out
}

// schema2Fixture seals schema2Events into 13:00 and, unless mode is
// nil, rewrites the file as version 2.
func schema2Fixture(t *testing.T, mode *schema2test.Mode) *query.Executor {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 13, 5, 0, 0, time.UTC)
	set := promote.NewSet([]promote.Field{{Name: "attributes.user", Type: promote.TypeString}})
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }, Promoted: set,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Flush(ctx, schema2Events()); err != nil {
		t.Fatal(err)
	}
	clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, "202605121300")
	if err != nil || seg.State != catalog.StateSealed {
		t.Fatalf("segment: %+v, %v", seg, err)
	}
	if mode == nil {
		// The version 1 file an older build sealed.
		if err := schema2test.Version1(ctx, seg.LocalPath.String); err != nil {
			t.Fatal(err)
		}
	} else {
		split, err := schema2test.Rewrite(ctx, seg.LocalPath.String, *mode)
		if err != nil {
			t.Fatal(err)
		}
		if want := 8; *mode == schema2test.Split && split != want {
			t.Fatalf("%d rows split, want %d", split, want)
		}
	}
	exec := query.NewExecutor(cat, mgr, nil)
	exec.SetPromoted(set)
	t.Cleanup(exec.Close)
	return exec
}

var schema2Hour = query.Request{
	From: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
	Limit: 100, MaxTimeRange: 24 * time.Hour,
}

// schema2View is what a reader shows of an event, apart from its id.
type schema2View struct {
	TS                            time.Time
	Service, Level, Message, Host string
	Source, Attributes, Raw       string
	MessageBytes, RawBytes        int64
	Cut                           query.Cut
}

func schema2ViewOf(ev query.ResultEvent) schema2View {
	return schema2View{ev.Timestamp, ev.Service.String, ev.Level.String, ev.Message.String, ev.Host.String,
		ev.Source, ev.Attributes, ev.Raw, ev.MessageBytes, ev.RawBytes, ev.Cut}
}

func schema2Req(t *testing.T, q string) query.Request {
	t.Helper()
	pres, err := parser.Parse(q)
	if err != nil {
		t.Fatalf("parse %q: %v", q, err)
	}
	req := schema2Hour
	req.Filter, req.Search = pres.Filter, pres.Search
	return req
}

// schema2Answers runs every reader for q and returns comparable
// answers.
func schema2Answers(t *testing.T, exec *query.Executor, q string) map[string]any {
	t.Helper()
	ctx := context.Background()
	out := map[string]any{}
	base := schema2Req(t, q)
	forms := []struct {
		name  string
		form  query.Form
		limit int64
	}{
		{"full", query.FormFull, 0}, {"api", query.FormAPI, 0}, {"api-8192", query.FormAPI, 8192},
		{"api-100", query.FormAPI, 100}, {"api-7", query.FormAPI, 7}, {"ui-300", query.FormUI, 300},
	}
	for _, f := range forms {
		req := base
		req.Form, req.DisplayLimit = f.form, f.limit
		resp, err := exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("%q %s: %v", q, f.name, err)
		}
		var views, fetched []schema2View
		for _, ev := range resp.Events {
			views = append(views, schema2ViewOf(ev))
			if ev.ID == "" {
				t.Fatalf("%q %s: event without an id", q, f.name)
			}
			res, err := exec.Event(ctx, ev.ID)
			if err != nil {
				t.Fatalf("%q %s: event %s: %v", q, f.name, ev.ID, err)
			}
			fetched = append(fetched, schema2ViewOf(res.Event))
		}
		out["page "+f.name] = views
		out["fetch "+f.name] = fetched
	}
	n, _, _, _, err := exec.Count(ctx, base, 0)
	if err != nil {
		t.Fatalf("%q count: %v", q, err)
	}
	out["count"] = n
	h, err := exec.Histogram(ctx, base)
	if err != nil {
		t.Fatalf("%q histogram: %v", q, err)
	}
	out["histogram"] = h.Buckets
	for name, cols := range map[string]query.StreamColumns{"export": query.StreamAll, "export attributes": query.StreamAttributes} {
		var views []schema2View
		req := base
		req.Limit = query.ExportMaxRows
		if _, err := exec.Stream(ctx, req, cols, func(ev query.ResultEvent) error {
			views = append(views, schema2ViewOf(ev))
			return nil
		}); err != nil {
			t.Fatalf("%q %s: %v", q, name, err)
		}
		out[name] = views
	}
	sorted := base
	sorted.Sort = []query.SortKey{{Field: "service", Order: "asc"}, {Field: "timestamp", Order: "desc"}}
	resp, err := exec.Run(ctx, sorted)
	if err != nil {
		t.Fatalf("%q sorted: %v", q, err)
	}
	var views []schema2View
	for _, ev := range resp.Events {
		views = append(views, schema2ViewOf(ev))
	}
	out["sorted"] = views
	faceted := base
	faceted.Form, faceted.DisplayLimit = query.FormUI, 300
	faceted.Facets = []query.FacetSpec{
		{Name: "service", Field: "service", CardinalityCap: 100}, {Name: "level", Field: "level", CardinalityCap: 10},
		{Name: "user", Field: "attributes.user", CardinalityCap: 100}, {Name: "row", Field: "attributes.row", CardinalityCap: 100},
	}
	resp, err = exec.Run(ctx, faceted)
	if err != nil {
		t.Fatalf("%q facets: %v", q, err)
	}
	out["facets"] = resp.Facets
	return out
}

// schema2Queries match the same rows whether or not a row is split.
var schema2Queries = []string{
	"",
	"connection",
	"refused",
	`"connection refused"`,
	"-refused",
	"refused OR timeout",
	"service:api needle",
	"conn*",
	"@user:u1",
	"@user:u1 -timeout",
	"level:error OR héllo",
	"reason",
	`"\"k\":1"`,
	"nosuchword",
}

func TestSchema2_SameAnswersAsVersion1(t *testing.T) {
	v1 := schema2Fixture(t, nil)
	for name, mode := range map[string]schema2test.Mode{"split": schema2test.Split, "whole-line": schema2test.WholeLine} {
		v2 := schema2Fixture(t, &mode)
		for _, q := range schema2Queries {
			want, got := schema2Answers(t, v1, q), schema2Answers(t, v2, q)
			for k := range want {
				if !reflect.DeepEqual(want[k], got[k]) {
					t.Errorf("%s %q %s:\n version 1 %v\n version 2 %v", name, q, k, clip(want[k]), clip(got[k]))
				}
			}
			if q == "" && len(want["page full"].([]schema2View)) != len(schema2Lines) {
				t.Fatalf("version 1 returned %d events, want %d", len(want["page full"].([]schema2View)), len(schema2Lines))
			}
		}
	}
}

func clip(v any) string {
	s := fmt.Sprintf("%v", v)
	if len(s) > 600 {
		s = s[:600] + "..."
	}
	return s
}

// A filter on raw, which only the API's filter tree can express, reads
// the stored line column on both versions.
func TestSchema2_RawLeaf(t *testing.T) {
	leaf := query.Leaf{Field: "raw", Op: query.OpContains, Value: `"reason"`}
	for name, mode := range map[string]*schema2test.Mode{"version 1": nil, "split": ptr(schema2test.Split), "whole-line": ptr(schema2test.WholeLine)} {
		exec := schema2Fixture(t, mode)
		req := schema2Hour
		req.Filter = leaf
		resp, err := exec.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(resp.Events) != 2 {
			t.Errorf("%s: %d events, want 2", name, len(resp.Events))
		}
	}
}

func ptr[T any](v T) *T { return &v }

// The two accepted changes on a split row: a term that spans the edge
// between the message and the JSON around it, and one that matched
// only the message's escaped spelling in the line, no longer match. A
// whole-line row matches as a version 1 row does.
func TestSchema2_AcceptedFreeTextChanges(t *testing.T) {
	counts := func(exec *query.Executor, q string) int64 {
		n, _, _, _, err := exec.Count(context.Background(), schema2Req(t, q), 0)
		if err != nil {
			t.Fatalf("%q: %v", q, err)
		}
		return n
	}
	v1 := schema2Fixture(t, nil)
	split := schema2Fixture(t, ptr(schema2test.Split))
	whole := schema2Fixture(t, ptr(schema2test.WholeLine))
	for _, c := range []struct {
		q         string
		v1, split int64
	}{
		{`"msg\":\"connection refused by"`, 1, 0}, // spans the edge of the message
		{`"newline \\n tab"`, 1, 0},               // the escaped spelling
		{`"msg\":\"slash"`, 1, 1},                 // a whole-line row keeps both
	} {
		if n := counts(v1, c.q); n != c.v1 {
			t.Errorf("version 1 %q: %d, want %d", c.q, n, c.v1)
		}
		if n := counts(whole, c.q); n != c.v1 {
			t.Errorf("whole-line %q: %d, want %d", c.q, n, c.v1)
		}
		if n := counts(split, c.q); n != c.split {
			t.Errorf("split %q: %d, want %d", c.q, n, c.split)
		}
	}
}

// A time id resolves on a version 2 file by the sum of the row as it
// is stored (PRD §13.32): a whole-line row's is its line's md5, as on
// version 1, and a split row's is made of its two parts and the
// offset.
func TestSchema2_TimeIDs(t *testing.T) {
	ctx := context.Background()
	events := schema2Events()
	resolve := func(exec *query.Executor, id string) (string, error) {
		res, err := exec.Event(ctx, id)
		return res.Event.Raw, err
	}
	for name, mode := range map[string]*schema2test.Mode{"version 1": nil, "whole-line": ptr(schema2test.WholeLine)} {
		exec := schema2Fixture(t, mode)
		for i, ev := range events {
			if raw, err := resolve(exec, query.TailEventID(ev)); err != nil || raw != ev.RawLine() {
				t.Errorf("%s row %d: %v, line %q", name, i, err, clip(raw))
			}
		}
	}
	exec := schema2Fixture(t, ptr(schema2test.Split))
	for i, ev := range events {
		rest, at, ok := schema2test.SplitLine(ev.RawLine(), ev.Message)
		id := query.TimeIDForTest(ev.Timestamp, ev.Source, query.TimeSum(ev.Message, rest, at))
		if raw, err := resolve(exec, id); err != nil || raw != ev.RawLine() {
			t.Errorf("split row %d: %v, line %q", i, err, clip(raw))
		}
		if !ok {
			continue
		}
		// The whole-line sum does not name a row stored split.
		if _, err := resolve(exec, query.TailEventID(ev)); err == nil {
			t.Errorf("split row %d: the line's md5 resolved", i)
		}
	}
}

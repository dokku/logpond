package flatattrs

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/fieldpath"
)

func render(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// table runs both passes over events and returns the column names and
// one row of cells per event.
func table(events ...string) ([]string, [][]string) {
	c := NewCollector()
	for _, ev := range events {
		c.Add(ev)
	}
	cols := c.Columns()
	rows := make([][]string, len(events))
	for i, ev := range events {
		rows[i] = make([]string, cols.Len())
		cols.Fill(rows[i], ev, render)
	}
	return cols.Names(), rows
}

func check(t *testing.T, events []string, wantNames []string, wantRows [][]string) {
	t.Helper()
	names, rows := table(events...)
	if !reflect.DeepEqual(names, wantNames) {
		t.Fatalf("columns = %q\nwant      %q", names, wantNames)
	}
	if !reflect.DeepEqual(rows, wantRows) {
		t.Fatalf("rows = %q\nwant   %q", rows, wantRows)
	}
}

// Without a collision the columns are the plain dotted names, sorted,
// as they were before #384: a key with dots, a key the quoted form
// would quote and a key with a quote are all written as they are.
func TestColumns_NoCollisionKeepsPlainNames(t *testing.T) {
	check(t,
		[]string{
			`{"user_id":42,"http":{"status":500,"method":"GET"},"tags":["a","b"],"empty":{},"none":null}`,
			`{"com.dokku.app-name":"web","label":{"app.kubernetes.io/name":"api"},"has space":1,"say \"hi\"":2,"foo*":3}`,
		},
		[]string{"com.dokku.app-name", "empty", "foo*", "has space", "http.method", "http.status", "label.app.kubernetes.io/name", "none", `say "hi"`, "tags", "user_id"},
		[][]string{
			{"", "{}", "", "", "GET", "500", "", "", "", `["a","b"]`, "42"},
			{"web", "", "3", "1", "", "", "api", "", "2", "", ""},
		},
	)
}

// A dotted key and a nested path in different events share one column,
// as before #384: no value is lost.
func TestColumns_SameNameInDifferentEventsSharesAColumn(t *testing.T) {
	check(t,
		[]string{`{"a.b":1}`, `{"a":{"b":2}}`},
		[]string{"a.b"},
		[][]string{{"1"}, {"2"}},
	)
}

// #384: one event holds both, so each path gets its own column.
func TestColumns_CollisionKeepsBothValues(t *testing.T) {
	check(t,
		[]string{`{"a.b":1,"a":{"b":2}}`},
		[]string{`"a.b"`, "a.b"},
		[][]string{{"1", "2"}},
	)
}

// A split name's columns sit where its one column was, and every other
// column keeps its name and order. Events that hold only one of the
// paths fill that path's column.
func TestColumns_SplitOrderIsStable(t *testing.T) {
	events := []string{
		`{"a.b":{"c":"first"},"a.b.c":"whole","a":{"b.c":"last","b":{"c":"nested"}},"z":1,"a.a":0,"a.c":9,"Z":2}`,
		`{"a.b.c":"only whole"}`,
		`{"a":{"b":{"c":"only nested"}}}`,
		`{"a.c":8}`,
	}
	wantNames := []string{"Z", "a.a", `"a.b".c`, `"a.b.c"`, `a."b.c"`, "a.b.c", "a.c", "z"}
	wantRows := [][]string{
		{"2", "0", "first", "whole", "last", "nested", "9", "1"},
		{"", "", "", "only whole", "", "", "", ""},
		{"", "", "", "", "", "only nested", "", ""},
		{"", "", "", "", "", "", "8", ""},
	}
	check(t, events, wantNames, wantRows)
	// The same events in any order give the same columns, however the
	// maps behind them iterate.
	for i := 0; i < 50; i++ {
		rotated := append(append([]string{}, events[i%len(events):]...), events[:i%len(events)]...)
		if names, _ := table(rotated...); !reflect.DeepEqual(names, wantNames) {
			t.Fatalf("run %d: columns = %q, want %q", i, names, wantNames)
		}
	}
	// Without the colliding event the other columns are the same.
	names, _ := table(events[1:]...)
	if want := []string{"a.b.c", "a.c"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("columns = %q, want %q", names, want)
	}
}

// Split columns are written in #224's quoted form, so a key the search
// bar would quote is quoted in them too.
func TestColumns_SplitUsesTheQuotedForm(t *testing.T) {
	check(t,
		[]string{`{"has space.b":1,"has space":{"b":2}}`},
		[]string{`"has space".b`, `"has space.b"`},
		[][]string{{"2", "1"}},
	)
}

// A split name's quoted column can spell another attribute's plain
// name. That attribute is then written quoted too, so no two columns
// share a name.
func TestColumns_QuotedNameNeverRepeatsAPlainName(t *testing.T) {
	names, rows := table(`{"a.b":1,"a":{"b":2},"\"a":{"b\"":3}}`)
	want := []string{`"\"a"."b\""`, `"a.b"`, "a.b"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("columns = %q, want %q", names, want)
	}
	if want := [][]string{{"3", "1", "2"}}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %q, want %q", rows, want)
	}
}

// Every split column reads back, as a query path, as the keys it holds.
func TestColumns_SplitNamesReadBackAsTheirKeys(t *testing.T) {
	names, _ := table(`{"a.b":{"c":1},"a":{"b.c":2,"b":{"c":3}},"a.b.c":4}`)
	want := map[string][]string{
		`"a.b".c`: {"a.b", "c"},
		`a."b.c"`: {"a", "b.c"},
		`a.b.c`:   {"a", "b", "c"},
		`"a.b.c"`: {"a.b.c"},
	}
	if len(names) != len(want) {
		t.Fatalf("columns = %q", names)
	}
	for _, n := range names {
		p, err := fieldpath.ParseQuery(n)
		if err != nil || !reflect.DeepEqual(p.Keys(), want[n]) {
			t.Errorf("ParseQuery(%s) = %v, %v; want keys %q", n, p, err, want[n])
		}
	}
}

func TestColumns_NoAttributes(t *testing.T) {
	names, rows := table(``, `not json`, `{}`, `[1,2]`, `null`)
	if len(names) != 0 {
		t.Fatalf("columns = %q", names)
	}
	for _, r := range rows {
		if len(r) != 0 {
			t.Fatalf("rows = %q", rows)
		}
	}
}

// An attribute the first pass never saw has no column and is left out.
func TestFill_UnknownAttributeIsLeftOut(t *testing.T) {
	c := NewCollector()
	c.Add(`{"a.b":1,"a":{"b":2},"k":1}`)
	cols := c.Columns()
	cells := make([]string, cols.Len())
	cols.Fill(cells, `{"new":1,"a.b":7,"a":{"b":8},"k":9}`, render)
	if want := []string{"7", "8", "9"}; !reflect.DeepEqual(cells, want) {
		t.Fatalf("cells = %q, want %q", cells, want)
	}
	// Fill overwrites what the last row left behind.
	cols.Fill(cells, `{"k":"x"}`, render)
	if want := []string{"", "", "x"}; !reflect.DeepEqual(cells, want) {
		t.Fatalf("cells = %q, want %q", cells, want)
	}
}

func BenchmarkTwoPasses(b *testing.B) {
	events := make([]string, 200)
	for i := range events {
		events[i] = fmt.Sprintf(`{"status":%d,"http":{"method":"GET","path":"/items/%d"},"label":{"com.dokku.app-name":"web","com.dokku.process-type":"web"},"note":%q}`, 200+i%4, i, strings.Repeat("x", 100))
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		c := NewCollector()
		for _, ev := range events {
			c.Add(ev)
		}
		cols := c.Columns()
		cells := make([]string, cols.Len())
		for _, ev := range events {
			cols.Fill(cells, ev, render)
		}
	}
}

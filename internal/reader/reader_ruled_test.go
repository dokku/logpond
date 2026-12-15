package reader_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/reader"
)

// A file the query's WHERE rules out from its column statistics is not
// read (#305), across the legacy and current layouts, and the reader
// still answers as the executor does.
func TestReadSkipsRuledOutFiles(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	for _, c := range []struct {
		q   string
		out map[int]bool
	}{
		{`timestamp:>="2026-05-12T13:30:00Z"`, map[int]bool{10: true, 11: true, 12: true, 13: false}},
		{`timestamp:<"2026-05-12T11:00:00Z"`, map[int]bool{10: false, 11: true, 12: true, 13: true}},
		{"level:aaa", map[int]bool{10: true, 11: true, 12: true, 13: true}},
		{"level:error", map[int]bool{10: false, 11: false, 12: false, 13: false}},
		{"-level:aaa", map[int]bool{10: false, 11: false, 12: false, 13: false}},
	} {
		r, err := reader.Open(ctx, reader.Options{Paths: []string{f.dataDir}, Query: c.q, From: fixtureFrom, To: fixtureTo})
		if err != nil {
			t.Fatalf("%q: open: %v", c.q, err)
		}
		ruled := r.RuledOutForTest()
		for hour, want := range c.out {
			if got := ruled[f.paths[hour]]; got != want {
				t.Errorf("%q: hour %d ruled out %v, want %v", c.q, hour, got, want)
			}
		}
		if v, err := r.SettingForTest(ctx, "disabled_optimizers"); err != nil || v != query.SealedDisabledOptimizers {
			t.Errorf("disabled_optimizers %q (%v), want %q", v, err, query.SealedDisabledOptimizers)
		}
		_ = r.Close()
		pres, err := parser.Parse(c.q)
		if err != nil {
			t.Fatal(err)
		}
		want, err := f.executor.Run(ctx, query.Request{
			From: fixtureFrom, To: fixtureTo, Filter: pres.Filter, Search: pres.Search,
			Sort: []query.SortKey{{Field: "timestamp", Order: "desc"}}, Limit: query.MaxLimit,
		})
		if err != nil {
			t.Fatal(err)
		}
		got := readAll(t, reader.Options{Paths: []string{f.dataDir}, Query: c.q, From: fixtureFrom, To: fixtureTo, Desc: true}, 0)
		if !reflect.DeepEqual(keys(got), keys(want.Events)) {
			t.Errorf("%q: reader returned %d events, executor %d", c.q, len(got), len(want.Events))
		}
	}
}

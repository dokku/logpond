package query

import (
	"context"
	"reflect"
	"testing"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A value without a NUL is bound as before; one with a NUL is whole in
// the statement (#406).
func TestTextParams(t *testing.T) {
	for _, s := range []string{"", "plain", "É"} {
		if p, a := textArg(s); p != "?" || a != s {
			t.Errorf("textArg(%q) = %s, %q", s, p, a)
		}
	}
	if p, a := textParam(int64(5)); p != "?" || a != int64(5) {
		t.Errorf("textParam(5) = %s, %v", p, a)
	}
	plain := []string{"a", "b"}
	if q, a := textList(plain); q != "unnest(?::VARCHAR[])" || !reflect.DeepEqual(a, plain) {
		t.Errorf("textList = %s, %q", q, a)
	}
	conn, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, s := range []string{"\x00", "\x00É", "a\x00b", "É\x00"} {
		p, a := textArg(s)
		var got string
		if err := conn.DB().QueryRow("SELECT "+p, a).Scan(&got); err != nil || got != s {
			t.Errorf("%q bound as %q, %v", s, got, err)
		}
	}
}

// Facet candidates holding a NUL are counted as themselves, beside the
// value they would be cut to (#406).
func TestFacetCandidates_NUL(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Conn().ExecContext(ctx, `INSERT INTO events(timestamp, source, attributes, rest, service)
		SELECT now(), 's', '{}', '', v FROM (VALUES ('a'), ('a' || chr(0) || 'b'), ('a' || chr(0) || 'b'), ('c')) t(v)`); err != nil {
		t.Fatal(err)
	}
	j := &facetJob{spec: FacetSpec{Name: "service", Field: "service"}, cands: []string{"a", "a\x00b"}, counts: map[string]int64{}}
	e := &Executor{}
	q := e.candidateQuery(j, promote.Snapshot{}, &segmentWhere{})
	sqlText, args, err := q.build("events", nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := conn.Conn().QueryContext(ctx, sqlText, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if err := q.scan(rows); err != nil {
		t.Fatal(err)
	}
	commitFacets(q)
	if want := map[string]int64{"a": 1, "a\x00b": 2}; !reflect.DeepEqual(j.counts, want) {
		t.Errorf("counted %v, want %v", j.counts, want)
	}
}

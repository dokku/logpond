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
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #224: attribute keys that hold dots (Dokku and Kubernetes labels) are
// reached with quoted segments in search, facets, promoted columns and
// the live tail, and hostile keys read exactly that key.

var dottedPromoted = []promote.Field{
	{Name: `attributes.label."com.dokku.process-type"`, Type: promote.TypeString},
	{Name: `attributes.label."app.kubernetes.io/instance"`, Type: promote.TypeNumber},
}

var dottedAttrs = []string{
	`{"label": {"com.dokku.process-type": "web", "app.kubernetes.io/name": "api", "app.kubernetes.io/instance": 1}}`,
	`{"label": {"com.dokku.process-type": "worker", "app.kubernetes.io/name": "api", "app.kubernetes.io/instance": "2"}}`,
	`{"label": {"com": {"dokku": {"process-type": "nested"}}, "app.kubernetes.io/name": "db"}}`,
	`{"app": {"kubernetes": {"io/name": "bare"}}, "label": {"com.dokku.process-type": "web"}}`,
	`{"k": {"q\"k": "quote", "bs\\k": "backslash", "it's": "apos", "') OR 1=1 --": "inject", "nl\nk": "newline", "x[0]": "brackets", "**": "stars", "$": "dollar", "sp k": "space", "café": "crème", "f*": "fstar", "q?": "qmark", "0": "zero", "+x": "plus", "-b": "dash", "x/y": "slash"}}`,
	`{"label": {"other": "x"}}`,
}

func dottedEvents(t *testing.T, hour int) []ingest.Event {
	t.Helper()
	out := make([]ingest.Event, 0, len(dottedAttrs))
	for i, a := range dottedAttrs {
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

// newDottedFixture writes the events into three windows: 11:00 sealed
// before the quoted fields were promoted, 12:00 sealed with them as
// columns, 13:00 active.
func newDottedFixture(t *testing.T) promotedFixture {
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
			set.Store(dottedPromoted)
		}
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatalf("seal: %v", err)
		}
		if err := mgr.Flush(ctx, dottedEvents(t, hour)); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}
	seg, err := cat.GetSegment(ctx, "202605121200")
	if err != nil {
		t.Fatal(err)
	}
	cols := promotedColumns(t, seg.LocalPath.String)
	want := map[string]string{
		`attributes.label."com.dokku.process-type"`:     "BYTE_ARRAY",
		`attributes.label."app.kubernetes.io/instance"`: "DOUBLE",
	}
	if !reflect.DeepEqual(cols, want) {
		t.Fatalf("sealed promoted columns = %v, want %v", cols, want)
	}
	exec := query.NewExecutor(cat, mgr, nil)
	exec.SetPromoted(set)
	return promotedFixture{exec: exec, set: set, events: dottedEvents(t, 11), cat: cat}
}

func TestDottedKeys_SearchAndLiveTailAgree(t *testing.T) {
	fx := newDottedFixture(t)
	snap := fx.set.Snapshot()
	cases := []struct {
		q    string
		want []int
	}{
		{`@label."com.dokku.process-type":web`, []int{0, 3}},
		{`@label."com.dokku.process-type":WORKER`, []int{1}},
		{`@label."com.dokku.process-type":*`, []int{0, 1, 3}},
		{`-@label."com.dokku.process-type":web`, []int{1, 2, 4, 5}},
		{`@label."com.dokku.process-type":(web OR worker)`, []int{0, 1, 3}},
		{`@label."com.dokku.process-type":w*`, []int{0, 1, 3}},
		{`@label."app.kubernetes.io/name":api`, []int{0, 1}},
		{`@label."app.kubernetes.io/name":db`, []int{2}},
		{`@label."app.kubernetes.io/instance":2`, []int{1}},
		{`@label."app.kubernetes.io/instance":[1 TO 2]`, []int{0, 1}},
		// Bare paths keep their meaning: every dot splits.
		{"@label.com.dokku.process-type:nested", []int{2}},
		{"@app.kubernetes.io/name:bare", []int{3}},
		{"@app.kubernetes.io/name:api", nil},
		// Same path written differently.
		{`@"label"."com.dokku.process-type":web`, []int{0, 3}},
		// Hostile keys read exactly that key.
		{`@k."q\"k":quote`, []int{4}},
		{`@k."bs\\k":backslash`, []int{4}},
		{`@k."it's":apos`, []int{4}},
		{`@k."') OR 1=1 --":inject`, []int{4}},
		{`@k."') OR 1=1 --":*`, []int{4}},
		{`@k."x[0]":brackets`, []int{4}},
		{`@k."**":stars`, []int{4}},
		{`@k."$":dollar`, []int{4}},
		{`@k."sp k":space`, []int{4}},
		{`@k.café:crème`, []int{4}},
		{`@k."f*":fstar`, []int{4}},
		{`@k."q?":qmark`, []int{4}},
		{`@k.0:zero`, []int{4}},
		{`@k."0":zero`, []int{4}},
		{`@k.+x:plus`, []int{4}},
		{`@k.-b:dash`, []int{4}},
		{`@k.x/y:slash`, []int{4}},
		{`@k.f:*`, nil},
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
			for seg, rows := range rowsBySegment(t, fx.exec, tc.q) {
				if !reflect.DeepEqual(rows, want) {
					t.Errorf("segment %s matched %v, want %v", seg, rows, want)
				}
			}
			node := parseFilter(t, tc.q)
			live := []string{}
			for _, ev := range fx.events {
				if query.MatchWith(node, ev, snap) {
					live = append(live, ev.Message)
				}
			}
			sort.Strings(live)
			if !reflect.DeepEqual(live, want) {
				t.Errorf("MatchWith matched %v, want %v", live, want)
			}
		})
	}
}

// The newline key can't be typed in the search bar; an API filter tree
// reaches it, and the field is stored canonical.
func TestDottedKeys_FilterTreeField(t *testing.T) {
	fx := newDottedFixture(t)
	node, err := query.UnmarshalNode(json.RawMessage(`{"field":"attributes.\"k\".\"nl\nk\"","op":"eq","value":"newline"}`))
	if err != nil {
		t.Fatal(err)
	}
	if l := node.(query.Leaf); l.Field != "attributes.k.\"nl\nk\"" {
		t.Errorf("field = %q, want canonical", l.Field)
	}
	req := allWindows
	req.Filter = node
	resp, err := fx.exec.Run(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Events) != 3 {
		t.Errorf("matched %d events, want 3 (one a window)", len(resp.Events))
	}
	// The live tail reads the same key.
	live := 0
	for _, ev := range fx.events {
		if query.MatchWith(node, ev, fx.set.Snapshot()) {
			live++
		}
	}
	if live != 1 {
		t.Errorf("MatchWith matched %d events, want 1", live)
	}
	for _, bad := range []string{`{"field":"attributes.items[0].id","op":"exists"}`, `{"field":"attributes.a.*","op":"exists"}`, `{"field":"attributes.a..b","op":"exists"}`} {
		n, err := query.UnmarshalNode(json.RawMessage(bad))
		if err != nil {
			t.Fatal(err)
		}
		if err := query.Validate(n); err == nil {
			t.Errorf("Validate(%s) = nil, want an error", bad)
		}
	}
}

func TestDottedKeys_Facets(t *testing.T) {
	fx := newDottedFixture(t)
	ctx := context.Background()
	want := map[string]map[string]int64{
		`attributes.label."com.dokku.process-type"`:     {"web": 2, "worker": 1},
		`attributes.label."app.kubernetes.io/name"`:     {"api": 2, "db": 1},
		`attributes.label."app.kubernetes.io/instance"`: {"1": 1, "2": 1},
		`attributes.k."') OR 1=1 --"`:                   {"inject": 1},
	}
	invalid := []string{"attributes.a.*", "attributes.a..b", "attributes.items[0].name", "foo"}
	for _, hour := range []int{11, 12, 13} {
		req := allWindows
		req.From = time.Date(2026, 5, 12, hour, 0, 0, 0, time.UTC)
		req.To = req.From.Add(time.Hour - time.Second)
		for field := range want {
			req.Facets = append(req.Facets, query.FacetSpec{Name: field, Field: field, CardinalityCap: 50})
		}
		for _, field := range invalid {
			req.Facets = append(req.Facets, query.FacetSpec{Name: field, Field: field, CardinalityCap: 50})
		}
		resp, err := fx.exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("hour %d: %v (an invalid facet must not fail the search)", hour, err)
		}
		if len(resp.Events) != len(dottedAttrs) {
			t.Errorf("hour %d: %d events, want %d", hour, len(resp.Events), len(dottedAttrs))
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
		for _, field := range invalid {
			if fr := resp.Facets[field]; fr.Unavailable != query.FacetInvalidField || len(fr.Values) != 0 {
				t.Errorf("hour %d facet %s = %+v, want unavailable %s", hour, field, fr, query.FacetInvalidField)
			}
		}
	}
}

func TestFacetFieldValid(t *testing.T) {
	for field, want := range map[string]bool{
		"service": true, "level": true, "message": true, "raw": true,
		`attributes.label."com.dokku.process-type"`: true,
		"attributes.http.status":                    true,
		"attributes.a.*":                            false,
		"attributes.a..b":                           false,
		"attributes.items[0]":                       false,
		"status":                                    false,
		"foo":                                       false,
	} {
		if got := query.FacetFieldValid(field); got != want {
			t.Errorf("FacetFieldValid(%q) = %v, want %v", field, got, want)
		}
	}
}

func TestCompile_QuotedPathSQL(t *testing.T) {
	c, err := query.Compile(parseFilter(t, `@label."it's.a/key":x @http.status:1`))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`json_extract_string(attributes, '$.label."it''s.a/key"')`, `json_extract_string(attributes, '$.http.status')`} {
		if !strings.Contains(c.SQL, want) {
			t.Errorf("SQL %s missing %s", c.SQL, want)
		}
	}
}

// A sealed file's statistics for a quoted promoted column rule a file
// out exactly as for a plain one.
func TestDottedKeys_PromotedColumnStats(t *testing.T) {
	fx := newDottedFixture(t)
	ctx := context.Background()
	seg, err := fx.cat.GetSegment(ctx, "202605121200")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rows, err := conn.DB().QueryContext(ctx, `SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('`+seg.LocalPath.String+`'))`)
	if err != nil {
		t.Fatal(err)
	}
	var columns []query.FileColumn
	layout := query.Layout{}
	for rows.Next() {
		var n, ty string
		if err := rows.Scan(&n, &ty); err != nil {
			t.Fatal(err)
		}
		columns = append(columns, query.FileColumn{Name: n, Type: ty})
		if strings.HasPrefix(n, query.AttributePrefix) {
			layout[n] = ty
		}
	}
	rows.Close()
	fs, err := query.ReadFileStats(ctx, conn.DB(), seg.LocalPath.String, columns)
	if err != nil {
		t.Fatal(err)
	}
	for q, ruledOut := range map[string]bool{
		`@label."app.kubernetes.io/instance":>5`:       true,
		`@label."app.kubernetes.io/instance":[3 TO 4]`: true,
		`@label."app.kubernetes.io/instance":2`:        false,
		`@label."app.kubernetes.io/instance":[0 TO 1]`: false,
		`@label."com.dokku.process-type":aaa`:          true,
		`@label."com.dokku.process-type":web`:          false,
	} {
		c, err := query.CompileWith(parseFilter(t, q), fx.set.Snapshot(), layout)
		if err != nil {
			t.Fatal(err)
		}
		if !c.CanRuleOut() {
			t.Errorf("%s: can't rule out", q)
			continue
		}
		if got := c.RuledOut(fs); got != ruledOut {
			t.Errorf("%s: RuledOut = %v, want %v", q, got, ruledOut)
		}
	}
}

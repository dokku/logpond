package query_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// nulLines are NDJSON lines whose strings hold a NUL byte at the start,
// in the middle and at the end, next to ones a cut at the NUL would make
// them equal to. The last line also holds bare NULs after its object.
var nulLines = []string{
	`{"msg":"\u0000start","service":"\u0000svc","host":"\u0000host","k":"\u0000v"}`,
	`{"msg":"Before\u0000After É","service":"Pay\u0000ments","host":"web\u00001","k":"v\u0000w","k\u0000ey":1}`,
	`{"msg":"end\u0000","service":"svc\u0000","host":"host\u0000","k":"v\u0000"}`,
	`{"msg":"\u0000","service":"\u0000","host":"\u0000","k":"\u0000"}`,
	`{"msg":"` + strings.Repeat("long ", 120) + `\u0000` + strings.Repeat("tail ", 120) + `","service":"Pay"}`,
	`{"msg":"` + strings.Repeat("long ", 120) + `"}`,
	`{"msg":"Before","service":"Pay","host":"web","k":"v"}`,
	`{"msg":"end","service":"svc","host":"host","k":"v"}`,
	"{\"msg\":\"after the object\",\"service\":\"raw\"} \x00\x00 ",
}

func nulEvents(t *testing.T, at time.Time) []ingest.Event {
	t.Helper()
	ex := ingest.NewExtractor(ingest.SourceSpec{Name: "default", Extract: map[string][]string{
		"message": {"msg"}, "service": {"service"}, "host": {"host"},
	}})
	out := make([]ingest.Event, len(nulLines))
	for i, l := range nulLines {
		ex.Now = func() time.Time { return at.Add(time.Duration(i) * time.Second) }
		ev, err := ex.Extract([]byte(l))
		if err != nil {
			t.Fatal(err)
		}
		if ev.RawLine() != l {
			t.Fatalf("raw %q, want %q", ev.RawLine(), l)
		}
		out[i] = ev
	}
	// The extractor stores a level it doesn't know as info, so none it
	// makes holds a NUL.
	out[1].Level, out[2].Level, out[6].Level, out[7].Level = "in\x00fo", "\x00warn\x00", "in", ""
	return out
}

// checkNULRow fails unless a stored row holds every string of the event
// it was stored from.
func checkNULRow(t *testing.T, where string, got query.ResultEvent, want ingest.Event) {
	t.Helper()
	for _, c := range [][3]string{
		{"message", got.Message.String, want.Message},
		{"service", got.Service.String, want.Service},
		{"host", got.Host.String, want.Host},
		{"level", got.Level.String, want.Level},
		{"source", got.Source, want.Source},
		{"raw", got.Raw, want.RawLine()},
	} {
		if c[1] != c[2] {
			t.Errorf("%s: %s = %q, want %q", where, c[0], c[1], c[2])
		}
	}
	var attrs, wantAttrs map[string]any
	if err := json.Unmarshal([]byte(got.Attributes), &attrs); err != nil {
		t.Fatalf("%s: attributes %q: %v", where, got.Attributes, err)
	}
	if err := json.Unmarshal([]byte(ingest.EncodeAttributes(want.Attributes)), &wantAttrs); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(attrs, wantAttrs) {
		t.Errorf("%s: attributes %q, want %q", where, attrs, wantAttrs)
	}
}

// Strings holding a NUL byte are stored whole (#406): search, the event
// behind a live tail id and an export return what the live tail showed,
// and every filter finds the rows the live tail's matcher does, from an
// open segment and from its sealed Parquet.
func TestNUL_StoredAndFoundWhole(t *testing.T) {
	e := newLateEnv(t, hm(14, 30))
	evs := nulEvents(t, hm(14, 10))
	if evs[1].Message != "Before\x00After É" || evs[1].Service != "Pay\x00ments" {
		t.Fatalf("extracted %+v", evs[1])
	}
	e.flush(evs...)
	paths := &pathCounter{}
	e.exec.SetHistogramObserver(paths)
	base := query.Request{From: hm(14, 0), To: hm(15, 0), Limit: 100, MaxTimeRange: 24 * time.Hour,
		Sort: []query.SortKey{{Field: "timestamp", Order: "asc"}}}

	var leaves []query.Leaf
	for _, field := range []string{"message", "service", "host", "level", "raw", "attributes.k"} {
		values := map[string]bool{}
		for i, ev := range evs {
			if i > 2 && field != "message" {
				break
			}
			switch v, _ := ev.Attributes["k"].(string); field {
			case "message":
				values[ev.Message] = true
			case "service":
				values[ev.Service] = true
			case "host":
				values[ev.Host] = true
			case "level":
				values[ev.Level] = true
			case "raw":
				values[ev.RawLine()] = true
			default:
				values[v] = true
			}
		}
		delete(values, "")
		var all []any
		for v := range values {
			all = append(all, v)
			for _, op := range []query.Op{query.OpEq, query.OpContains, query.OpStartsWith} {
				leaves = append(leaves,
					query.Leaf{Field: field, Op: op, Value: v, CaseSensitive: true},
					query.Leaf{Field: field, Op: op, Value: v})
			}
			leaves = append(leaves,
				query.Leaf{Field: field, Op: query.OpGt, Value: v},
				query.Leaf{Field: field, Op: query.OpLte, Value: v})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].(string) < all[j].(string) })
		half := all[:(len(all)+1)/2]
		leaves = append(leaves,
			query.Leaf{Field: field, Op: query.OpIn, Value: half},
			query.Leaf{Field: field, Op: query.OpNotIn, Value: half},
			query.Leaf{Field: field, Op: query.OpContains, Value: "\x00"},
			query.Leaf{Field: field, Op: query.OpContains, Value: "%\x00"})
	}
	searches := []string{"\"\x00\"", "\"before\x00after é\"", "before\x00after", "be*\x00af*", "\"end\x00\"", "\"\x00start\"", "before",
		// Past MaxSearchPositions, so not a regexp.
		`"` + strings.Repeat("LONG ", 120) + "\x00" + strings.Repeat("tail ", 120) + `"`}

	run := func(name string, req query.Request, match func(ingest.Event) bool) {
		t.Helper()
		resp, err := e.exec.Run(e.ctx, req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, want := []string{}, []string{}
		for _, ev := range resp.Events {
			got = append(got, ev.Raw)
		}
		for _, ev := range evs {
			if match(ev) {
				want = append(want, ev.RawLine())
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: found %q, want %q", name, got, want)
		}
	}

	check := func(state string) {
		t.Helper()
		resp, err := e.exec.Run(e.ctx, base)
		if err != nil || len(resp.Events) != len(evs) {
			t.Fatalf("%s: search: %d events, %v", state, len(resp.Events), err)
		}
		var exported []query.ResultEvent
		if _, err := e.exec.Stream(e.ctx, base, query.StreamAll, func(ev query.ResultEvent) error {
			exported = append(exported, ev)
			return nil
		}); err != nil || len(exported) != len(evs) {
			t.Fatalf("%s: export: %d events, %v", state, len(exported), err)
		}
		for i, ev := range evs {
			checkNULRow(t, fmt.Sprintf("%s: search %d", state, i), resp.Events[i], ev)
			checkNULRow(t, fmt.Sprintf("%s: export %d", state, i), exported[i], ev)
			res, err := e.exec.Event(e.ctx, query.TailEventID(ev))
			if err != nil {
				t.Errorf("%s: live tail id %d: %v", state, i, err)
				continue
			}
			checkNULRow(t, fmt.Sprintf("%s: event %d", state, i), res.Event, ev)
			// The id search gives the row: its place once it is sealed.
			res, err = e.exec.Event(e.ctx, resp.Events[i].ID)
			if err != nil || res.Matches != 1 {
				t.Errorf("%s: search id %d: %d matches, %v", state, i, res.Matches, err)
				continue
			}
			checkNULRow(t, fmt.Sprintf("%s: search id %d", state, i), res.Event, ev)
		}
		for _, l := range leaves {
			req := base
			req.Filter = l
			run(fmt.Sprintf("%s: %s %s %.40q cs=%v", state, l.Field, l.Op, fmt.Sprint(l.Value), l.CaseSensitive), req,
				func(ev ingest.Event) bool { return query.Match(l, ev) })
		}
		for _, s := range searches {
			req := base
			req.Search = s
			run(fmt.Sprintf("%s: search %.40q", state, s), req, func(ev ingest.Event) bool { return query.MatchSearch(s, ev) })
		}
		for _, field := range []string{"service", "host", "level"} {
			req := base
			req.Limit, req.Sort = 1, []query.SortKey{{Field: field, Order: "asc"}}
			seen := map[string]int{}
			for range len(evs) + 2 {
				resp, err := e.exec.Run(e.ctx, req)
				if err != nil {
					t.Fatalf("%s: paging by %s: %v", state, field, err)
				}
				for _, ev := range resp.Events {
					seen[ev.Raw]++
				}
				if req.Cursor = resp.NextCursor; req.Cursor == "" {
					break
				}
			}
			for _, ev := range evs {
				if seen[ev.RawLine()] != 1 {
					t.Errorf("%s: paging by %s returned %q %d times", state, field, ev.RawLine(), seen[ev.RawLine()])
				}
			}
		}
		for _, field := range []string{"service", "level", "attributes.k"} {
			req := base
			req.Facets = []query.FacetSpec{{Name: "f", Field: field}}
			resp, err := e.exec.Run(e.ctx, req)
			if err != nil {
				t.Fatalf("%s: facet %s: %v", state, field, err)
			}
			got, want := map[string]int64{}, map[string]int64{}
			for _, v := range resp.Facets["f"].Values {
				got[v.Value] += v.Count
			}
			for _, ev := range evs {
				v, ok := ev.Attributes["k"].(string)
				switch field {
				case "service":
					v, ok = ev.Service, ev.Service != ""
				case "level":
					v, ok = ev.Level, ev.Level != ""
				}
				if ok {
					want[v]++
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: facet %s = %#v, want %#v", state, field, got, want)
			}
		}
		paths.take()
		for _, level := range []string{"in\x00fo", "in"} {
			req := base
			req.Filter = query.Leaf{Field: "level", Op: query.OpEq, Value: level}
			h, err := e.exec.Histogram(e.ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			var n int64
			for _, b := range h.Buckets {
				n += b.Count
			}
			if n != 1 {
				t.Errorf("%s: histogram of level %q counts %d, want 1", state, level, n)
			}
		}
		// A sealed segment's histogram by level is answered from its
		// stored counts, whose level values are bound too.
		if p := paths.take(); state == "sealed" && (p[query.HistogramPathCounts] != 2 || p[query.HistogramPathScanned] != 0) {
			t.Errorf("sealed: histogram paths %v, want the stored counts", p)
		}
	}
	check("open")
	e.clock = hm(15, 30)
	if _, err := e.mgr.SealOnce(e.ctx); err != nil {
		t.Fatal(err)
	}
	check("sealed")
}

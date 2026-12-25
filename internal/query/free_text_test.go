package query_test

import (
	"context"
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
)

// Each free-text word is its own term and a quoted string one phrase
// (#321). Every query here runs through SQL on a sealed segment and on
// the active segment, through MatchSearch and through a prepared Search,
// and all four must give the same rows.

// freeTextRows are (service, message, raw extra) rows; the raw line is
// the message as JSON plus the extra field.
var freeTextRows = []struct {
	service, message, extra string
}{
	{"api", "connection refused by upstream", ""},             // 0
	{"api", "refused connection from 10.0.0.1", ""},           // 1
	{"worker", "connection was refused", ""},                  // 2
	{"worker", "connection reset", `"reason":"refused"`},      // 3: refused only in raw
	{"api", "Connection REFUSED", ""},                         // 4
	{"api", "timeout while connecting", ""},                   // 5
	{"worker", "café au lait", `"note":"naïve"`},              // 6: naïve only in raw
	{"api", `user said "hi" to café naïve`, ""},               // 7
	{"api", "the connection refused timeout fired", ""},       // 8
	{"worker", "nothing to see", ""},                          // 9
	{"api", `path C:\temp dir missing`, ""},                   // 10
	{"worker", "İstanbul connection refused", `"k":"KELVIN"`}, // 11
	{"api", "deadline exceeded: context deadline", ""},        // 12
	{"worker", "a  b double space", ""},                       // 13
}

func freeTextEvents(hour int) []ingest.Event {
	out := make([]ingest.Event, 0, len(freeTextRows))
	for i, r := range freeTextRows {
		raw := fmt.Sprintf(`{"row":%d,"msg":%q`, i, r.message)
		if r.extra != "" {
			raw += "," + r.extra
		}
		raw += "}"
		out = append(out, ingest.Event{
			Timestamp: time.Date(2026, 5, 12, hour, 10+i, 0, 0, time.UTC),
			Service:   r.service,
			Message:   r.message,
			Source:    "default",
			Rest:      raw,
		})
	}
	return out
}

type freeTextFixture struct {
	exec   *query.Executor
	events []ingest.Event
}

// newFreeTextFixture writes the rows into 11:00, sealed, and 12:00,
// active.
func newFreeTextFixture(t *testing.T) freeTextFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 11, 5, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Now:         func() time.Time { return clock },
		Promoted:    promote.NewSet(nil),
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	for _, hour := range []int{11, 12} {
		clock = time.Date(2026, 5, 12, hour, 5, 0, 0, time.UTC)
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatalf("seal: %v", err)
		}
		if err := mgr.Flush(ctx, freeTextEvents(hour)); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}
	return freeTextFixture{exec: query.NewExecutor(cat, mgr, nil), events: freeTextEvents(11)}
}

var freeTextSegments = map[string]string{
	"202605121100": "sealed",
	"202605121200": "active",
}

// rows returns, per path, the sorted row numbers q matches.
func (fx freeTextFixture) rows(t *testing.T, q string) map[string][]int {
	t.Helper()
	pres, err := parser.Parse(q)
	if err != nil {
		t.Fatalf("parse %q: %v", q, err)
	}
	req := query.Request{
		From:         time.Date(2026, 5, 12, 11, 0, 0, 0, time.UTC),
		To:           time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC),
		Limit:        1000,
		MaxTimeRange: 24 * time.Hour,
		Filter:       pres.Filter,
		Search:       pres.Search,
	}
	resp, err := fx.exec.Run(context.Background(), req)
	if err != nil {
		t.Fatalf("run %q: %v", q, err)
	}
	out := map[string][]int{"sealed": {}, "active": {}, "MatchSearch": {}, "Search": {}, "Prepared": {}}
	var preparedFilter query.Node
	if pres.Filter != nil {
		preparedFilter = query.PrepareSearchLeaves(pres.Filter)
	}
	for _, ev := range resp.Events {
		var i int
		if _, err := fmt.Sscanf(ev.Raw, `{"row":%d`, &i); err != nil {
			t.Fatalf("raw %q: %v", ev.Raw, err)
		}
		name := freeTextSegments[ev.SegmentID]
		out[name] = append(out[name], i)
	}
	prepared := query.PrepareSearch(pres.Search)
	for i, ev := range fx.events {
		if prepared.Match(ev) && (preparedFilter == nil || query.MatchWith(preparedFilter, ev, promote.Snapshot{})) {
			out["Prepared"] = append(out["Prepared"], i)
		}
		if pres.Filter != nil && !query.Match(pres.Filter, ev) {
			continue
		}
		if query.MatchSearch(pres.Search, ev) {
			out["MatchSearch"] = append(out["MatchSearch"], i)
		}
		if prepared.Match(ev) {
			out["Search"] = append(out["Search"], i)
		}
	}
	for k := range out {
		sort.Ints(out[k])
	}
	return out
}

// A stored query with a wildcard word over the limits, which the search
// bar and API request bodies refuse, still runs: search, count and the
// histogram match the word as its literal text, and so does live tail.
func TestFreeText_StoredOverLimitWildcardRuns(t *testing.T) {
	fx := newFreeTextFixture(t)
	word := "connection" + strings.Repeat("?", 400)
	if query.ValidateSearch(word) == nil {
		t.Fatal("the word is within the limits; the test needs one past them")
	}
	pres, err := parser.ParseStored("service:api OR " + word)
	if err != nil {
		t.Fatal(err)
	}
	base := query.Request{
		From:         time.Date(2026, 5, 12, 11, 0, 0, 0, time.UTC),
		To:           time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC),
		Limit:        1000,
		MaxTimeRange: 24 * time.Hour,
	}
	ctx := context.Background()
	for name, req := range map[string]query.Request{
		"search": func() query.Request { r := base; r.Search = word; return r }(),
		"leaf":   func() query.Request { r := base; r.Filter = pres.Filter; return r }(),
	} {
		resp, err := fx.exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("%s: run: %v", name, err)
		}
		if _, _, _, _, err := fx.exec.Count(ctx, req, 0); err != nil {
			t.Fatalf("%s: count: %v", name, err)
		}
		if _, err := fx.exec.Histogram(ctx, req); err != nil {
			t.Fatalf("%s: histogram: %v", name, err)
		}
		// No row holds the literal text; the leaf's OR still finds api.
		want := 0
		if name == "leaf" {
			for _, r := range freeTextRows {
				if r.service == "api" {
					want += 2
				}
			}
		}
		if len(resp.Events) != want {
			t.Errorf("%s: %d events, want %d", name, len(resp.Events), want)
		}
	}
	literal := ingest.Event{Message: "x " + word + " y", Rest: "{}"}
	if !query.MatchSearch(word, literal) || query.MatchSearch(word, ingest.Event{Message: "connection refused", Rest: "{}"}) {
		t.Error("live tail doesn't match the stored word as its literal text")
	}
}

func TestFreeText_SearchAndLiveTailAgree(t *testing.T) {
	fx := newFreeTextFixture(t)
	cases := []struct {
		q    string
		want []int
	}{
		// Words match in any order and at any distance, in message or raw.
		{`connection refused`, []int{0, 1, 2, 3, 4, 8, 11}},
		{`refused connection`, []int{0, 1, 2, 3, 4, 8, 11}},
		{`REFUSED Connection`, []int{0, 1, 2, 3, 4, 8, 11}},
		// A phrase matches only those words in that order.
		{`"connection refused"`, []int{0, 4, 8, 11}},
		{`"refused connection"`, []int{1}},
		// A phrase and a word are two terms.
		{`"connection refused" timeout`, []int{8}},
		{`timeout "connection refused"`, []int{8}},
		{`connection timeout`, []int{8}},
		// Words split by a predicate are not joined.
		{`café service:api naïve`, []int{7}},
		{`café naïve`, []int{6, 7}},
		{`service:worker connection refused`, []int{2, 3, 11}},
		{`connection service:api refused`, []int{0, 1, 4, 8}},
		{`level:error connection`, []int{}},
		// Negated and grouped words are search leaves, which read raw too.
		{`connection -refused`, []int{}},
		{`connection -re?et`, []int{0, 1, 2, 4, 8, 11}},
		{`(timeout OR naïve)`, []int{5, 6, 7, 8}},
		{`level:error OR *`, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}},
		{`-*`, []int{}},
		// Wildcards: ? and * stay within a word, ** crosses spaces.
		{`conn*ion refused`, []int{0, 1, 2, 3, 4, 8, 11}},
		{`ref?sed`, []int{0, 1, 2, 3, 4, 8, 11}},
		{`c*é`, []int{6, 7}},
		{`con*used`, []int{}},
		{`con**used`, []int{0, 2, 3, 4, 8, 11}},
		{`*xceed*`, []int{12}},
		{`i?tanbul KEL*N`, []int{11}},
		{`a\*b`, []int{}},
		{`"ref?sed"`, []int{}},
		{`connection (refused OR reset)`, []int{0, 1, 2, 3, 4, 8, 11}},
		// Escapes, reserved characters, repeated words, blank phrases.
		{`"said \"hi\""`, []int{7}},
		{`"C:\\temp dir"`, []int{10}},
		{`"user said"`, []int{7}},
		{`deadline deadline DEADLINE`, []int{12}},
		{`"" "  " nothing`, []int{9}},
		{`"a  b"`, []int{13}},
		{`"a b"`, []int{}},
		// Case folding beyond ASCII.
		{`istanbul refused`, []int{11}},
		{`İstanbul REFUSED`, []int{11}},
		{`kelvin connection`, []int{11}},
	}
	for _, c := range cases {
		got := fx.rows(t, c.q)
		for name, rows := range got {
			if !reflect.DeepEqual(rows, c.want) {
				t.Errorf("%s: %s matched %v, want %v", c.q, name, rows, c.want)
			}
		}
	}
}

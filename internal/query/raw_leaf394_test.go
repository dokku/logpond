package query_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// rawLeaves394 is filters on raw built from the stored lines: pieces of
// a line taken anywhere, across the edge of its message, from the
// message's own text, whole lines and their starts, and values with a
// quote, a backslash, a control character or a NUL byte, under every
// operator, with and without case.
func rawLeaves394(evs []ingest.Event) []query.Leaf {
	r := rand.New(rand.NewSource(3940))
	piece := func(s string, from, n int) string {
		rs := []rune(s)
		from = max(0, min(from, len(rs)))
		return string(rs[from:min(from+n, len(rs))])
	}
	var values []string
	for i := 0; i < 24; i++ {
		ev := evs[r.Intn(len(evs))]
		line := ev.RawLine()
		runes := len([]rune(line))
		values = append(values, piece(line, r.Intn(runes), 1+r.Intn(6)))
		if ev.IsSplit() {
			// Around the message's opening quote, and its closing one.
			at := len([]rune(line[:ev.SplitAt()]))
			values = append(values, piece(line, at-r.Intn(4), 2+r.Intn(6)))
			end := len([]rune(line[:ev.SplitAt()+ingest.CanonicalStringLen(ev.Message)]))
			values = append(values, piece(line, end-1-r.Intn(4), 2+r.Intn(6)))
		}
		if ev.Message != "" {
			values = append(values, piece(ev.Message, r.Intn(len([]rune(ev.Message))), 1+r.Intn(5)))
		}
		switch i % 4 {
		case 0:
			values = append(values, line)
		case 1:
			values = append(values, piece(line, 0, 1+r.Intn(runes)))
		case 2:
			values = append(values, strings.ToUpper(line))
		}
	}
	values = append(values, "", `"`, `\`, `\n`, "\n", `\"`, `":"`, `":`, `:,`, `,"`, "message", "MESSAGE", "\x00", `\u0000`, "u0000", `{"n":`, `{"N":`, "}", "é", "É", `"}`, "after", "decoy 7")
	var out []query.Leaf
	for i, v := range values {
		for _, cs := range []bool{false, true} {
			out = append(out,
				query.Leaf{Field: "raw", Op: query.OpContains, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpEq, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpNeq, Value: v, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpIn, Value: []any{v, values[(i+7)%len(values)]}, CaseSensitive: cs},
				query.Leaf{Field: "raw", Op: query.OpNotIn, Value: []any{v, nil}, CaseSensitive: cs},
			)
		}
		out = append(out, query.Leaf{Field: "raw", Op: []query.Op{query.OpGt, query.OpLt, query.OpGte, query.OpLte}[i%4], Value: v})
	}
	return append(out, query.Leaf{Field: "raw", Op: query.OpExists})
}

// Property (#394): a filter on raw matches the line as it was sent.
// The same events are read from the open segment, from the version 2
// Parquet they seal into, and from that file rewritten as version 1,
// where raw is a column; each must give the rows the live tail's
// matcher gives for the events, and a case-sensitive contains the rows
// strings.Contains gives for the lines.
func TestRawLeaf394_MatchesTheLineAsSent(t *testing.T) {
	ctx := context.Background()
	fx := newHourFixture(t, 0)
	evs, _ := split394Events(t, 400)
	if err := fx.mgr.Flush(ctx, append([]ingest.Event(nil), evs...)); err != nil {
		t.Fatal(err)
	}
	leaves := rawLeaves394(evs)
	key := func(ts time.Time) string { return ts.Format("05.000") }
	want := make([][]string, len(leaves))
	var some, all, none int
	for i, l := range leaves {
		for _, ev := range evs {
			m := query.Match(l, ev)
			if v, ok := l.Value.(string); ok && l.Op == query.OpContains && l.CaseSensitive && m != strings.Contains(ev.RawLine(), v) {
				t.Fatalf("the matcher gives %v for raw contains %q on %q", m, v, ev.RawLine())
			}
			if m {
				want[i] = append(want[i], key(ev.Timestamp))
			}
		}
		switch len(want[i]) {
		case 0:
			none++
		case len(evs):
			all++
		default:
			some++
		}
	}
	if some < len(leaves)/6 {
		t.Fatalf("of %d filters, %d match some rows, %d all and %d none: too few tell rows apart", len(leaves), some, all, none)
	}
	compare := true
	check := func(state string) {
		t.Helper()
		exec := query.NewExecutor(fx.cat, fx.mgr, nil)
		defer exec.Close()
		bad := 0
		for i, l := range leaves {
			req := snapshotRange
			req.Filter = l
			var got []string
			if _, err := stream(t, exec, req, query.StreamAll, func(ev query.ResultEvent) { got = append(got, key(ev.Timestamp)) }); err != nil {
				t.Fatalf("%s: %s %q case=%v: %v", state, l.Op, l.Value, l.CaseSensitive, err)
			}
			sort.Strings(got)
			if !compare {
				continue
			}
			if fmt.Sprint(got) != fmt.Sprint(want[i]) {
				t.Errorf("%s: raw %s %q case=%v: %d rows, the matcher gives %d", state, l.Op, l.Value, l.CaseSensitive, len(got), len(want[i]))
				if bad++; bad > 10 {
					t.FailNow()
				}
			}
		}
	}
	check("open segment")
	path := split394Seal(t, fx, fx.mgr.SegmentID(evs[0].Timestamp))
	check("sealed, version 2")
	if err := query.CheckImport(ctx, segments.Manifest{ManifestVersion: segments.ManifestVersionFor(segments.SchemaVersion2), SchemaVersion: segments.SchemaVersion2}, path); err != nil {
		t.Fatalf("the sealed file does not pass the import check: %v", err)
	}
	// The file as an import may hold it (#411): the offset in another
	// integer type and no line_bytes.
	foreign := path + ".foreign"
	split394Exec(t, `COPY (SELECT * REPLACE (message_at::BIGINT AS message_at, NULL::INTEGER AS line_bytes) FROM read_parquet('`+path+`')) TO '`+foreign+`' (FORMAT PARQUET)`)
	if err := os.Rename(foreign, path); err != nil {
		t.Fatal(err)
	}
	check("sealed, version 2 without line_bytes")
	sealed, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	good := path + ".v2"
	if err := os.WriteFile(good, sealed, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := schema2test.Version1(ctx, path); err != nil {
		t.Fatal(err)
	}
	check("sealed, version 1")
	// Columns no Logpond wrote, which the import check lets through or
	// an older import left to be cast: an offset inside a character, at
	// 0 and past the line's end, a line_bytes that is not the line's
	// length, rest as bytes and message as a number. No filter fails on
	// them.
	split394Exec(t, `COPY (SELECT * REPLACE (
			CASE row_number() OVER () % 4 WHEN 0 THEN 0 WHEN 1 THEN 18446744073709551615 WHEN 2 THEN strlen(rest) - 1 ELSE message_at + 1 END::UBIGINT AS message_at,
			(row_number() OVER () % 7)::TINYINT AS line_bytes, encode(rest || 'é日本') AS rest, 7 AS message)
		FROM read_parquet('`+good+`')) TO '`+foreign+`' (FORMAT PARQUET)`)
	if err := os.Rename(foreign, path); err != nil {
		t.Fatal(err)
	}
	compare = false
	check("sealed, version 2 with columns to cast")
	compare = true
}

func split394Exec(t *testing.T, stmt string) {
	t.Helper()
	c, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.DB().ExecContext(context.Background(), stmt); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

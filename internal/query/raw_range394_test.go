package query_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// rawRangeFilters394 is ranges on raw around the offset from, the
// smallest a split row of the file starts its message at: values that
// end before it, at it and after it, taken from the lines' starts and
// from text no line starts with, with a NUL byte and text that is not
// ASCII among them, under the four operators, with both ends, negated
// and in an OR.
func rawRangeFilters394(evs []ingest.Event, from int) (filters []query.Node, values []string) {
	values = []string{"", "\x00", "{", `{"`, "|", "z", "é", "\u65e5", "{\x00", `{"k":"é`, `{"n":-2,"message":"before"}` + "\x00"}
	// Two lines' starts: the first with the smallest offset, and one more.
	smallest, other := -1, -1
	for i, ev := range evs {
		if smallest < 0 && ev.SplitAt() == from {
			smallest = i
		} else if other < 0 && ev.IsSplit() && ev.SplitAt() > from+4 {
			other = i
		}
	}
	for _, i := range []int{smallest, other} {
		if i < 0 {
			continue
		}
		line := evs[i].RawLine()
		for _, n := range []int{1, from - 2, from - 1, from, from + 1, from + 4, len(line)} {
			if n >= 0 && n <= len(line) {
				values = append(values, line[:n])
			}
		}
		if from <= len(line) {
			values = append(values, line[:from-1]+"\x00", line[:from-1]+"\xc3\xbf", line[:from]+"!", line[:from]+"~")
		}
	}
	// A value cut inside a character is no text, and no request holds it.
	values = slices.DeleteFunc(values, func(v string) bool { return !utf8.ValidString(v) })
	ops := []query.Op{query.OpGt, query.OpGte, query.OpLt, query.OpLte}
	for i, v := range values {
		for _, op := range ops {
			leaf := query.Leaf{Field: "raw", Op: op, Value: v}
			filters = append(filters, leaf)
			other := query.Leaf{Field: "raw", Op: ops[(i+2)%4], Value: values[(i*7+3)%len(values)]}
			switch op {
			case query.OpGt:
				filters = append(filters, query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{leaf}})
			case query.OpGte:
				filters = append(filters, query.Group{Op: query.OpAnd, Children: []query.Node{leaf, other}})
			case query.OpLt:
				filters = append(filters, query.Group{Op: query.OpOr, Children: []query.Node{leaf, other}})
			case query.OpLte:
				filters = append(filters, query.Group{Op: query.OpOr, Not: true, Children: []query.Node{leaf, query.Leaf{Field: "level", Op: query.OpEq, Value: "none", CaseSensitive: true}}})
			}
		}
	}
	return filters, values
}

// A range on raw in a sealed version 2 file compares rest alone when
// the file's footer shows that every split row starts its message past
// the value's end (#394), and then gives the rows the row by row form
// gives, which are the rows whose line as sent is in the range.
func TestRawRange394_ComparesRestAlone(t *testing.T) {
	ctx := context.Background()
	fx := newHourFixture(t, 0)
	evs, _ := split394Events(t, 400)
	ex := ingest.NewExtractor(split394Source)
	for _, line := range rawEdgeLines394() {
		ev, err := ex.Extract([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		ev.Timestamp = time.Date(2026, 5, 12, 13, 10, 0, (len(evs)+1)*int(time.Millisecond), time.UTC)
		evs = append(evs, ev)
	}
	if err := fx.mgr.Flush(ctx, append([]ingest.Event(nil), evs...)); err != nil {
		t.Fatal(err)
	}
	from, whole := math.MaxInt, 0
	for _, ev := range evs {
		if !ev.IsSplit() {
			whole++
		} else if ev.SplitAt() < from {
			from = ev.SplitAt()
		}
	}
	if whole == 0 || from < 4 {
		t.Fatalf("%d whole lines, split rows from %d: the file must mix both", whole, from)
	}
	id := fx.mgr.SegmentID(evs[0].Timestamp)
	path := split394Seal(t, fx, id)
	seg, err := fx.cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	filters, values := rawRangeFilters394(evs, from)
	key := func(ts time.Time) string { return ts.Format("05.000") }

	// The footer's offset, per file, and the clause it gives.
	known := func(label string, want int64, wantOK bool) {
		t.Helper()
		exec := query.NewExecutor(fx.cat, fx.mgr, nil)
		defer exec.Close()
		got, ok, err := exec.SplitFromForTest(ctx, seg)
		if err != nil || ok != wantOK || (ok && got != want) {
			t.Fatalf("%s: split rows from %d (known %v), want %d (%v): %v", label, got, ok, want, wantOK, err)
		}
	}
	// rows checks every filter against lines, the file's rows as sent:
	// through the executor with rest compared alone where the footer
	// allows, and with every row compared in the row by row form.
	// every takes one filter in so many, and both runs the row by row
	// form too.
	rows := func(label string, lines map[string]ingest.Event, every int, both bool) {
		t.Helper()
		bad := 0
		for _, on := range []bool{true, false} {
			if !on && !both {
				continue
			}
			restore := query.SetLineRangeOnRestForTest(on)
			exec := query.NewExecutor(fx.cat, fx.mgr, nil)
			for i, f := range filters {
				if i%every != 0 {
					continue
				}
				var want []string
				for k, ev := range lines {
					if query.Match(f, ev) {
						want = append(want, k)
					}
				}
				sort.Strings(want)
				req := snapshotRange
				req.Filter = f
				var got []string
				if _, err := stream(t, exec, req, query.StreamAll, func(ev query.ResultEvent) { got = append(got, key(ev.Timestamp)) }); err != nil {
					t.Fatalf("%s: %+v: %v", label, f, err)
				}
				sort.Strings(got)
				n := int64(len(want))
				var err error
				if i%4 == 0 {
					n, _, _, _, err = exec.Count(ctx, req, 0)
				}
				if err != nil || fmt.Sprint(got) != fmt.Sprint(want) || n != int64(len(want)) {
					t.Errorf("%s, rest alone %v: %+v: rows %v and a count of %d, the lines give %v: %v", label, on, f, got, n, want, err)
					if bad++; bad > 10 {
						t.FailNow()
					}
				}
			}
			exec.Close()
			restore()
		}
	}
	sent := map[string]ingest.Event{}
	for _, ev := range evs {
		sent[key(ev.Timestamp)] = ev
	}

	known("as sealed", int64(from), true)
	rows("as sealed", sent, 1, true)

	// The clause: rest alone only for a value that ends before the
	// smallest offset, never at it.
	for _, v := range values {
		for _, op := range []query.Op{query.OpGt, query.OpGte, query.OpLt, query.OpLte} {
			leaf := query.Leaf{Field: "raw", Op: op, Value: v}
			c, err := query.WhereForTest(leaf, query.SplitFromLayoutForTest(int64(from)))
			if err != nil {
				t.Fatal(err)
			}
			if alone := query.MaskCondsForTest(c) == 0; alone != (len(v) < from) || alone != strings.Contains(c.SQL, "rest") {
				t.Fatalf("raw %s %q with split rows from %d: rest alone %v: %s", op, v, from, alone, c.SQL)
			}
			for label, layout := range map[string]query.Layout{"an open segment": query.OpenLayoutForTest(), "a file with no offset known": query.Layout(nil).WithSchema(query.SchemaV2)} {
				c, err := query.WhereForTest(leaf, layout)
				if err != nil || query.MaskCondsForTest(c) != 1 || strings.Contains(c.SQL, "rest") {
					t.Fatalf("%s: raw %s %q compares rest alone: %s: %v", label, op, v, c.SQL, err)
				}
			}
			c, err = query.WhereForTest(leaf, query.SplitFromLayoutForTest(int64(from)).WithSchema(query.SchemaV1))
			if err != nil || strings.Contains(c.SQL, "rest") {
				t.Fatalf("version 1: raw %s %q reads rest: %s: %v", op, v, c.SQL, err)
			}
		}
	}
	// A number is compared in SQL, where text against a number fails as
	// it does on raw: with rest, which is a number only where the line is.
	for _, layout := range []query.Layout{query.SplitFromLayoutForTest(1 << 20), query.OpenLayoutForTest()} {
		if c, err := query.WhereForTest(query.Leaf{Field: "raw", Op: query.OpGt, Value: 5.0}, layout); err != nil || query.MaskCondsForTest(c) != 0 || !strings.Contains(c.SQL, "rest") {
			t.Fatalf("a number: %s: %v", c.SQL, err)
		}
	}

	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rewrite := func(sel string) {
		t.Helper()
		tmp := path + ".next"
		if err := os.WriteFile(path+".good", good, 0o600); err != nil {
			t.Fatal(err)
		}
		split394Exec(t, `COPY (`+strings.ReplaceAll(sel, "FILE", "read_parquet('"+path+".good')")+` ORDER BY "timestamp") TO '`+tmp+`' (FORMAT PARQUET, ROW_GROUP_SIZE 64)`)
		if err := os.Rename(tmp, path); err != nil {
			t.Fatal(err)
		}
	}

	// A line that ends where its message starts, with the smallest
	// offset: its rest is the value of length from, and its line is
	// longer. Only an offset past the value's end lets rest stand in.
	var first ingest.Event
	for _, ev := range evs {
		if ev.SplitAt() == from {
			first = ev
			break
		}
	}
	rewrite(fmt.Sprintf(`SELECT * REPLACE (CASE WHEN epoch_us("timestamp") = %d THEN decode(encode(rest)[1:message_at]) ELSE rest END AS rest) FROM FILE`, first.Timestamp.UnixMicro()))
	cut := map[string]ingest.Event{}
	for k, ev := range sent {
		if k == key(first.Timestamp) {
			ev.Rest = ev.Rest[:from]
			if got := ev.RawLine(); len(got) <= from || got[:from] != ev.Rest {
				t.Fatalf("the cut line is %q", got)
			}
		}
		cut[k] = ev
	}
	known("a line that ends at its message", int64(from), true)
	rows("a line that ends at its message", cut, 1, true)

	// Whole lines only: every row group's offsets are NULL, and any
	// value compares rest.
	func() {
		c, err := duckdb.Open(ctx, "", "")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.DB().ExecContext(ctx, `CREATE TABLE lines (us BIGINT, line VARCHAR)`); err != nil {
			t.Fatal(err)
		}
		for _, ev := range evs {
			if _, err := c.DB().ExecContext(ctx, `INSERT INTO lines VALUES (?, decode(?::BLOB))`, ev.Timestamp.UnixMicro(), []byte(ev.RawLine())); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := c.DB().ExecContext(ctx, `COPY (SELECT f.* REPLACE (l.line AS rest, NULL::INTEGER AS message_at) FROM read_parquet('`+path+`') f JOIN lines l ON epoch_us(f."timestamp") = l.us ORDER BY f."timestamp") TO '`+path+`.next' (FORMAT PARQUET, ROW_GROUP_SIZE 64)`); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".next", path); err != nil {
			t.Fatal(err)
		}
	}()
	known("whole lines only", math.MaxInt32, true)
	rows("whole lines only", sent, 3, true)

	// The offset in a type Logpond does not write: nothing is known.
	rewrite(`SELECT * REPLACE (message_at::BIGINT AS message_at) FROM FILE`)
	known("offsets as BIGINT", 0, false)
	rows("offsets as BIGINT", sent, 5, false)

	// The same file as an import: its offsets are not trusted.
	if err := os.WriteFile(path, good, 0o600); err != nil {
		t.Fatal(err)
	}
	known("put back", int64(from), true)
	imported := seg
	imported.State = catalog.StateRehydrated
	exec := query.NewExecutor(fx.cat, fx.mgr, nil)
	if got, ok, err := exec.SplitFromForTest(ctx, imported); err != nil || ok {
		t.Fatalf("an imported file: split rows from %d (known %v): %v", got, ok, err)
	}
	exec.Close()

	// Version 1: no offset, and raw is a column.
	if err := schema2test.Version1(ctx, path); err != nil {
		t.Fatal(err)
	}
	known("version 1", 0, false)
	rows("version 1", sent, 5, false)
}

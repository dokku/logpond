package query_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	driver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

const (
	bad425  = "202605121300"
	good425 = "202605121200"
)

// copy425 is the Parquet at src, 20 times over, with the columns sel.
func copy425(t *testing.T, src, sel, codec string) []byte {
	t.Helper()
	db, err := duckdb.Open(context.Background(), "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	out := filepath.Join(t.TempDir(), "copy.parquet")
	if _, err := db.DB().Exec(fmt.Sprintf("COPY (SELECT %s FROM (SELECT a.* FROM read_parquet('%s') a, range(20) ORDER BY timestamp)) TO '%s' (FORMAT parquet, COMPRESSION %s)", sel, src, out, codec)); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func footerStart425(b []byte) int {
	n := len(b)
	return n - 8 - int(uint32(b[n-8])|uint32(b[n-7])<<8|uint32(b[n-6])<<16|uint32(b[n-5])<<24)
}

// chunk425 is where column's only chunk is in the file b.
func chunk425(t *testing.T, b []byte, column string) (from, to int) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "chunk.parquet")
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := duckdb.Open(context.Background(), "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var size int
	if err := db.DB().QueryRow("SELECT coalesce(dictionary_page_offset, data_page_offset), total_compressed_size FROM parquet_metadata('"+p+"') WHERE path_in_schema = ?", column).Scan(&from, &size); err != nil {
		t.Fatal(err)
	}
	return from, from + size
}

// damage425 are ways a file with the right columns cannot be read. Each
// is of the file at src; every one fails a read of message.
var damage425 = []struct {
	name, says string
	make       func(t *testing.T, src string) []byte
}{
	{"compressed page", "some of its data is damaged or missing", func(t *testing.T, src string) []byte {
		b := copy425(t, src, "*", "zstd")
		from, to := chunk425(t, b, "message")
		clear(b[from+(to-from)/2 : to])
		return b
	}},
	{"page header", "some of its data is damaged or missing", func(t *testing.T, src string) []byte {
		b := copy425(t, src, "*", "zstd")
		from, _ := chunk425(t, b, "message")
		copy(b[from:], bytes.Repeat([]byte{0xff}, 12))
		return b
	}},
	{"not UTF-8", "a text column holds bytes that are not UTF-8", func(t *testing.T, src string) []byte {
		b := copy425(t, src, "*", "uncompressed")
		from, to := chunk425(t, b, "message")
		copy(b[from:to], bytes.ReplaceAll(b[from:to], []byte("msg"), []byte("\xffsg")))
		return b
	}},
	{"rows it does not have", "some of its data is damaged or missing", func(t *testing.T, src string) []byte {
		return claim425(copy425(t, src, "*", "zstd"))
	}},
	{"cut in the middle", "some of its data is damaged or missing", func(t *testing.T, src string) []byte {
		b := copy425(t, src, "*", "zstd")
		from, _ := chunk425(t, b, "message")
		// The columns before message stay where they are. The footer guard
		// of an import looks at each offset alone.
		return append(slices.Clone(b[:from+10]), b[footerStart425(b)-10:]...)
	}},
}

// claim425 has the footer of a file with 120 rows say 8,191.
func claim425(b []byte) []byte {
	at := footerStart425(b)
	return append(slices.Clone(b[:at]), bytes.ReplaceAll(b[at:], []byte{0xf0, 0x01}, []byte{0xfe, 0x7f})...)
}

// fixture425 seals the hours 12 and 13 and puts what make gives in place
// of 13's file: as Logpond's own, or as an import.
func fixture425(t *testing.T, state string, pool bool, make func(t *testing.T, src string) []byte) (*query.Executor, *catalog.Catalog, string) {
	t.Helper()
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	if pool {
		if err := exec.SetSealedReads(query.SealedReadOptions{Limit: 512 << 20, EventSize: 1024, MaxThreads: 2, Floor: 32 << 20, TempDir: t.TempDir()}); err != nil {
			t.Fatal(err)
		}
	}
	hours := []int{12, 13}
	if state == catalog.StateRehydrated {
		hours = hours[:1]
	}
	for _, h := range hours {
		advance(time.Date(2026, 5, 12, h, 10, 0, 0, time.UTC))
		if err := mgr.Flush(ctx, mixedFormatEvents(t, h)); err != nil {
			t.Fatal(err)
		}
	}
	advance(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if state == catalog.StateRehydrated {
		src, _ := wrongParquet(t, "*")
		path := filepath.Join(t.TempDir(), "import.parquet")
		if err := os.WriteFile(path, make(t, src), 0o600); err != nil {
			t.Fatal(err)
		}
		from := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
		if err := cat.InsertImportedSegment(ctx, catalog.ImportedSegment{ID: bad425, TimeStart: from, TimeEnd: from.Add(time.Hour),
			RowCount: 120, LocalPath: path, ParquetSHA256: strings.Repeat("0", 64), SchemaVersion: 1}); err != nil {
			t.Fatal(err)
		}
		return exec, cat, path
	}
	seg, err := cat.GetSegment(ctx, bad425)
	if err != nil {
		t.Fatal(err)
	}
	path := seg.LocalPath.String
	b := make(t, path)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return exec, cat, path
}

// answer425 is what a read says: the events it holds of each segment, or
// how many in all under "", and the segments it left out.
type answer425 struct {
	events map[string]int
	wrong  map[string]string
}

// reads425 are the kinds of read, each reading message.
var reads425 = map[string]func(*query.Executor) (answer425, error){
	"page":            page425(func(*query.Request) {}),
	"page, oldest":    page425(func(r *query.Request) { r.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}} }),
	"page, by host":   page425(func(r *query.Request) { r.Sort = []query.SortKey{{Field: "host", Order: "asc"}} }),
	"page, by term":   page425(func(r *query.Request) { r.Search = "sg" }),
	"page and facets": page425(func(r *query.Request) { r.Search, r.Facets = "sg", facets425 }),
	"facets": func(e *query.Executor) (answer425, error) {
		r := range425()
		r.Facets, r.Limit = facets425, 1
		r.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}}
		resp, err := e.Run(context.Background(), r)
		out := answer425{map[string]int{}, resp.WrongColumns}
		for name, f := range resp.Facets {
			for _, v := range f.Values {
				out.events[name] += int(v.Count)
			}
		}
		if err == nil && (out.events["level"] != out.events["service"] || out.events["level"] != out.events["source"] || out.events["level"] != out.events["user"]) {
			err = fmt.Errorf("the facets disagree: %v", out.events)
		}
		return answer425{map[string]int{"": out.events["level"]}, resp.WrongColumns}, err
	},
	"histogram": func(e *query.Executor) (answer425, error) {
		h, err := e.Histogram(context.Background(), range425())
		return answer425{map[string]int{"": int(h.Total)}, h.WrongColumns}, err
	},
	"count": func(e *query.Executor) (answer425, error) {
		ctx, un := query.WithUnavailable(context.Background())
		n, _, _, _, err := e.Count(ctx, range425(), 0)
		return answer425{map[string]int{"": int(n)}, un.WrongColumns()}, err
	},
	"export": export425(func(r *query.Request) {}),
}

var facets425 = []query.FacetSpec{{Name: "level", Field: "level", CardinalityCap: 50}, {Name: "service", Field: "service", CardinalityCap: 50},
	{Name: "source", Field: "source", CardinalityCap: 50}, {Name: "user", Field: "attributes.user_id", CardinalityCap: 50}}

func range425() query.Request {
	r := wrongRange()
	r.Limit = 1000
	r.Filter = query.Leaf{Field: "message", Op: query.OpNeq, Value: "zzz"}
	return r
}

func page425(change func(*query.Request)) func(*query.Executor) (answer425, error) {
	return func(e *query.Executor) (answer425, error) {
		r := range425()
		change(&r)
		resp, err := e.Run(context.Background(), r)
		out := answer425{map[string]int{}, resp.WrongColumns}
		for _, ev := range resp.Events {
			out.events[ev.SegmentID]++
		}
		return out, err
	}
}

func export425(change func(*query.Request)) func(*query.Executor) (answer425, error) {
	return func(e *query.Executor) (answer425, error) {
		ctx := context.Background()
		r := range425()
		change(&r)
		x, err := e.PrepareExport(ctx, r)
		if err != nil {
			return answer425{}, err
		}
		defer x.Close()
		out := answer425{map[string]int{}, nil}
		for _, id := range x.Skipped() {
			// An export names the segment, not the reason.
			out.wrong = map[string]string{id: ""}
		}
		_, err = x.Stream(ctx, query.StreamAll, func(ev query.ResultEvent) error {
			out.events[ev.SegmentID]++
			return nil
		})
		return out, err
	}
}

// leftOut425 fails the test unless the read answered with the good hour's
// events alone and named the other.
func leftOut425(t *testing.T, what, says string, got answer425, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("%s: %v", what, err)
		return
	}
	n := 0
	for id, c := range got.events {
		if n += c; id == bad425 {
			t.Errorf("%s: %d events of the damaged segment", what, c)
		}
	}
	if w, ok := got.wrong[bad425]; n != 6 || len(got.wrong) != 1 || !ok || w != "" && w != says {
		t.Errorf("%s: %v, left out %v; want 6 events and %q", what, got.events, got.wrong, says)
	}
}

// #425: whichever read comes upon the damage first leaves the segment out
// and says so, and so does every read after it.
func TestUnreadable425_EachRead(t *testing.T) {
	for i, state := range []string{catalog.StateRehydrated, catalog.StateSealed} {
		for _, d := range damage425 {
			pool := i == 0
			{
				t.Run(fmt.Sprintf("%s/%s/pool %v", state, d.name, pool), func(t *testing.T) {
					exec, _, _ := fixture425(t, state, pool, d.make)
					for _, first := range slices.Sorted(maps.Keys(reads425)) {
						query.ForgetFooters425(exec)
						got, err := reads425[first](exec)
						leftOut425(t, first, d.says, got, err)
						// Nothing reads the file again.
						undo := query.Statements425(func(seg, form string) error {
							if seg == bad425 {
								t.Errorf("after %s, a %s statement read the segment", first, form)
							}
							return nil
						}, nil)
						for _, then := range []string{"page", "count", "histogram", "facets", "export"} {
							got, err := reads425[then](exec)
							leftOut425(t, first+", then "+then, d.says, got, err)
						}
						undo()
					}
				})
			}
		}
	}
}

// #425: a histogram from stored counts leaves out the segment as the
// other reads do: once it is known, and when its own read of a part of a
// minute finds out.
func TestUnreadable425_StoredCounts(t *testing.T) {
	ctx := context.Background()
	exec, _, _ := fixture425(t, catalog.StateSealed, true, func(t *testing.T, src string) []byte {
		b := copy425(t, src, "*", "zstd")
		for _, c := range []string{"timestamp", "message"} {
			from, to := chunk425(t, b, c)
			clear(b[from+(to-from)/3 : to])
		}
		return b
	})
	r := wrongRange()
	h, err := exec.Histogram(ctx, r)
	if err != nil || h.Total != 12 {
		t.Fatalf("from stored counts alone: %d, %v", h.Total, err)
	}
	part := r
	part.To = time.Date(2026, 5, 12, 13, 25, 30, 0, time.UTC) // within an event's minute
	h, err = exec.Histogram(ctx, part)
	leftOut425(t, "with a part of a minute", "some of its data is damaged or missing", answer425{map[string]int{"": int(h.Total)}, h.WrongColumns}, err)
	h, err = exec.Histogram(ctx, r)
	leftOut425(t, "once it is known", "some of its data is damaged or missing", answer425{map[string]int{"": int(h.Total)}, h.WrongColumns}, err)
}

// #425: a page after one that had the segment's events goes on with the
// other segments: none twice, none of theirs missing.
func TestUnreadable425_NextPage(t *testing.T) {
	ctx := context.Background()
	exec, _, path := fixture425(t, catalog.StateSealed, true, func(t *testing.T, src string) []byte { return copy425(t, src, "*", "zstd") })
	r := wrongRange()
	r.Limit = 10
	seen := map[string]bool{}
	first, err := exec.Run(ctx, r)
	if err != nil || len(first.Events) != 10 || first.NextCursor == "" {
		t.Fatalf("%d events, %v", len(first.Events), err)
	}
	for _, ev := range first.Events {
		seen[ev.ID] = true
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	from, to := chunk425(t, b, "message")
	clear(b[from+(to-from)/2 : to])
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	r.Cursor = first.NextCursor
	next, err := exec.Run(ctx, r)
	if err != nil || len(next.Events) != 6 || len(next.WrongColumns) != 1 {
		t.Fatalf("next page: %d events, left out %v, %v", len(next.Events), next.WrongColumns, err)
	}
	for _, ev := range next.Events {
		if seen[ev.ID] || ev.SegmentID != good425 {
			t.Errorf("an event twice, or of the damaged segment: %s", ev.ID)
		}
	}
	// A link to an event of the damaged file says so, rather than that it
	// is no longer stored.
	if _, err := exec.Event(ctx, first.Events[0].ID); !errors.As(err, new(*query.WrongColumnsError)) || !strings.Contains(query.PublicMessage(err), "some of its data is damaged") {
		t.Errorf("an event of it: %v", err)
	}
	if _, err := exec.Event(ctx, next.Events[0].ID); err != nil {
		t.Errorf("an event of the other: %v", err)
	}
}

// #425: damage that an export comes upon after it chose its rows fails
// it, and the next one leaves the segment out from the start.
func TestUnreadable425_ExportUnderWay(t *testing.T) {
	ctx := context.Background()
	exec, _, _ := fixture425(t, catalog.StateRehydrated, true, damage425[0].make)
	r := range425()
	r.Filter = nil // the keys do not read message
	x, err := exec.PrepareExport(ctx, r)
	if err != nil || len(x.Skipped()) != 0 {
		t.Fatalf("skipped %v, %v", x.Skipped(), err)
	}
	_, err = x.Stream(ctx, query.StreamAll, func(query.ResultEvent) error { return nil })
	x.Close()
	if !errors.As(err, new(*query.WrongColumnsError)) {
		t.Fatalf("the export under way ended with %v", err)
	}
	got, err := export425(func(r *query.Request) { r.Filter = nil })(exec)
	leftOut425(t, "the next export", "", got, err)
}

// #425: an export that comes upon the damage after it handed rows on fails
// once, hands no row on twice and leaves a finding, so that the next one
// leaves the segment out.
func TestUnreadable425_ExportAfterRows(t *testing.T) {
	ctx := context.Background()
	for _, pool := range []bool{true, false} {
		t.Run(fmt.Sprintf("pool %v", pool), func(t *testing.T) {
			// 24,000 rows in small row groups, the oldest of them damaged.
			exec, _, _ := fixture425(t, catalog.StateSealed, pool, func(t *testing.T, src string) []byte {
				out := filepath.Join(t.TempDir(), "many.parquet")
				db, err := duckdb.Open(ctx, "", "128MB")
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = db.Close() }()
				if _, err := db.DB().Exec(fmt.Sprintf(`COPY (SELECT a.* REPLACE (a.message || md5(i::VARCHAR) AS message, 'z' AS service, a.timestamp - to_microseconds(i) AS timestamp)
						FROM read_parquet('%s') a, range(4000) r(i) ORDER BY timestamp DESC) TO '%s' (FORMAT parquet, ROW_GROUP_SIZE 2048)`, src, out)); err != nil {
					t.Fatal(err)
				}
				var from, size int
				if err := db.DB().QueryRow("SELECT coalesce(dictionary_page_offset, data_page_offset), total_compressed_size FROM parquet_metadata('"+out+"') WHERE path_in_schema = 'message' ORDER BY row_group_id DESC LIMIT 1").Scan(&from, &size); err != nil {
					t.Fatal(err)
				}
				b, err := os.ReadFile(out)
				if err != nil {
					t.Fatal(err)
				}
				clear(b[from+size/2 : from+size])
				return b
			})
			defer query.SetExportWindowForTest(256, 256<<10)()
			r := wrongRange()
			r.Limit = 100000
			x, err := exec.PrepareExport(ctx, r)
			if err != nil || len(x.Skipped()) != 0 {
				t.Fatalf("skipped %v, %v", x.Skipped(), err)
			}
			rows, seen := 0, map[string]bool{}
			_, err = x.Stream(ctx, query.StreamAll, func(ev query.ResultEvent) error {
				k := ev.Timestamp.String() + ev.Message.String
				if rows++; seen[k] {
					return fmt.Errorf("row %d is there twice", rows)
				}
				seen[k] = true
				return nil
			})
			x.Close()
			if rows == 0 || !errors.As(err, new(*query.WrongColumnsError)) {
				t.Fatalf("after %d rows: %v", rows, err)
			}
			got, err := export425(func(r *query.Request) { r.Filter = nil })(exec)
			leftOut425(t, "the next export", "", got, err)
		})
	}
}

// #425: the same for an export on another sort, which hands rows on while
// its statement runs. DuckDB sorts before the first one, so here the file
// is damaged by the caller, who then gives the error that DuckDB would.
func TestUnreadable425_SortedExportAfterRows(t *testing.T) {
	ctx := context.Background()
	for _, pool := range []bool{true, false} {
		var bad []byte
		exec, _, path := fixture425(t, catalog.StateSealed, pool, func(t *testing.T, src string) []byte {
			good := copy425(t, src, "* REPLACE ('z' AS service)", "zstd")
			bad = slices.Clone(good)
			from, to := chunk425(t, bad, "message")
			clear(bad[from+(to-from)/2 : to])
			return good
		})
		r := wrongRange()
		r.Limit, r.Sort = 1000, []query.SortKey{{Field: "service", Order: "desc"}}
		x, err := exec.PrepareExport(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		rows := 0
		n, err := x.Stream(ctx, query.StreamAll, func(ev query.ResultEvent) error {
			if rows++; rows == 6 {
				if ev.SegmentID != bad425 {
					t.Errorf("the first segment read is %s", ev.SegmentID)
				}
				if err := os.WriteFile(path, bad, 0o600); err != nil {
					t.Error(err)
				}
				return &driver.Error{Type: driver.ErrorTypeInvalid, Msg: "Invalid Error: Out of buffer"}
			}
			return nil
		})
		x.Close()
		if n != 5 || rows != 6 || !errors.As(err, new(*query.WrongColumnsError)) {
			t.Errorf("pool %v: %d rows handed on, %d said, %v", pool, rows, n, err)
		}
		got, err := export425(func(r *query.Request) { r.Filter = nil })(exec)
		leftOut425(t, "the next export", "", got, err)
	}
}

// #425: nor does such an export hand a row on twice, or leave a finding
// against a file that reads well when it is looked at again.
func TestUnreadable425_SortedExportOnce(t *testing.T) {
	ctx := context.Background()
	for _, pool := range []bool{true, false} {
		exec, _, _ := fixture425(t, catalog.StateSealed, pool, func(t *testing.T, src string) []byte { return copy425(t, src, "*", "zstd") })
		r := wrongRange()
		r.Limit, r.Sort = 1000, []query.SortKey{{Field: "service", Order: "desc"}}
		x, err := exec.PrepareExport(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		cause := &driver.Error{Type: driver.ErrorTypeInvalid, Msg: "Invalid Error: Out of buffer"}
		rows := 0
		_, err = x.Stream(ctx, query.StreamAll, func(query.ResultEvent) error {
			if rows++; rows == 6 {
				return cause
			}
			return nil
		})
		x.Close()
		if rows != 6 || !errors.Is(err, cause) {
			t.Errorf("pool %v: %d rows, %v", pool, rows, err)
		}
		if got, err := export425(func(r *query.Request) { r.Filter = nil })(exec); err != nil || len(got.wrong) != 0 || got.events[bad425] != 120 {
			t.Errorf("pool %v, the next export: %v, left out %v, %v", pool, got.events, got.wrong, err)
		}
	}
}

// #425: a footer that fails with a text not seen before costs a rehydrated
// segment, which can come from anywhere, and not the healthy hour beside
// it. For a segment that Logpond sealed it stays an error. A known text
// costs either.
func TestUnreadable425_UnlistedFooterText(t *testing.T) {
	damage := func(t *testing.T, src string) []byte {
		b := copy425(t, src, "*", "zstd")
		at := footerStart425(b)
		// The converted type of message, from UTF8 to MAP, which a column has
		// not. (One that Parquet does not know fails as Thrift since DuckDB
		// 1.5, before the reader looks at it.)
		out := bytes.Replace(b[at:], []byte("\x07message\x25\x00"), []byte("\x07message\x25\x02"), 1)
		if bytes.Equal(out, b[at:]) {
			t.Fatal("no converted type to damage")
		}
		return append(slices.Clone(b[:at]), out...)
	}
	for _, listed := range []bool{true, false} {
		for _, state := range []string{catalog.StateRehydrated, catalog.StateSealed} {
			t.Run(fmt.Sprintf("listed %v/%s", listed, state), func(t *testing.T) {
				if !listed {
					defer query.NoFooterTexts425()()
				}
				exec, _, _ := fixture425(t, state, true, damage)
				for _, read := range []string{"page", "count", "facets", "export"} {
					query.ForgetFooters425(exec)
					got, err := reads425[read](exec)
					if listed || state == catalog.StateRehydrated {
						leftOut425(t, read, "its footer is damaged", got, err)
					} else if err == nil || errors.As(err, new(*query.WrongColumnsError)) || !strings.Contains(err.Error(), "Unsupported converted type") {
						t.Errorf("%s: %v, want DuckDB's error", read, err)
					}
				}
			})
		}
	}
}

// #425: attributes that are not JSON do not cost the segment. Every event
// comes back, one with such attributes as an event without any, and a
// filter, its negation, a count, a page and a facet agree on them.
func TestUnreadable425_AttributesNotJSON(t *testing.T) {
	ctx := context.Background()
	for _, value := range []string{`{"user_id":`, `none`, ``, "bytes"} {
		for i, state := range []string{catalog.StateRehydrated, catalog.StateSealed} {
			pool := i == 0
			{
				t.Run(fmt.Sprintf("%q/%s/pool %v", value, state, pool), func(t *testing.T) {
					sel := func(with string) func(*testing.T, string) []byte {
						return func(t *testing.T, src string) []byte {
							return copy425(t, src, "* REPLACE (CASE WHEN message LIKE 'msg 3%' THEN "+with+" ELSE attributes::VARCHAR END AS attributes)", "zstd")
						}
					}
					bad := sel("'" + value + "'")
					if value == "bytes" { // in a column of JSON's own type, as Logpond writes it
						bad = func(t *testing.T, src string) []byte {
							b := copy425(t, src, `* REPLACE (CASE WHEN message LIKE 'msg 3%' THEN '{"bad":true}'::JSON ELSE attributes::JSON END AS attributes)`, "uncompressed")
							out := bytes.ReplaceAll(b, []byte(`{"bad":true}`), []byte(`x"bad":true}`))
							if bytes.Equal(b, out) {
								t.Fatal("no attributes to damage")
							}
							return out
						}
					}
					exec, _, _ := fixture425(t, state, pool, bad)
					if value == "bytes" {
						// Nothing can read past such a value.
						for _, read := range []string{"page", "facets", "page, oldest", "page, by term", "page and facets"} {
							query.ForgetFooters425(exec)
							got, err := reads425[read](exec)
							leftOut425(t, read, "its attributes hold text that is not JSON", got, err)
						}
						return
					}
					want, _, _ := fixture425(t, state, pool, sel("NULL"))
					user := func(op query.Op, not bool) query.Node {
						l := query.Leaf{Field: "attributes.user_id", Op: op, Value: 40}
						if not {
							return query.Group{Op: "and", Not: true, Children: []query.Node{l}}
						}
						return l
					}
					for name, filter := range map[string]query.Node{
						"none": nil, "eq": user(query.OpEq, false), "neq": user(query.OpNeq, false),
						"not eq": user(query.OpEq, true), "exists": user(query.OpExists, false), "not exists": user(query.OpExists, true),
					} {
						events := -1
						for _, read := range slices.Sorted(maps.Keys(reads425)) {
							if read == "histogram" && name == "none" {
								continue // from the counts stored for the file that was there before
							}
							set := func(r *query.Request) { r.Filter = filter }
							run := func(e *query.Executor) (int, error) {
								query.ForgetFooters425(e)
								var got answer425
								var err error
								switch {
								case strings.HasPrefix(read, "page"):
									got, err = page425(func(r *query.Request) {
										set(r)
										if read == "page and facets" {
											r.Facets = facets425
										}
									})(e)
								case read == "export":
									got, err = export425(set)(e)
								case read == "count":
									r := range425()
									set(&r)
									var n int64
									cctx, un := query.WithUnavailable(ctx)
									n, _, _, _, err = e.Count(cctx, r, 0)
									got = answer425{map[string]int{"": int(n)}, un.WrongColumns()}
								case read == "histogram":
									r := range425()
									set(&r)
									h, herr := e.Histogram(ctx, r)
									got, err = answer425{map[string]int{"": int(h.Total)}, h.WrongColumns}, herr
								case read == "facets":
									r := range425()
									set(&r)
									r.Facets = facets425
									resp, rerr := e.Run(ctx, r)
									n := 0
									for _, v := range resp.Facets["level"].Values {
										n += int(v.Count)
									}
									got, err = answer425{map[string]int{"": n}, resp.WrongColumns}, rerr
								}
								if len(got.wrong) != 0 {
									t.Errorf("%s, %s: left out %v", name, read, got.wrong)
								}
								n := 0
								for _, c := range got.events {
									n += c
								}
								return n, err
							}
							n, err := run(exec)
							w, werr := run(want)
							if err != nil || werr != nil || n != w {
								t.Errorf("%s, %s: %d events, %v; with NULL %d, %v", name, read, n, err, w, werr)
							}
							if events < 0 {
								events = n
							} else if n != events {
								t.Errorf("%s: %s has %d events, another read %d", name, read, n, events)
							}
						}
					}
					r := range425()
					r.Search = `"msg 3 at 13"`
					r.Limit = 1
					query.ForgetFooters425(exec)
					r.Filter = user(query.OpEq, true) // finds out
					if _, err := exec.Run(ctx, r); err != nil {
						t.Fatal(err)
					}
					r.Filter = nil
					resp, err := exec.Run(ctx, r)
					if err != nil || len(resp.Events) != 1 || resp.Events[0].Attributes != "{}" {
						t.Errorf("the event itself, once it is known: %+v, %v", resp.Events, err)
					}
				})
			}
		}
	}
}

// #425: trouble that can pass is an error of the request, and the next
// one has every event.
func TestUnreadable425_PassingErrors(t *testing.T) {
	duck := func(typ driver.ErrorType, msg string) error { return &driver.Error{Type: typ, Msg: msg} }
	page := duck(driver.ErrorTypeInvalidInput, `Invalid Input Error: Failed to read file "x": ZSTD Decompression failure`)
	cases := []struct {
		name     string
		err      error
		allocate error
		cancel   bool
	}{
		{name: "out of memory", err: duck(driver.ErrorTypeOutOfMemory, "Out of Memory Error: failed to allocate data of size 16.0 KiB")},
		{name: "a full spill", err: duck(driver.ErrorTypeOutOfMemory, "Out of Memory Error: failed to offload data block of size 256.0 KiB")},
		{name: "malloc", err: duck(driver.ErrorTypeInvalid, "Invalid Error: std::bad_alloc")},
		{name: "a full disk", err: duck(driver.ErrorTypeIO, `IO Error: Could not write file "/x/duckdb_temp": No space left on device`)},
		{name: "too many files", err: duck(driver.ErrorTypeIO, `IO Error: Cannot open file "/x": Too many open files`)},
		{name: "a file removed", err: duck(driver.ErrorTypeIO, `IO Error: No files found that match the pattern "/x"`)},
		{name: "the disk", err: duck(driver.ErrorTypeIO, `IO Error: Could not read from file "/x": Input/output error`)},
		{name: "interrupted", err: duck(driver.ErrorTypeInterrupt, "INTERRUPT Error: Interrupted!")},
		{name: "DuckDB's own", err: duck(driver.ErrorTypeInternal, "INTERNAL Error: Out of buffer")},
		{name: "a value of the request", err: duck(driver.ErrorTypeInvalidInput, "Invalid Input Error: missing ): (")},
		{name: "damage quoted later in the text", err: duck(driver.ErrorTypeInvalidInput, "Invalid Input Error: x Malformed JSON at byte 1")},
		{name: "a deadline", err: context.DeadlineExceeded},
		{name: "a decompressor without memory", err: page, allocate: errors.New("no memory")},
		{name: "damage, but cancelled", err: page, cancel: true},
	}
	for _, pool := range []bool{true, false} {
		exec, _, _ := fixture425(t, catalog.StateRehydrated, pool, func(t *testing.T, src string) []byte { return copy425(t, src, "*", "zstd") })
		for _, c := range cases {
			for _, read := range []string{"page", "page and facets", "count", "histogram", "export"} {
				if isMemory := strings.Contains(c.err.Error(), "Out of Memory"); isMemory && read == "page and facets" {
					continue // the facets answer without the fold
				}
				ctx, cancel := context.WithCancel(context.Background())
				undo := query.Statements425(func(seg, _ string) error {
					if seg == bad425 {
						if c.cancel {
							cancel() // while the statement runs
						}
						return c.err
					}
					return nil
				}, func() error { return c.allocate })
				var err error
				if c.cancel {
					_, err = exec.Run(ctx, range425())
				} else {
					_, err = reads425[read](exec)
				}
				undo()
				cancel()
				if err == nil || errors.As(err, new(*query.WrongColumnsError)) {
					t.Errorf("pool %v, %s, %s: %v, want an error of its own", pool, c.name, read, err)
				}
				got, err := reads425[read](exec)
				if n := got.events[""] + got.events[good425] + got.events[bad425]; err != nil || n != 126 || len(got.wrong) != 0 {
					t.Errorf("pool %v, %s, then %s again: %v, left out %v, %v", pool, c.name, read, got.events, got.wrong, err)
				}
			}
		}
		// A read that fails once and then works is whole. Each on an
		// executor of its own, which has no matches kept from another.
		for read := range reads425 {
			exec, _, _ := fixture425(t, catalog.StateRehydrated, pool, func(t *testing.T, src string) []byte { return copy425(t, src, "*", "zstd") })
			failed := false
			undo := query.Statements425(func(seg, _ string) error {
				if seg == bad425 && !failed {
					failed = true
					return page
				}
				return nil
			}, nil)
			got, err := reads425[read](exec)
			undo()
			if n := got.events[""] + got.events[good425] + got.events[bad425]; err != nil || !failed || n != 126 || len(got.wrong) != 0 {
				t.Errorf("pool %v, %s after one failure: %v, left out %v, %v", pool, read, got.events, got.wrong, err)
			}
		}
	}
}

// #425: a file put right in place is read at once, and one left alone
// long enough is tried again.
func TestUnreadable425_Remembered(t *testing.T) {
	exec, _, path := fixture425(t, catalog.StateSealed, true, damage425[0].make)
	statements := 0
	defer query.Statements425(func(seg, _ string) error {
		if seg == bad425 {
			statements++
		}
		return nil
	}, nil)()
	read := func(what string, want int) {
		t.Helper()
		statements = 0
		got, err := reads425["count"](exec)
		leftOut425(t, what, damage425[0].says, got, err)
		if statements != want {
			t.Errorf("%s: %d statements, want %d", what, statements, want)
		}
	}
	read("found", 2)
	read("known", 0)
	if files := exec.UnreadableFiles(context.Background()); len(files) != 1 || files[0].ID != bad425 || files[0].Path != path || !strings.Contains(files[0].Advice, "from a backup") {
		t.Errorf("the Admin view's list: %+v", files)
	}
	query.ExpireUnreadable425(exec)
	read("tried again", 2)
	src, _ := wrongParquet(t, "*")
	if err := os.WriteFile(path, copy425(t, src, "*", "snappy"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := reads425["count"](exec)
	if err != nil || got.events[""] != 126 || len(got.wrong) != 0 {
		t.Errorf("put right: %v, left out %v, %v", got.events, got.wrong, err)
	}
	if files := exec.UnreadableFiles(context.Background()); len(files) != 0 {
		t.Errorf("the Admin view's list once it is put right: %+v", files)
	}
}

// #425: a good copy put back with the size and the time of the damaged
// one, as cp -p, rsync -a and tar do, is read at once.
func TestUnreadable425_CopyWithItsTime(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("no change time to tell them apart by")
	}
	var good []byte
	exec, _, path := fixture425(t, catalog.StateSealed, true, func(t *testing.T, src string) []byte {
		good = copy425(t, src, "*", "zstd")
		b := slices.Clone(good)
		from, to := chunk425(t, b, "message")
		clear(b[from+(to-from)/2 : to])
		return b
	})
	bad, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, to := range []string{path, path + ".copy"} { // in place, or renamed over it
		put := func(b []byte) {
			t.Helper()
			if err := errors.Join(os.WriteFile(to, b, 0o600), os.Chtimes(to, st.ModTime(), st.ModTime())); err != nil {
				t.Fatal(err)
			}
			if to != path {
				if err := os.Rename(to, path); err != nil {
					t.Fatal(err)
				}
			}
		}
		put(bad)
		query.ForgetFooters425(exec)
		got, err := reads425["count"](exec)
		leftOut425(t, "damaged", damage425[0].says, got, err)
		put(good)
		if got, err := reads425["count"](exec); err != nil || got.events[""] != 126 || len(got.wrong) != 0 {
			t.Errorf("put back at %s: %v, left out %v, %v", to, got.events, got.wrong, err)
		}
	}
}

// #425: what to do depends on where a good copy can be, and more than one
// kind of segment gets its own.
func TestUnreadable425_Notice(t *testing.T) {
	ctx := context.Background()
	exec, cat, _ := fixture425(t, catalog.StateSealed, false, damage425[0].make)
	one := exec.WrongColumnsNotice(ctx, map[string]string{bad425: "x"})
	if want := "segment " + bad425 + " cannot be searched: x. Some or all of its events are missing from these results: Logpond wrote the file and has no other copy, so put one from a backup in place of the file that its log names"; one != want {
		t.Errorf("a sealed one: %q", one)
	}
	from := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	if err := cat.InsertImportedSegment(ctx, catalog.ImportedSegment{ID: "old-import", TimeStart: from, TimeEnd: from.Add(time.Hour),
		RowCount: 1, LocalPath: "/nowhere", ParquetSHA256: strings.Repeat("0", 64), SchemaVersion: 1}); err != nil {
		t.Fatal(err)
	}
	two := exec.WrongColumnsNotice(ctx, map[string]string{bad425: "x", "old-import": "y"})
	for _, want := range []string{"for old-import, copy the segment's Parquet out of rehydrated/", "; for " + bad425 + ", Logpond wrote the file"} {
		if !strings.Contains(two, want) {
			t.Errorf("two kinds: no %q in %q", want, two)
		}
	}
	if got := exec.WrongColumnsNotice(ctx, nil); got != "" {
		t.Errorf("none: %q", got)
	}
}

// #425: every error that DuckDB gives for a file damaged at random is one
// that is known as the file's, or running out of memory for a page whose
// size is damaged. A new DuckDB with other texts fails here.
//
// Each codec has a process of its own, as DuckDB does not only fail on
// such files: a damaged run of definition levels ends the process.
func TestUnreadable425_DuckDBTexts(t *testing.T) {
	const files = 60
	codec, src := os.Getenv("LOGPOND_425_CODEC"), os.Getenv("LOGPOND_425_SRC")
	if codec == "" {
		src, _ := wrongParquet(t, "*")
		for _, codec := range []string{"zstd", "snappy", "uncompressed", "gzip", "brotli", "lz4_raw"} {
			cmd := exec.Command(os.Args[0], "-test.run=^TestUnreadable425_DuckDBTexts$", "-test.v")
			cmd.Env = append(os.Environ(), "LOGPOND_425_CODEC="+codec, "LOGPOND_425_SRC="+src)
			out, err := cmd.CombinedOutput()
			known := strings.Count(string(out), "known: ")
			for _, line := range strings.Split(string(out), "\n") {
				if strings.Contains(line, "not the file's: ") {
					t.Errorf("%s:%s", codec, line)
				}
			}
			switch {
			case bytes.Contains(out, []byte("SIGSEGV")):
				t.Logf("%s: DuckDB ended the process after %d errors", codec, known)
			case err != nil && !t.Failed():
				t.Errorf("%s: %v: %s", codec, err, out)
			case known < files/5:
				t.Errorf("%s: only %d of %d damaged files failed", codec, known, files)
			}
		}
		return
	}
	db, err := duckdb.Open(context.Background(), "", "256MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	p := filepath.Join(t.TempDir(), "random.parquet")
	rnd := rand.New(rand.NewSource(425))
	whole := copy425(t, src, "*", codec)
	end := footerStart425(whole)
	// Footers, which the import's own guard has let pass.
	for i := range 5 * files {
		b := slices.Clone(whole)
		for j, at := 0, end+rnd.Intn(len(b)-8-end); j <= i%3 && at+j < len(b)-8; j++ {
			b[at+j] = byte(rnd.Intn(256))
		}
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if segments.GuardParquetFooter(p, segments.StoredFooterBudget) != nil {
			continue
		}
		if err, known := query.ReadFooter425(db.DB(), p); err != nil && !known {
			fmt.Printf("not the file's: a footer: %v\n", err)
		}
	}
	for i := range files {
		b := slices.Clone(whole)
		at := 4 + rnd.Intn(end-4)
		for j := at; j < min(at+[]int{1, 40, 400}[i%3], end); j++ {
			b[j] = byte(rnd.Intn(256))
		}
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		rows, err := db.DB().Query("SELECT *, json_extract_string(attributes, '$.user_id') FROM read_parquet('" + p + "')")
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		var de *driver.Error
		switch {
		case err == nil:
		case query.DataFault425(err) != "":
			fmt.Println("known:", err)
		case errors.As(err, &de) && de.Type == driver.ErrorTypeOutOfMemory:
		default:
			fmt.Printf("not the file's: %T %v\n", err, err)
		}
	}
}

// #425: an import is refused when its pages do not hold the rows its
// footer says, or cannot be found, and not for what is in them.
func TestUnreadable425_ImportCheck(t *testing.T) {
	ctx := context.Background()
	src, _ := wrongParquet(t, "*")
	p := filepath.Join(t.TempDir(), "import.parquet")
	check := func(b []byte) error {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return query.CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, p)
	}
	for _, codec := range []string{"zstd", "snappy", "uncompressed", "gzip", "brotli", "lz4_raw"} {
		if err := check(copy425(t, src, "*", codec)); err != nil {
			t.Errorf("a good file, %s: %v", codec, err)
		}
	}
	says := map[string]string{
		"rows it does not have": `the pages of its column "timestamp" are damaged`,
		"page header":           `the pages of its column "message" are damaged`,
	}
	for _, d := range damage425 {
		err := check(d.make(t, src))
		var fe *query.FileError
		if want := says[d.name]; want != "" && (!errors.As(err, &fe) || fe.Wrong != want) {
			t.Errorf("%s: %v, want %q", d.name, err, want)
		}
		if d.name == "cut in the middle" && !errors.As(err, &fe) {
			t.Errorf("%s: %v", d.name, err)
		}
	}
	if !reflect.DeepEqual(query.CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, src), error(nil)) {
		t.Error("Logpond's own file is refused")
	}
}

// #449: DuckDB 1.5 can report bytes that are not UTF-8 as an internal
// error, after which nothing works on the instance. The file is read
// again on a new one, and after the second failure the next segment has a
// new one as well.
func TestUnreadable425_InternalError(t *testing.T) {
	broken := &driver.Error{Type: driver.ErrorTypeInternal, Msg: "INTERNAL Error: invalid code point detected in Utf8Proc::UTF8ToCodepoint, likely due to invalid UTF-8"}
	exec, _, _ := fixture425(t, catalog.StateSealed, true, func(t *testing.T, src string) []byte { return copy425(t, src, "*", "zstd") })
	var closed atomic.Int32
	defer query.SetFooterCloseHookForTest(func(reason string) {
		if reason == "unreadable" {
			closed.Add(1)
		}
	})()
	undo := query.Statements425(func(seg, _ string) error {
		if seg == bad425 {
			return broken
		}
		return nil
	}, nil)
	got, err := reads425["page"](exec)
	undo()
	leftOut425(t, "page", "a text column holds bytes that are not UTF-8", got, err)
	if n := closed.Load(); n != 2 {
		t.Errorf("%d instances closed after two internal errors, want 2", n)
	}
}

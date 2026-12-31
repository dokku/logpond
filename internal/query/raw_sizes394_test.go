package query_test

import (
	"fmt"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// An import may have statistics for line_bytes in some of its row groups
// only. The largest of those said how long a line can be, so a longer
// one in another row group failed the statement and the hour was left
// out as damaged (#394 review). A row group known to be all NULL holds
// whole lines, and leaves the limit as it is.
func TestRawForeign394_LineBytesOfSomeRowGroups(t *testing.T) {
	const rows, group = 6144, 2048
	ex := ingest.NewExtractor(split394Source)
	hours := func(whole int) (*sealedEnv, string) {
		e := newSealedEnv(t)
		e.hour(10, rows, 0, func(i int) ingest.Event {
			// The lines of the second row group are the longest.
			line := fmt.Sprintf(`{"n":%d,"message":"m%d needle%s"}`, i, i, strings.Repeat("x", 40*(i/group%2)))
			if i/group == whole {
				// An escape Logpond does not write keeps the line whole.
				line = strings.Replace(line, "needle", `\u006eeedle`, 1)
			}
			ev, err := ex.Extract([]byte(line))
			if err != nil || ev.IsSplit() == (i/group == whole) {
				t.Fatalf("line %q: split %v: %v", line, ev.IsSplit(), err)
			}
			return ev
		})
		e.pool(1_000_000_000, 2)
		src, err := e.cat.GetSegment(e.ctx, "202605121000")
		if err != nil {
			t.Fatal(err)
		}
		return e, src.LocalPath.String
	}
	filters := map[string]query.Node{
		"contains": query.Leaf{Field: "raw", Op: query.OpContains, Value: "eedle"},
		"range":    query.Leaf{Field: "raw", Op: query.OpGte, Value: `{"n":5`},
	}
	for _, c := range []struct {
		name string
		// whole is the row group of whole lines, and bare the one
		// whose statistics are taken away.
		whole, bare int
		limited     bool
	}{
		{"every row group", -1, -1, true},
		{"a row group of whole lines", 1, -1, true},
		{"without the longest line's", -1, 1, false},
		{"without another's", -1, 0, false},
		{"without that of the whole lines", 1, 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e, src := hours(c.whole)
			path := t.TempDir() + "/groups.parquet"
			split394Exec(t, fmt.Sprintf("COPY (SELECT * REPLACE (%s) FROM read_parquet('%s') ORDER BY \"timestamp\") TO '%s' (FORMAT PARQUET, ROW_GROUP_SIZE %d)", moved394(9), src, path, group))
			footer394(t, path, func(m *metadata.FileMetaData) {
				if len(m.RowGroups) != rows/group {
					t.Fatalf("%d row groups", len(m.RowGroups))
				}
				for g, rg := range m.RowGroups {
					for _, col := range rg.Columns {
						if g == c.bare && col.MetaData.PathInSchema[0] == "line_bytes" {
							col.MetaData.Statistics = nil
						}
					}
				}
			})
			id := insert394(t, e, 9, rows, path, true)
			if known, err := e.exec.LineMaxForTest(e.ctx, id); err != nil || (known > 0) != c.limited {
				t.Errorf("a longest line of %d by line_bytes, want one %v: %v", known, c.limited, err)
			}
			for name, filter := range filters {
				want := answers394(t, e, 10, filter)
				if want["count"] == "0" {
					t.Fatalf("%s matches no row", name)
				}
				if got := answers394(t, e, 9, filter); !maps.Equal(got, want) {
					t.Errorf("%s: %v, and %v on the hour Logpond sealed", name, got, want)
				}
			}
		})
	}
}

// Of a message_at with statistics in some row groups only, nothing is
// taken: not that the file holds whole lines only, whatever the others
// say, nor where its split rows start their message.
func TestRawForeign394_OffsetsOfSomeRowGroups(t *testing.T) {
	const rows, group = 6144, 2048
	ex := ingest.NewExtractor(split394Source)
	for _, c := range []struct {
		name string
		// whole is the first row group of whole lines only, and bare the
		// row group whose statistics are taken away.
		whole, bare    int
		claimed, known bool
	}{
		{"whole lines", 0, -1, true, true},
		{"whole lines, one row group without", 0, 1, false, false},
		{"one split row group, with", 2, -1, false, true},
		{"the split row group without", 1, 0, false, false},
		{"a whole row group without", 1, 2, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newSealedEnv(t)
			e.hour(10, rows, 0, func(i int) ingest.Event {
				line := fmt.Sprintf(`{"n":%d,"message":"m%d needle"}`, i, i)
				if i/group >= c.whole {
					// An escape Logpond does not write keeps the line whole.
					line = strings.Replace(line, "needle", `\u006eeedle`, 1)
				}
				ev, err := ex.Extract([]byte(line))
				if err != nil || ev.IsSplit() == (i/group >= c.whole) {
					t.Fatalf("line %q: split %v: %v", line, ev.IsSplit(), err)
				}
				return ev
			})
			e.pool(1_000_000_000, 2)
			src, err := e.cat.GetSegment(e.ctx, "202605121000")
			if err != nil {
				t.Fatal(err)
			}
			path := t.TempDir() + "/groups.parquet"
			split394Exec(t, fmt.Sprintf("COPY (SELECT * FROM read_parquet('%s') ORDER BY \"timestamp\") TO '%s' (FORMAT PARQUET, ROW_GROUP_SIZE %d)", src.LocalPath.String, path, group))
			footer394(t, path, func(m *metadata.FileMetaData) {
				for g, rg := range m.RowGroups {
					for _, col := range rg.Columns {
						if g == c.bare && col.MetaData.PathInSchema[0] == "message_at" {
							col.MetaData.Statistics = nil
						}
					}
				}
			})
			if err := os.Rename(path, src.LocalPath.String); err != nil {
				t.Fatal(err)
			}
			// No search came before, which would have kept the footer.
			// Only a file Logpond sealed is asked where its split rows
			// start, and only one from elsewhere claims whole lines.
			if from, known, err := e.exec.SplitFromForTest(e.ctx, src); err != nil || known != c.known {
				t.Errorf("split rows from %d (known %v), want %v: %v", from, known, c.known, err)
			}
			rehydrate394(t, e, 10)
			if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, src.ID); err != nil || claimed != c.claimed {
				t.Errorf("read as whole lines %v, want %v: %v", claimed, c.claimed, err)
			}
			want := map[string]string{"count": fmt.Sprint(rows), "histogram": fmt.Sprint(rows), "page": "50", "export": "50"}
			if got := answers394(t, e, 10, query.Leaf{Field: "raw", Op: query.OpContains, Value: "eedle"}); !maps.Equal(got, want) {
				t.Errorf("%v, want %v", got, want)
			}
		})
	}
}

// spoil394 overwrites the values of a column, the last of the file with
// back 0, so that a statement that reads them fails.
func spoil394(t *testing.T, path string, back int) {
	t.Helper()
	type span struct{ from, n int64 }
	var spans []span
	footer394(t, path, func(m *metadata.FileMetaData) {
		for _, rg := range m.RowGroups {
			c := rg.Columns[len(rg.Columns)-1-back].MetaData
			from := c.DataPageOffset
			if c.DictionaryPageOffset != nil && *c.DictionaryPageOffset > 0 {
				from = min(from, *c.DictionaryPageOffset)
			}
			spans = append(spans, span{from, c.TotalCompressedSize})
		}
	})
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range spans {
		for i := s.from; i < s.from+s.n; i++ {
			b[i] = 0xff
		}
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// An import may have a further column named as one that holds an event's
// body, in another case or the same one. DuckDB gives the name to the
// first, and no statement reads the others, but their chunks were
// charged as well: a large one had a filter on raw leave out an hour
// that is answered without it (#394 review). The charge is that of the
// first column alone, also when that is the large one.
func TestRawForeign394_SizesOfTheColumnThatIsRead(t *testing.T) {
	const rows = 2048
	ex := ingest.NewExtractor(split394Source)
	e := newSealedEnv(t)
	e.hour(10, rows, 0, func(i int) ingest.Event {
		ev, err := ex.Extract([]byte(fmt.Sprintf(`{"n":%d,"message":"m%d needle"}`, i, i)))
		if err != nil || !ev.IsSplit() {
			t.Fatalf("split %v: %v", ev.IsSplit(), err)
		}
		return ev
	})
	e.pool(limits.DeriveSealedReads(1024), 1)
	src, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	db, err := duckdb.Open(e.ctx, "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	filter := query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"}
	recs := recordStmts(t)
	// facets is one request more, as answers394 asks for none.
	facets := func(h int) error {
		req := sealedReq(t, "", hm(h, 0), hm(h, 59))
		req.Facets = []query.FacetSpec{{Name: "host", Field: "host", CardinalityCap: 10}, {Name: "n", Field: "attributes.n", CardinalityCap: 10}}
		resp, err := e.exec.Run(e.ctx, req)
		if err == nil && (len(resp.TooLarge) > 0 || len(resp.Events) == 0) {
			err = fmt.Errorf("%d events, too large %v", len(resp.Events), resp.TooLarge)
		}
		return err
	}
	read := func(path string) (int, error) {
		r, err := reader.Open(e.ctx, reader.Options{Paths: []string{path}, Query: "needle"})
		if err != nil {
			return 0, err
		}
		defer r.Close()
		return r.Each(e.ctx, reader.AllColumns, 0, func(query.ResultEvent) error { return nil })
	}
	type charges struct {
		answers map[string]string
		needs   []int64
		read    int64
	}
	imported := false
	charge := func(path string) charges {
		t.Helper()
		if imported {
			// One import at a time, all of hour 11.
			if err := e.cat.DeleteSegment(e.ctx, "202605121100"); err != nil {
				t.Fatal(err)
			}
		}
		insert394(t, e, 11, rows, path, true)
		imported = true
		var c charges
		recs.take()
		c.answers = answers394(t, e, 11, filter)
		for _, r := range recs.take() {
			c.needs = append(c.needs, r.Need)
		}
		if c.read, _, err = query.SealedNeed(e.ctx, db.DB(), path); err != nil {
			t.Fatal(err)
		}
		return c
	}
	// 16KB a row, which compresses well.
	const large = "repeat(md5(rest), 512)"
	want := answers394(t, e, 10, filter)
	if want["count"] != fmt.Sprint(rows) {
		t.Fatalf("the hour Logpond sealed: %v", want)
	}
	for _, column := range []string{"message", "rest", "attributes"} {
		upper := strings.ToUpper(column)
		orders := [][2]string{{column, upper}, {upper, column}, {column, column}}
		alone := charge(twice394(t, src.LocalPath.String, 11, column, "", column, ""))
		if !maps.Equal(alone.answers, want) {
			t.Fatalf("%s alone: %v, want %v", column, alone.answers, want)
		}
		for _, names := range orders {
			what := "a large " + names[1] + " after " + names[0]
			path := twice394(t, src.LocalPath.String, 11, column, large, names[0], names[1])
			got := charge(path)
			if !maps.Equal(got.answers, want) {
				t.Errorf("%s: %v, want %v", what, got.answers, want)
			}
			if fmt.Sprint(got.needs) != fmt.Sprint(alone.needs) || got.read != alone.read {
				t.Errorf("%s: charged %v and %d to logpond read, and %v and %d without it", what, got.needs, got.read, alone.needs, alone.read)
			}
		}
		// The other way round, the large one is read and charged.
		wide := copy394(t, src.LocalPath.String, "* REPLACE ("+large+" AS "+column+")")
		alone = charge(twice394(t, wide, 11, column, "", column, ""))
		for _, names := range orders {
			what := "a small " + names[1] + " after a large " + names[0]
			got := charge(twice394(t, wide, 11, column, "''", names[0], names[1]))
			if !maps.Equal(got.answers, alone.answers) || fmt.Sprint(got.needs) != fmt.Sprint(alone.needs) || got.read != alone.read {
				t.Errorf("%s: %v, charged %v and %d to logpond read, and %v, %v and %d without the small one", what, got.answers, got.needs, got.read, alone.answers, alone.needs, alone.read)
			}
			if column != "attributes" && got.answers["count"] != "too large" {
				t.Errorf("%s: answered at the default limits: %v", what, got.answers)
			}
			if got.read < 32<<20 {
				t.Errorf("%s: logpond read needs %d", what, got.read)
			}
		}
		// No kind of statement reads a further column: its values can be
		// damaged, where those of the first cannot.
		for _, names := range orders {
			for back, fails := range []bool{false, true} {
				path := twice394(t, src.LocalPath.String, 11, column, large, names[0], names[1])
				spoil394(t, path, back)
				got := charge(path)
				if maps.Equal(got.answers, want) == fails {
					t.Errorf("%s and %s, column %d from the end damaged: %v", names[0], names[1], back, got.answers)
				}
				// logpond read refuses a file where the first one is
				// not in lower case.
				if names[0] == column {
					if n, err := read(path); (err == nil && n == rows) == fails {
						t.Errorf("%s and %s, column %d from the end damaged: logpond read gives %d rows: %v", names[0], names[1], back, n, err)
					}
				}
				if err := facets(11); (err != nil) != fails {
					t.Errorf("%s and %s, column %d from the end damaged: page with facets: %v", names[0], names[1], back, err)
				}
			}
		}
	}
}

// The sizes of a column that holds others are those of all its leaves,
// and none of a later column of the same name counts, whatever is in it:
// two that follow each other can be told apart only by the schema.
func TestSealedNeed394_NestedColumnsOfOneName(t *testing.T) {
	db, err := duckdb.Open(t.Context(), "", "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const (
		flat   = "'m' || i"
		large  = "repeat(md5(i::VARCHAR), 32)"
		list   = "[md5(i::VARCHAR), 'b']"
		fields = "{'a': md5(i::VARCHAR), 'b': [i, 2], 'c': {'d': i}}"
		others = "{'x': repeat(md5(i::VARCHAR), 32), 'a': 1}"
		pairs  = "MAP {md5(i::VARCHAR): i}"
	)
	write := func(line, column, first, second, one, two string) string {
		path := t.TempDir() + "/nested.parquet"
		cols := "TIMESTAMPTZ '2026-05-12 10:00:00+00' AS \"timestamp\", {'p': i, 'q': [i]} AS n"
		for _, c := range []string{"message", "attributes", line} {
			if c != column {
				cols += ", '{}' AS " + c
			}
		}
		// Whole lines, so that message_at and line_bytes have a type.
		cols += ", NULL::INTEGER AS message_at, NULL::INTEGER AS line_bytes, " + first + " AS first394"
		if second != "" {
			cols += ", " + second + " AS second394"
		}
		cols += ", i AS host"
		split394Exec(t, "COPY (SELECT "+cols+" FROM range(100) r(i)) TO '"+path+"' (FORMAT PARQUET)")
		names := map[string]string{"first394": one, "second394": two}
		footer394(t, path, func(m *metadata.FileMetaData) {
			for _, f := range m.FileMetaData.Schema {
				if n, ok := names[f.Name]; ok {
					f.Name = n
				}
			}
			for _, rg := range m.RowGroups {
				for _, c := range rg.Columns {
					if n, ok := names[c.MetaData.PathInSchema[0]]; ok {
						c.MetaData.PathInSchema[0] = n
					}
				}
			}
		})
		return path
	}
	for _, line := range []string{"rest", "raw"} {
		for _, column := range []string{"message", "attributes", line} {
			for _, c := range []struct{ name, first, second string }{
				{"flat, flat", flat, large},
				{"flat, list", flat, list},
				{"list, flat", list, large},
				{"list, list", list, list},
				{"struct, struct of the same", fields, fields},
				{"struct, struct of others", fields, others},
				{"struct of others, struct", others, fields},
				{"map, flat", pairs, large},
				{"struct, map", fields, pairs},
			} {
				alone, width, err := query.SizesForTest(t.Context(), db.DB(), write(line, column, c.first, "", column, ""))
				if err != nil {
					t.Fatal(err)
				}
				if alone["message"][0] == 0 || alone["raw"][0] == 0 || alone["attributes"][0] == 0 {
					t.Fatalf("%s, %s: sizes %v", column, c.name, alone)
				}
				upper := strings.ToUpper(column)
				for _, names := range [][2]string{{column, upper}, {upper, column}, {column, column}} {
					got, rows, err := query.SizesForTest(t.Context(), db.DB(), write(line, column, c.first, c.second, names[0], names[1]))
					if err != nil {
						t.Fatal(err)
					}
					if !maps.Equal(got, alone) || rows[column] != width[column] {
						t.Errorf("%s and %s, %s: sizes %v and %d a row, and %v and %d without the second", names[0], names[1], c.name, got, rows[column], alone, width[column])
					}
				}
			}
		}
	}
	// A facet on a column named twice reads the first as well.
	small, wide := "'h' || i", large
	alone, width, err := query.SizesForTest(t.Context(), db.DB(), write("rest", "service", small, "", "service", ""))
	if err != nil {
		t.Fatal(err)
	}
	for _, names := range [][2]string{{"service", "SERVICE"}, {"SERVICE", "service"}, {"service", "service"}} {
		got, rows, err := query.SizesForTest(t.Context(), db.DB(), write("rest", "service", small, wide, names[0], names[1]))
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, alone) || rows["service"] != width["service"] {
			t.Errorf("%s and %s: service has %d bytes a row, and %d without the second", names[0], names[1], rows["service"], width["service"])
		}
	}
}

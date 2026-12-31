package query_test

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// null394 stands for a message_at that is NULL.
const null394 = math.MinInt64

// belowHours394 adds hour 8 as an import of 120 rows in row groups of 40
// with the offsets at gives, and hour 9 as the version 1 form of the same
// rows, and returns the first one's id and the lines. A row with an offset of 0 or more
// is split, and with one that no line can have, which a reader takes for
// none, it is whole. say, when set, changes what the footer says of
// message_at.
func belowHours394(t *testing.T, e *sealedEnv, typ arrow.DataType, at func(i int) int64, say func(int, int64) ([]byte, []byte, int64)) (id, all string) {
	t.Helper()
	const rows = 120
	for _, v := range []int{1, 2} {
		h := 10 - v
		fields := []arrow.Field{{Name: "timestamp", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true}}
		names := []string{"service", "level", "host", "source", "attributes", "message", "raw"}
		if v == 2 {
			names[6] = "rest"
		}
		for _, c := range names {
			fields = append(fields, arrow.Field{Name: c, Type: arrow.BinaryTypes.String, Nullable: true})
		}
		if v == 2 {
			fields = append(fields, arrow.Field{Name: "message_at", Type: typ, Nullable: true}, arrow.Field{Name: "line_bytes", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
		}
		schema := arrow.NewSchema(fields, nil)
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		for i := range rows {
			message := fmt.Sprintf("m%03d needle", i)
			rest, line := fmt.Sprintf(`{"n":%d,"message":}`, i), ""
			n := at(i)
			switch {
			case n < 0 || n > math.MaxInt32:
				rest = fmt.Sprintf(`{"n":%d,"message":"m%03d \u006eeedle"}`, i, i)
				line = rest
			default:
				if n > 0 {
					n = int64(len(rest) - 1)
				}
				line = rest[:n] + string(ingest.AppendCanonicalString(nil, message)) + rest[n:]
			}
			if v == 1 {
				all += line + "\n"
			}
			b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(hm(h, 0).UnixMicro() + int64(i)*1_000_000))
			last := line
			if v == 2 {
				last = rest
			}
			for c, s := range []string{"api", "info", "h", "default", "{}", message, last} {
				b.Field(1 + c).(*array.StringBuilder).Append(s)
			}
			if v == 1 {
				continue
			}
			switch f := b.Field(8).(type) {
			case *array.Int32Builder:
				f.Append(int32(n))
			case *array.Int64Builder:
				f.Append(n)
			case *array.Uint32Builder:
				f.Append(uint32(n))
			}
			if n == null394 {
				b.Field(8).(interface{ SetNull(int) }).SetNull(i)
			}
			if n >= 0 && n <= math.MaxInt32 {
				b.Field(9).(*array.Int32Builder).Append(int32(len(line)))
			} else {
				b.Field(9).AppendNull()
			}
		}
		rec := b.NewRecord()
		b.Release()
		path := t.TempDir() + "/below.parquet"
		out, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		w, err := pqarrow.NewFileWriter(schema, out, parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(40)), pqarrow.DefaultWriterProps())
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Write(rec); err != nil {
			t.Fatal(err)
		}
		rec.Release()
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if v == 2 && say != nil {
			stats394(t, path, "message_at", say)
		}
		if err := query.CheckImport(e.ctx, segments.Manifest{SchemaVersion: v, ManifestVersion: v}, path); err != nil {
			t.Fatal(err)
		}
		sum, _, err := segments.ParquetSHA256(path)
		if err != nil {
			t.Fatal(err)
		}
		id = fmt.Sprintf("20260512%02d00", h)
		if err := e.cat.InsertImportedSegment(e.ctx, catalog.ImportedSegment{ID: id, TimeStart: hm(h, 0), TimeEnd: hm(h+1, 0), RowCount: rows, LocalPath: path, ParquetSHA256: sum, SchemaVersion: v}); err != nil {
			t.Fatal(err)
		}
	}
	return id, all
}

// A file from elsewhere whose footer says that every offset is NULL or
// below 0 is read as whole lines only, and one whose footer leaves a row
// group open is not. Either way, and when the footer is wrong, each kind
// of request gives the rows of the version 1 form of the same hour: a row
// with an offset of 0 is split.
func TestRawForeign394_OffsetsBelowZero(t *testing.T) {
	i32, i64, u32 := arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint32
	all := func(n int64) func(int) int64 { return func(int) int64 { return n } }
	within := func(i int) int64 { return []int64{null394, -1}[i%2] }
	across := func(i int) int64 { return []int64{null394, -1, -7}[i/40] }
	but := func(at func(int) int64, row int, n int64) func(int) int64 {
		return func(i int) int64 {
			if i == row {
				return n
			}
			return at(i)
		}
	}
	bytesOf := func(typ arrow.DataType, n int64) []byte {
		b := binary.LittleEndian.AppendUint64(nil, uint64(n))
		return b[:typ.(arrow.FixedWidthDataType).BitWidth()/8]
	}
	type sayer = func(int, int64) ([]byte, []byte, int64)
	below := func(typ arrow.DataType) sayer {
		return func(int, int64) ([]byte, []byte, int64) { return bytesOf(typ, -9), bytesOf(typ, -1), 0 }
	}
	// Of the second row group only the least value is known.
	noMost := func(typ arrow.DataType) sayer {
		return func(g int, _ int64) ([]byte, []byte, int64) {
			if g == 1 {
				return bytesOf(typ, -9), nil, 0
			}
			return bytesOf(typ, -9), bytesOf(typ, -1), 0
		}
	}
	noLeast := func(typ arrow.DataType) sayer {
		return func(int, int64) ([]byte, []byte, int64) { return nil, bytesOf(typ, -1), 0 }
	}
	type hours struct {
		name    string
		typ     arrow.DataType
		at      func(int) int64
		say     sayer
		claimed bool
		split   bool
	}
	cases := []hours{
		{"below int32", i64, all(-5_000_000_000), nil, true, false},
		{"over int32", i64, but(within, 50, 5_000_000_000), nil, false, false},
		// Its 32 bits are those of -1.
		{"the largest unsigned", u32, all(math.MaxUint32), nil, false, false},
	}
	for _, typ := range []arrow.DataType{i32, i64} {
		cases = append(cases,
			hours{"below 0", typ, all(-1), nil, true, false},
			hours{"mixed with NULL in each row group", typ, within, nil, true, false},
			hours{"row groups of NULL and of values below 0", typ, across, nil, true, false},
			hours{"one row at 0", typ, but(across, 119, 0), nil, false, true},
			hours{"one row split further on", typ, but(within, 50, 10), nil, false, true},
			hours{"no greatest value in one row group", typ, all(-1), noMost(typ), false, false},
			hours{"no least value", typ, all(-1), noLeast(typ), true, false},
			hours{"every row split, said to be below 0", typ, all(10), below(typ), true, true},
			hours{"one row at 0, said to be below 0", typ, but(across, 119, 0), below(typ), true, true},
			hours{"every row at 0, said to be below 0", typ, all(0), below(typ), true, true},
		)
	}
	filters := map[string]query.Node{
		"contains, message": query.Leaf{Field: "raw", Op: query.OpContains, Value: "eedle"},
		"contains, rest":    query.Leaf{Field: "raw", Op: query.OpContains, Value: `"n":11`, CaseSensitive: true},
		"starts with":       query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: `"m1`, CaseSensitive: true},
		"gte":               query.Leaf{Field: "raw", Op: query.OpGte, Value: `{"n":5`},
		"no match":          query.Leaf{Field: "raw", Op: query.OpContains, Value: "nowhere"},
	}
	// The version 1 form's answers, by its lines: many cases have the
	// same, and each search takes longer than the hour does to write.
	type answer struct {
		counts map[string]string
		lines  []string
	}
	version1 := map[string]map[string]answer{}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%s, %s", c.typ, c.name), func(t *testing.T) {
			e := newSealedEnv(t)
			id, all := belowHours394(t, e, c.typ, c.at, c.say)
			e.pool(1_000_000_000, 2)
			lines := func(h int, filter query.Node) []string {
				t.Helper()
				req := sealedReq(t, "", hm(h, 0), hm(h, 59))
				req.Filter, req.Limit = filter, 1000
				var out []string
				if _, err := e.exec.Stream(e.ctx, req, query.StreamAll, func(ev query.ResultEvent) error {
					out = append(out, ev.Raw)
					return nil
				}); err != nil {
					t.Error(err)
				}
				return out
			}
			if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed != c.claimed {
				t.Errorf("read as whole lines %v, want %v: %v", claimed, c.claimed, err)
			}
			want := version1[all]
			if want == nil {
				want = map[string]answer{}
				for name, filter := range filters {
					want[name] = answer{answers394(t, e, 9, filter, "count", "histogram", "page"), lines(9, filter)}
				}
				version1[all] = want
			}
			total := 0
			for try, kinds := range [][]string{{"count", "histogram", "page"}, {"count"}} {
				for name, filter := range filters {
					for kind, got := range answers394(t, e, 8, filter, kinds...) {
						if w := want[name].counts[kind]; got != w {
							t.Errorf("%s, %s, search %d: %s, and %s in version 1", name, kind, try+1, got, w)
						}
					}
					got := lines(8, filter)
					total += len(got)
					if !slices.Equal(got, want[name].lines) {
						t.Errorf("%s, search %d: %d lines that are not the %d of version 1", name, try+1, len(got), len(want[name].lines))
					}
				}
			}
			if total == 0 {
				t.Error("no filter matches a row")
			}
			if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed != (c.claimed && !c.split) {
				t.Errorf("read as whole lines after the searches: %v: %v", claimed, err)
			}
		})
	}
}

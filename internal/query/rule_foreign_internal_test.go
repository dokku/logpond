package query

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// foreignSpec is a file another writer wrote: arrow-go's, which writes
// neither DuckDB's created_by nor, here, the exactness flags.
type foreignSpec struct {
	tsUnit     arrow.TimeUnit
	noZone     bool
	int96      bool
	bigService bool
	noStats    bool
	extraNanos int64
}

// writeForeign writes 100 rows a second apart from 10:00:00, service
// 9 or 10 (as text, or BIGINT), level info, and attributes.n 0..99.
func writeForeign(t *testing.T, path string, s foreignSpec) {
	t.Helper()
	tsType := &arrow.TimestampType{Unit: s.tsUnit, TimeZone: "UTC"}
	if s.noZone {
		tsType.TimeZone = ""
	}
	serviceType := arrow.DataType(arrow.BinaryTypes.String)
	if s.bigService {
		serviceType = arrow.PrimitiveTypes.Int64
	}
	fields := []arrow.Field{
		{Name: "timestamp", Type: tsType, Nullable: true},
		{Name: "service", Type: serviceType, Nullable: true},
	}
	for _, c := range []string{"level", "host", "source", "message", "attributes", "raw"} {
		fields = append(fields, arrow.Field{Name: c, Type: arrow.BinaryTypes.String, Nullable: true})
	}
	fields = append(fields, arrow.Field{Name: "attributes.n", Type: arrow.PrimitiveTypes.Float64, Nullable: true})
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	base := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 100; i++ {
		at := base.Add(time.Duration(i)*time.Second + time.Duration(s.extraNanos))
		var v int64
		switch s.tsUnit {
		case arrow.Nanosecond:
			v = at.UnixNano()
		case arrow.Millisecond:
			v = at.UnixMilli()
		default:
			v = at.UnixMicro()
		}
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(v))
		if s.bigService {
			b.Field(1).(*array.Int64Builder).Append(int64(9 + i%2))
		} else {
			b.Field(1).(*array.StringBuilder).Append([]string{"9", "10"}[i%2])
		}
		for c, v := range []string{"info", "h", "default", "m", "{}", "m"} {
			b.Field(2 + c).(*array.StringBuilder).Append(v)
		}
		b.Field(8).(*array.Float64Builder).Append(float64(i))
	}
	rec := b.NewRecord()
	defer rec.Release()
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	props := parquet.NewWriterProperties(parquet.WithStats(!s.noStats), parquet.WithMaxRowGroupLength(40))
	w, err := pqarrow.NewFileWriter(schema, out, props, pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(s.int96)))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// Files Logpond didn't write are decided only where their column types
// and statistics say the rule's reading holds, in the executor's footer
// and in logpond read's statistics alike (#305 R2.6, R3.1).
func TestRule_ForeignFiles(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	type check struct {
		node Node
		out  bool
	}
	// The last row is 10:01:39.000000999; the statements cut it to .000000
	// as the statistics are, and a bound between the two is floored to
	// .000000 too.
	nanos := []check{
		{leaf("timestamp", OpGt, "2026-05-12T10:01:39.0000005Z"), true},
		{leaf("timestamp", OpGte, "2026-05-12T10:01:39.0000005Z"), false},
		{leaf("timestamp", OpGt, "2026-05-12T10:01:39.000001Z"), true},
		{leaf("timestamp", OpLt, "2026-05-12T10:00:00Z"), true},
	}
	for _, c := range []struct {
		name   string
		spec   foreignSpec
		checks []check
	}{
		{"micros, other writer", foreignSpec{tsUnit: arrow.Microsecond}, []check{
			// INT64 time statistics are trusted without the flags.
			{leaf("timestamp", OpGte, "2026-05-12T11:00:00Z"), true},
			{leaf("timestamp", OpLte, "2026-05-12T10:01:39Z"), false},
			// Numbers only from the DuckDB versions Logpond sealed with.
			{leaf("attributes.n", OpGt, 1e6), false},
			// Strings only with exact flags.
			{csLeaf("level", OpEq, "zzz"), false},
		}},
		{"nanos", foreignSpec{tsUnit: arrow.Nanosecond, extraNanos: 999}, nanos},
		{"nanos without a zone", foreignSpec{tsUnit: arrow.Nanosecond, noZone: true, extraNanos: 999}, nanos},
		{"bigint service", foreignSpec{tsUnit: arrow.Microsecond, bigService: true}, []check{
			// "10" sorts below "9" as text: a byte-order reading would
			// rule out what DuckDB matches.
			{csLeaf("service", OpEq, "10"), false},
			{csLeaf("service", OpEq, "11"), false},
			{leaf("service", OpExists, nil), false},
		}},
		{"int96 timestamp", foreignSpec{tsUnit: arrow.Nanosecond, int96: true}, []check{
			{leaf("timestamp", OpGte, "2026-05-12T11:00:00Z"), false},
			{leaf("timestamp", OpLte, "2026-05-12T10:00:30Z"), false},
		}},
		{"no statistics", foreignSpec{tsUnit: arrow.Microsecond, noStats: true}, []check{
			{leaf("timestamp", OpGte, "2026-05-12T11:00:00Z"), false},
			{leaf("service", OpEq, nil), false},
			{leaf("level", OpExists, nil), false},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(dir, strings.ReplaceAll(c.name, " ", "-")+".parquet")
			writeForeign(t, path, c.spec)
			f, err := readFooter(ctx, db.DB(), path)
			if err != nil {
				t.Fatal(err)
			}
			if trustedNumbers[f.stats.CreatedBy] {
				t.Fatalf("the foreign file claims DuckDB's writer")
			}
			var columns []FileColumn
			rows, err := db.DB().QueryContext(ctx, "DESCRIBE SELECT * FROM read_parquet('"+path+"')")
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var name, typ string
				var a, b, c2, d any
				if err := rows.Scan(&name, &typ, &a, &b, &c2, &d); err != nil {
					t.Fatal(err)
				}
				columns = append(columns, FileColumn{name, typ})
			}
			rows.Close()
			readStats, err := ReadFileStats(ctx, db.DB(), path, columns)
			if err != nil {
				t.Fatal(err)
			}
			for _, ch := range c.checks {
				cc, err := CompileWith(ch.node, rulePromoted, f.layout)
				if err != nil {
					t.Fatal(err)
				}
				got, gotRead := cc.RuledOut(f.stats), cc.RuledOut(readStats)
				if got != ch.out || gotRead != ch.out {
					t.Errorf("%s %v: ruled out %v (logpond read %v), want %v; stats %+v", cc.SQL, cc.Args, got, gotRead, ch.out, f.stats.Columns)
				}
				var n int64
				if err := db.DB().QueryRowContext(ctx, "SELECT count(*) FROM "+f.source(path)+" WHERE "+cc.SQL, cc.Args...).Scan(&n); err != nil {
					t.Fatal(err)
				}
				if got && n != 0 {
					t.Errorf("%s %v ruled out, but %d rows match", cc.SQL, cc.Args, n)
				}
				if !ch.out && !got {
					t.Logf("%s %v: %d rows", cc.SQL, cc.Args, n)
				}
			}
		})
	}
}

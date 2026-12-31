package query

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// writeSplit394 writes a version 2 file with another writer: 100 rows
// in row groups of 40, with message_at given per row (a negative value
// is NULL) as INT32 or INT64, with or without statistics.
func writeSplit394(t *testing.T, path string, at func(i int) int, wide, stats bool) {
	t.Helper()
	atType := arrow.DataType(arrow.PrimitiveTypes.Int32)
	if wide {
		atType = arrow.PrimitiveTypes.Int64
	}
	fields := []arrow.Field{{Name: "timestamp", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true}}
	for _, c := range []string{"service", "level", "host", "source", "message", "attributes", "rest"} {
		fields = append(fields, arrow.Field{Name: c, Type: arrow.BinaryTypes.String, Nullable: true})
	}
	fields = append(fields, arrow.Field{Name: "message_at", Type: atType, Nullable: true},
		arrow.Field{Name: "line_bytes", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	base := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 100; i++ {
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(base.Add(time.Duration(i) * time.Second).UnixMicro()))
		for c, v := range []string{"api", "info", "h", "default", "m", "{}", `{"key":"a value","message":}`} {
			b.Field(1 + c).(*array.StringBuilder).Append(v)
		}
		b.Field(9).AppendNull()
		n := at(i)
		switch {
		case n < 0:
			b.Field(8).AppendNull()
		case wide:
			b.Field(8).(*array.Int64Builder).Append(int64(n))
		default:
			b.Field(8).(*array.Int32Builder).Append(int32(n))
		}
	}
	rec := b.NewRecord()
	defer rec.Release()
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(schema, out, parquet.NewWriterProperties(parquet.WithStats(stats), parquet.WithMaxRowGroupLength(40)), pqarrow.DefaultWriterProps())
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

// A footer says where a file's split rows start their message only
// when it can: from a writer Logpond seals with, with the offset as
// INT32 and the smallest of every row group that has one (#394).
func TestRawRange394_FooterOffsets(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "1GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	// Rows 0 to 39 store whole lines, 40 to 79 are split from 27 on,
	// and the last group mixes both, with the smallest offset, 21.
	mixed := func(i int) int {
		switch {
		case i < 40:
			return -1
		case i < 80:
			return 27 + i%3
		case i%2 == 0:
			return -1
		}
		return 21 + i%5
	}
	read := func(name string, at func(int) int, wide, stats bool) *footer {
		t.Helper()
		path := filepath.Join(dir, name+".parquet")
		writeSplit394(t, path, at, wide, stats)
		f, err := readFooter(ctx, db.DB(), path)
		if err != nil {
			t.Fatal(err)
		}
		if f.layout.SchemaVersion() != SchemaV2 {
			t.Fatalf("%s: read as version %d", name, f.layout.SchemaVersion())
		}
		if _, ok := f.layout.splitFrom(); ok {
			t.Fatalf("%s: the layout names an offset before the segment's state is known", name)
		}
		return f
	}
	// Another writer's file, whatever its statistics say.
	if f := read("other writer", mixed, false, true); f.splitFromOK {
		t.Fatalf("another writer's offsets are trusted: from %d", f.splitFrom)
	}
	by, err := readCreatedBy(ctx, db.DB(), filepath.Join(dir, "other writer.parquet"))
	if err != nil || by == "" || trustedNumbers[by] {
		t.Fatalf("created_by %q: %v", by, err)
	}
	trustedNumbers[by] = true
	defer delete(trustedNumbers, by)
	for _, c := range []struct {
		name        string
		at          func(int) int
		wide, stats bool
		from        int64
		ok          bool
	}{
		{"mixed row groups", mixed, false, true, 21, true},
		{"whole lines only", func(int) int { return -1 }, false, true, math.MaxInt32, true},
		{"an offset of 0", func(i int) int { return i % 7 }, false, true, 0, true},
		{"no statistics", mixed, false, false, 0, false},
		{"offsets as INT64", mixed, true, true, 0, false},
	} {
		f := read(c.name, c.at, c.wide, c.stats)
		if f.splitFromOK != c.ok || (c.ok && f.splitFrom != c.from) {
			t.Errorf("%s: split rows from %d (known %v), want %d (%v)", c.name, f.splitFrom, f.splitFromOK, c.from, c.ok)
			t.Logf("wrong %q refused %q casts %v adds %v", f.wrong, f.refused, f.casts, f.adds)
		}
	}
}

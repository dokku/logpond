// Package parquettest writes small Parquet files by hand for tests:
// real ones that any reader opens, and ones a sane writer never makes.
package parquettest

import (
	"encoding/binary"
	"strings"
)

// Types of Thrift's compact protocol.
const (
	tI32    = 5
	tI64    = 6
	tBinary = 8
	tList   = 9
	tStruct = 12
)

// Column is a column of a file's schema, with the numbers of
// parquet.thrift. Converted is -1 for none, Logical is the LogicalType
// union's field id, only NullType's 11 being supported, or 0.
type Column struct {
	Name      string
	Physical  int64
	Converted int64
	Logical   int16
	// Children makes the column a group of that many of the columns
	// after it.
	Children int64
}

// String and Int64 are plain columns of those types.
func String(name string) Column { return Column{Name: name, Physical: 6, Converted: 0} }
func Int64(name string) Column  { return Column{Name: name, Physical: 2, Converted: -1} }

// Columns are the columns of a schema version 1 segment.
func Columns() []Column {
	return []Column{{Name: "timestamp", Physical: 2, Converted: 10}, String("service"), String("level"), String("message"),
		String("host"), String("source"), String("attributes"), String("raw")}
}

// Columns2 is Columns for schema version 2.
func Columns2() []Column {
	return append(Columns()[:7:7], String("rest"), Int64("message_at"), Int64("line_bytes"))
}

// Bytes is a Parquet file without rows that has a segment's columns.
// payload is kept in it, unread by readers, so that files differ and can
// have any size.
func Bytes(payload string) []byte { return File(payload, Schema{Columns: Columns()}) }

// Schema is a schema list of a footer.
type Schema struct {
	Columns []Column
	// Root is the root's child count; 0 is the right one.
	Root int64
}

type writer struct {
	buf  []byte
	last []int16
}

func (w *writer) open()  { w.last = append(w.last, 0) }
func (w *writer) close() { w.buf, w.last = append(w.buf, 0), w.last[:len(w.last)-1] }
func (w *writer) field(id int16, typ byte) {
	last := &w.last[len(w.last)-1]
	if d := id - *last; d > 0 && d <= 15 {
		w.buf = append(w.buf, byte(d)<<4|typ)
	} else {
		w.buf = binary.AppendVarint(append(w.buf, typ), int64(id))
	}
	*last = id
}
func (w *writer) int(id int16, typ byte, v int64) {
	w.field(id, typ)
	w.buf = binary.AppendVarint(w.buf, v)
}
func (w *writer) str(id int16, s string) {
	w.field(id, tBinary)
	w.buf = append(binary.AppendUvarint(w.buf, uint64(len(s))), s...)
}

// File is a Parquet file without rows whose footer holds the schema
// lists given: one, in a file that is right.
func File(payload string, schemas ...Schema) []byte { return Grouped(payload, Groups{}, schemas...) }

// Groups are a footer's row groups, which have no data behind them, and
// how many elements its other lists have.
type Groups struct {
	// N row groups of Chunks column chunks each. Empty makes a chunk of
	// nothing, one byte.
	N, Chunks int
	Empty     bool
	// Stat is how long the least and greatest value of a string chunk are.
	Stat int
	// Elements of the lists of each chunk, beside one encoding and one
	// part of the path, which is one of the first schema's column names.
	Encodings, Paths, KeyValues, EncodingStats, Histogram int
	// Elements of the lists of each row group and of the file.
	Sorting, FileKeyValues, Orders int
	// Numbers are the footer's numbers that are not 0, or 4 for the data
	// page's offset, by their names in parquet.thrift, those of a row
	// group and of the file with "group." and "file." before them.
	// "timestamp" is the least and greatest value of the timestamp column.
	Numbers map[string]int64
}

// number writes the number called name, unless it is optional and not
// given.
func (w *writer) number(g Groups, id int16, typ byte, name string, optional bool) {
	if v, ok := g.Numbers[name]; ok || !optional {
		w.int(id, typ, v)
	}
}

func (w *writer) list(id int16, elem byte, n int) {
	w.field(id, tList)
	w.buf = binary.AppendUvarint(append(w.buf, 15<<4|elem), uint64(n))
}

func (w *writer) keyValues(id int16, n int) {
	if n > 0 {
		w.list(id, tStruct, n)
	}
	for range n {
		w.open()
		w.str(1, "k")
		w.close()
	}
}

func (w *writer) chunk(g Groups, c Column) {
	w.open()
	defer w.close()
	if g.Empty {
		return
	}
	w.int(2, tI64, 4)
	w.field(3, tStruct)
	w.open()
	w.int(1, tI32, c.Physical)
	w.list(2, tI32, 1+g.Encodings)
	w.buf = append(w.buf, make([]byte, 1+g.Encodings)...)
	w.list(3, tBinary, 1+g.Paths)
	w.buf = append(binary.AppendUvarint(w.buf, uint64(len(c.Name))), c.Name...)
	w.buf = append(w.buf, make([]byte, g.Paths)...)
	w.int(4, tI32, 0)
	w.number(g, 5, tI64, "num_values", false)
	w.number(g, 6, tI64, "total_uncompressed_size", false)
	w.number(g, 7, tI64, "total_compressed_size", false)
	w.keyValues(8, g.KeyValues)
	if at, ok := g.Numbers["data_page_offset"]; ok {
		w.int(9, tI64, at)
	} else {
		w.int(9, tI64, 4)
	}
	w.number(g, 11, tI64, "dictionary_page_offset", true)
	if g.Stat > 0 && c.Physical == 6 {
		w.field(12, tStruct)
		w.open()
		w.str(5, strings.Repeat("z", g.Stat))
		w.str(6, strings.Repeat("a", g.Stat))
		w.close()
	}
	if v, ok := g.Numbers["timestamp"]; ok && c.Name == "timestamp" {
		at := string(binary.LittleEndian.AppendUint64(nil, uint64(v)))
		w.field(12, tStruct)
		w.open()
		w.str(5, at)
		w.str(6, at)
		w.close()
	}
	if g.EncodingStats > 0 {
		w.list(13, tStruct, g.EncodingStats)
		for range g.EncodingStats {
			w.open()
			w.int(1, tI32, 0)
			w.int(2, tI32, 0)
			w.int(3, tI32, 1)
			w.close()
		}
	}
	if g.Histogram > 0 {
		w.field(16, tStruct)
		w.open()
		w.list(2, tI64, g.Histogram)
		w.buf = append(w.buf, make([]byte, g.Histogram)...)
		w.close()
	}
	if g.Histogram == 0 {
		w.number(g, 14, tI64, "bloom_filter_offset", true)
		w.number(g, 15, tI32, "bloom_filter_length", true)
	}
	w.close()
}

// Grouped is File with row groups.
func Grouped(payload string, g Groups, schemas ...Schema) []byte {
	w := &writer{}
	w.open()
	w.int(1, tI32, 1)
	for _, s := range schemas {
		w.field(2, tList)
		w.buf = binary.AppendUvarint(append(w.buf, 15<<4|tStruct), uint64(len(s.Columns)+1))
		root := s.Root
		if root == 0 {
			for i := 0; i < len(s.Columns); root++ {
				i += span(s.Columns[i:])
			}
		}
		w.open()
		w.str(4, "schema")
		w.int(5, tI32, root)
		w.close()
		for _, c := range s.Columns {
			w.open()
			if c.Children == 0 {
				w.int(1, tI32, c.Physical)
			}
			w.int(3, tI32, 1)
			w.str(4, c.Name)
			if c.Children > 0 {
				w.int(5, tI32, c.Children)
			}
			if c.Converted > 0 || c.Converted == 0 && c.Children == 0 {
				w.int(6, tI32, c.Converted)
			}
			if c.Logical > 0 {
				w.field(10, tStruct)
				w.open()
				w.field(c.Logical, tStruct)
				w.open()
				w.close()
				w.close()
			}
			w.close()
		}
	}
	w.number(g, 3, tI64, "file.num_rows", false)
	w.list(4, tStruct, g.N)
	for range g.N {
		w.open()
		w.list(1, tStruct, g.Chunks)
		for i := range g.Chunks {
			w.chunk(g, schemas[0].Columns[i%len(schemas[0].Columns)])
		}
		w.number(g, 2, tI64, "group.total_byte_size", false)
		w.number(g, 3, tI64, "group.num_rows", false)
		if g.Sorting > 0 {
			w.list(4, tStruct, g.Sorting)
			for range g.Sorting {
				w.open()
				w.int(1, tI32, 0)
				w.field(2, 1)
				w.field(3, 1)
				w.close()
			}
		}
		w.number(g, 6, tI64, "group.total_compressed_size", true)
		w.close()
	}
	w.keyValues(5, g.FileKeyValues)
	if g.Orders > 0 {
		w.list(7, tStruct, g.Orders)
		for range g.Orders {
			w.open()
			w.field(1, tStruct)
			w.open()
			w.close()
			w.close()
		}
	}
	w.close()
	return Wrap(payload, w.buf)
}

// span is how many of cols the first takes, itself and what is below it.
func span(cols []Column) int {
	n, open := 0, int64(1)
	for open > 0 && n < len(cols) {
		open += cols[n].Children - 1
		n++
	}
	return n
}

// Wrap makes a file of payload and a footer's bytes.
func Wrap(payload string, footer []byte) []byte {
	var b strings.Builder
	b.WriteString("PAR1" + payload)
	b.Write(footer)
	b.Write(binary.LittleEndian.AppendUint32(nil, uint32(len(footer))))
	b.WriteString("PAR1")
	return []byte(b.String())
}

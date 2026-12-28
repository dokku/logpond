package segments

import (
	"fmt"
	"os"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The footer of a file Logpond may not have written is looked at here,
// in Go, before DuckDB opens it (#411). DuckDB 1.4 walks the schema by
// calling itself, so a schema of some thousand columns inside each other
// overflows its stack, which ends the process and not only the
// statement. And it builds the whole footer in memory that no
// memory_limit counts, a list as long as the footer says it is before it
// reads an element: 200,000 column chunks of one byte each take 150MB.
//
// So the footer is walked as DuckDB walks it, and what DuckDB would
// allocate is added up. The costs are upper bounds from measuring the
// peak memory of footers with many of one element
// (docs/internals/notes/411-import-races.md).

const (
	// parquetSchemaDepth is how deep a schema may nest. DuckDB reads
	// 1,000 levels on an 8MiB stack; no log event comes near this.
	parquetSchemaDepth = 100
	// parquetGuardElements is how many columns, nested ones and groups
	// included, a file may have. The time DuckDB takes grows with the
	// square: 10,000 take half a second and 60,000 took 21 seconds.
	parquetGuardElements = 10000

	// ImportFooterBudget is the memory reading the footer of a new import
	// may take, in bytes. Logpond's own hour of 8KB events sealed on
	// several threads, 7,143 row groups, fits, and how many promoted
	// columns more depends on their texts, whose least and greatest value
	// are in the footer for each row group: five short ones, but not three
	// of 300 to 400 bytes.
	ImportFooterBudget = 120 << 20
	// StoredFooterBudget is the same for a segment the catalog has: an
	// import of an older version, or one back from an archive. Those are
	// searched today: the largest that DuckDB still read under the footer
	// reader's own limit were estimated at 183MiB.
	StoredFooterBudget = 256 << 20

	// parquetMostCount is the most rows, or bytes before compression, a
	// footer may claim for one row group or column chunk. The size of the
	// file says nothing about either: a constant column of a gigabyte
	// takes a few hundred bytes. A chunk of a terabyte could not be read
	// under any limit, and a number near the largest an int64 holds
	// overflows what is worked out from it.
	parquetMostCount = 1 << 40
)

// footerField is what DuckDB does with a field of a footer's struct: a
// list of elem, each costing so many bytes, a struct, or a number that is
// used as one of the kinds below. fields are those of the struct, or of
// each element. chunks marks the list of a row group's column chunks.
type footerField struct {
	list, chunks bool
	elem         byte
	cost         int64
	fields       map[int16]footerField
	num          numberKind
}

// numberKind is what a number of a footer has to be. None may be
// negative.
type numberKind byte

const (
	// aCount is rows, values or uncompressed bytes: up to
	// parquetMostCount.
	aCount numberKind = iota + 1
	// inFile is an offset into the file, or a length of bytes in it: up
	// to the file's size.
	inFile
)

var (
	keyValueFields  = map[int16]footerField{}
	schemaPathField = footerField{list: true, elem: thriftBinary, cost: 40}
	// footerFields are the fields of FileMetaData, by parquet.thrift. The
	// schema is read by schemaList.
	footerFields = map[int16]footerField{
		3: {num: aCount}, // num_rows
		4: {list: true, elem: thriftStruct, cost: 110, fields: rowGroupFields},
		5: {list: true, elem: thriftStruct, cost: 90, fields: keyValueFields},
		7: {list: true, elem: thriftStruct, cost: 32},
	}
	rowGroupFields = map[int16]footerField{
		1: {list: true, chunks: true, elem: thriftStruct, cost: 850, fields: map[int16]footerField{
			3: {fields: map[int16]footerField{
				2:  {list: true, elem: thriftI32, cost: 20},
				3:  schemaPathField,
				5:  {num: aCount}, // num_values
				6:  {num: aCount}, // total_uncompressed_size
				7:  {num: inFile}, // total_compressed_size
				9:  {num: inFile}, // data_page_offset
				11: {num: inFile}, // dictionary_page_offset
				14: {num: inFile}, // bloom_filter_offset
				15: {num: inFile}, // bloom_filter_length
				8:  {list: true, elem: thriftStruct, cost: 130, fields: keyValueFields},
				13: {list: true, elem: thriftStruct, cost: 40},
				16: {fields: map[int16]footerField{
					2: {list: true, elem: thriftI64, cost: 10},
					3: {list: true, elem: thriftI64, cost: 10},
				}},
				17: {fields: map[int16]footerField{2: {list: true, elem: thriftI32, cost: 4}}},
			}},
			8: {fields: map[int16]footerField{2: {fields: map[int16]footerField{1: schemaPathField}}}},
		}},
		2: {num: aCount}, // total_byte_size
		3: {num: aCount}, // num_rows
		4: {list: true, elem: thriftStruct, cost: 24},
		6: {num: inFile}, // total_compressed_size
	}
)

const (
	// A schema element, and each byte of its name, which DuckDB copies
	// for every step of planning a statement.
	schemaElementCost = 2200
	schemaNameCost    = 17
)

// logicalGeometry and logicalGeography are the ids of those types in
// parquet.thrift's LogicalType. DuckDB 1.5 parses the coordinate system
// such a column names, which can be a JSON document of any length.
const (
	logicalGeometry  = 17
	logicalGeography = 18
)

// ParquetFooterError is a footer that must not be given to DuckDB, or
// that no reader could make sense of.
type ParquetFooterError struct{ Why string }

func (e *ParquetFooterError) Error() string { return "the Parquet cannot be read: " + e.Why }

func (e *ParquetFooterError) Unwrap() error { return duckdb.ErrParquetFooter }

var (
	errFooterDamaged = &ParquetFooterError{Why: "its footer is damaged"}
	errFooterNumber  = &ParquetFooterError{Why: "its footer gives a size, a row count or an offset that cannot be right"}
)

// footerTooBig is a footer that takes about used bytes of memory to read,
// or that is used bytes long itself, where most are allowed.
func footerTooBig(what string, used, most int64) error {
	mib := func(n int64) int64 { return (n + 1<<20 - 1) >> 20 }
	return &ParquetFooterError{Why: fmt.Sprintf("its footer %s %dMiB, more than the limit of %dMiB; write it with larger row groups or fewer columns",
		what, mib(used), most>>20)}
}

// GuardParquetFooter gives an error that matches duckdb.ErrParquetFooter
// when the footer of the Parquet at path is not safe for DuckDB: it is
// damaged, holds more than one schema, of which a reader takes either,
// its schema nests too deep or has too many columns, a size, a count or an
// offset in it cannot be right, or DuckDB would take more than budget
// bytes to read it. Any other error is one of reading
// the file.
func GuardParquetFooter(path string, budget int64) error {
	n, err := duckdb.ParquetFooterBytes(path)
	if err != nil {
		return err
	}
	// Read whole below, and again by DuckDB.
	if n > budget/4 {
		return footerTooBig("is", n, budget/4)
	}
	fh, err := os.Open(path)
	if err != nil {
		return err
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return err
	}
	buf := make([]byte, n)
	if _, err := fh.ReadAt(buf, st.Size()-8-n); err != nil {
		return err
	}
	if _, err := guardFooter(buf, st.Size(), budget); err != nil {
		return err
	}
	return nil
}

// footerGuard walks a footer, adding up in used what DuckDB would
// allocate. Going on past the budget costs no more than the footer's
// length, and lets a refusal say how far over it is.
type footerGuard struct {
	thriftReader
	// size is the file's.
	size, used int64
	// leaves are the schema's columns that hold values, -1 before it is
	// read. least and most are the fewest and most chunks of a row group.
	leaves, least, most int
}

// guardFooter checks the footer of a file of size bytes and returns the
// memory it takes, at most budget.
func guardFooter(buf []byte, size, budget int64) (int64, error) {
	g := &footerGuard{thriftReader: thriftReader{buf: buf}, size: size, used: int64(len(buf)), leaves: -1, least: -1}
	err := g.structure(footerFields, true)
	if g.used > budget {
		return g.used, footerTooBig("takes about", g.used, budget)
	}
	if err != nil {
		return g.used, err
	}
	// DuckDB does not look at how many chunks a row group has until it
	// has built them, and then gives an internal error.
	if g.leaves < 0 || g.least >= 0 && (g.least != g.leaves || g.most != g.leaves) {
		return g.used, errFooterDamaged
	}
	return g.used, nil
}

// structure walks a struct with the given fields; file is set for the
// footer itself.
func (g *footerGuard) structure(fields map[int16]footerField, file bool) error {
	var last int16
	for {
		id, typ, ok := g.field(&last)
		if !ok {
			return errFooterDamaged
		}
		f, known := fields[id]
		var err error
		switch {
		case typ == thriftStop:
			return nil
		case file && id == 2 && typ == thriftList:
			err = g.schemaList()
		case known && f.list && typ == thriftList:
			err = g.elements(f)
		case known && f.num != 0 && (typ == thriftI64 || typ == thriftI32):
			err = g.number(f.num)
		case known && f.fields != nil && typ == thriftStruct:
			err = g.structure(f.fields, false)
		default:
			// A string is copied; anything else here is a number, or a
			// field DuckDB passes over as well.
			at := g.pos
			if !g.skip(typ, 0) {
				return errFooterDamaged
			}
			g.used += int64(g.pos - at)
		}
		if err != nil {
			return err
		}
	}
}

// number reads a number and checks that it can be what k says.
func (g *footerGuard) number(k numberKind) error {
	v, ok := g.zigzag()
	if !ok {
		return errFooterDamaged
	}
	most := int64(parquetMostCount)
	if k == inFile {
		most = g.size
	}
	if v < 0 || v > most {
		return errFooterNumber
	}
	return nil
}

// elements walks the list f. It is paid for by the length it says it
// has, which is what DuckDB allocates first.
func (g *footerGuard) elements(f footerField) error {
	n, elem, ok := g.list()
	// DuckDB reads the elements as the type it expects, whatever the list
	// says they are.
	if !ok || elem != f.elem && n > 0 {
		return errFooterDamaged
	}
	g.used += int64(n) * f.cost
	if f.chunks {
		if g.least < 0 || n < g.least {
			g.least = n
		}
		g.most = max(g.most, n)
	}
	for range n {
		if f.fields != nil {
			if err := g.structure(f.fields, false); err != nil {
				return err
			}
			continue
		}
		at := g.pos
		if !g.skipElement(elem, 0) {
			return errFooterDamaged
		}
		g.used += int64(g.pos - at)
	}
	return nil
}

func (g *footerGuard) schemaList() error {
	if g.leaves >= 0 {
		return &ParquetFooterError{Why: "its footer has more than one schema"}
	}
	size, elem, ok := g.list()
	if !ok || elem != thriftStruct || size < 1 {
		return errFooterDamaged
	}
	if size > parquetGuardElements {
		return &ParquetFooterError{Why: "it has more than 10000 columns, nested ones included"}
	}
	g.used += int64(size) * schemaElementCost
	g.leaves = 0
	// open has, for the root and each group around the next element, how
	// many children are still to come.
	var open []int
	for i := range size {
		at := g.pos
		el, ok := g.schemaElement()
		if !ok {
			return errFooterDamaged
		}
		if el.geo {
			return &ParquetFooterError{Why: "it has a column of geometry or geography type"}
		}
		name, children := el.name, el.children
		g.used += int64(len(name))*schemaNameCost + int64(g.pos-at)
		if i > 0 {
			for len(open) > 0 && open[len(open)-1] == 0 {
				open = open[:len(open)-1]
			}
			if len(open) == 0 {
				continue // past the root's last child: no reader sees it
			}
			open[len(open)-1]--
			if children == 0 {
				g.leaves++
			}
		}
		if children > 0 {
			open = append(open, children)
		}
		if len(open) > parquetSchemaDepth {
			return &ParquetFooterError{Why: "its columns are nested too deep"}
		}
	}
	return nil
}

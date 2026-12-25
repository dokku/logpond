package segments

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #143: the row schema version of a Parquet file is told by its
// columns. The code that registers a file without having written it
// (recovery, an import) reads the column names from the footer here,
// in Go: no DuckDB instance is opened and no more than
// parquetSchemaRead bytes of the footer are read, so the check costs
// the same for a file of any size.

// parquetSchemaRead bounds how much of a footer is read for its
// schema. The schema is the footer's second field, ahead of the row
// groups; a Logpond file's is a few kilobytes.
const parquetSchemaRead = 1 << 20

// parquetSchemaElements bounds how many schema elements a footer may
// name before it is refused, which bounds what reading one allocates.
const parquetSchemaElements = 100000

// errParquetSchema is a footer whose schema could not be read.
var errParquetSchema = errors.New("reading the Parquet footer's schema")

// ParquetSchemaVersion is the row schema version of the Parquet at
// path, by its top-level columns: version 2 has rest and no raw, and
// anything else is version 1 (query.LayoutOf's rule).
func ParquetSchemaVersion(path string) (int, error) {
	cols, err := ParquetColumns(path)
	if err != nil {
		return 0, err
	}
	var raw, rest bool
	for _, c := range cols {
		raw = raw || c == "raw"
		rest = rest || c == "rest"
	}
	if rest && !raw {
		return SchemaVersion2, nil
	}
	return SchemaVersion1, nil
}

// CheckManifestSchema refuses a manifest whose schema_version is not
// the one the Parquet's columns tell. A Parquet whose footer cannot be
// read is not checked: it is refused or fails where it did before.
func CheckManifestSchema(m Manifest, parquetPath string) error {
	v, err := ParquetSchemaVersion(parquetPath)
	if err != nil {
		return nil
	}
	if v != m.Schema() {
		return fmt.Errorf("schema_version %d does not match the Parquet, whose columns are schema version %d", m.Schema(), v)
	}
	return nil
}

// ParquetColumns is the names of the top-level columns of the Parquet
// at path, read from the start of its footer.
func ParquetColumns(path string) ([]string, error) {
	n, err := duckdb.ParquetFooterBytes(path)
	if err != nil {
		return nil, err
	}
	fh, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, min(n, parquetSchemaRead))
	if _, err := fh.ReadAt(buf, st.Size()-8-n); err != nil && err != io.EOF {
		return nil, err
	}
	cols, err := parquetColumns(buf)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cols, nil
}

// parquetColumns reads the schema out of the leading bytes of a
// FileMetaData in Thrift's compact protocol: field 2, a list of
// SchemaElement whose first is the root. Each element carries its name
// (field 4) and its number of children (field 5); the top-level
// columns are the root's children, and a nested column's descendants
// are passed over.
func parquetColumns(buf []byte) ([]string, error) {
	t := thriftReader{buf: buf}
	var last int16
	for {
		id, typ, ok := t.field(&last)
		if !ok {
			return nil, errParquetSchema
		}
		if typ == thriftStop {
			return nil, errParquetSchema
		}
		if id == 2 && typ == thriftList {
			break
		}
		if !t.skip(typ, 0) {
			return nil, errParquetSchema
		}
	}
	size, elem, ok := t.list()
	if !ok || elem != thriftStruct || size < 1 || size > parquetSchemaElements {
		return nil, errParquetSchema
	}
	var cols []string
	// below counts the elements still to come under the current
	// top-level column.
	below := 0
	for i := 0; i < size; i++ {
		name, children, ok := t.schemaElement()
		if !ok {
			return nil, errParquetSchema
		}
		switch {
		case i == 0:
			// The root.
		case below > 0:
			below += children - 1
		default:
			cols = append(cols, name)
			below = children
		}
	}
	return cols, nil
}

// Thrift compact protocol types.
const (
	thriftStop   = 0
	thriftTrue   = 1
	thriftFalse  = 2
	thriftByte   = 3
	thriftI16    = 4
	thriftI32    = 5
	thriftI64    = 6
	thriftDouble = 7
	thriftBinary = 8
	thriftList   = 9
	thriftSet    = 10
	thriftMap    = 11
	thriftStruct = 12

	// thriftDepth bounds nesting when a value is skipped.
	thriftDepth = 16
)

// thriftReader reads compact protocol values from buf. Every method
// reports false when buf ends early or holds something malformed.
type thriftReader struct {
	buf []byte
	pos int
}

func (t *thriftReader) byte() (byte, bool) {
	if t.pos >= len(t.buf) {
		return 0, false
	}
	b := t.buf[t.pos]
	t.pos++
	return b, true
}

func (t *thriftReader) varint() (uint64, bool) {
	var v uint64
	for shift := uint(0); shift < 64; shift += 7 {
		b, ok := t.byte()
		if !ok {
			return 0, false
		}
		v |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			return v, true
		}
	}
	return 0, false
}

func (t *thriftReader) zigzag() (int64, bool) {
	v, ok := t.varint()
	return int64(v>>1) ^ -int64(v&1), ok
}

func (t *thriftReader) advance(n uint64) bool {
	if n > uint64(len(t.buf)-t.pos) {
		return false
	}
	t.pos += int(n)
	return true
}

func (t *thriftReader) binary() ([]byte, bool) {
	n, ok := t.varint()
	if !ok {
		return nil, false
	}
	start := t.pos
	if !t.advance(n) {
		return nil, false
	}
	return t.buf[start:t.pos], true
}

// field reads a field header: its id and type, or thriftStop at the
// struct's end. last is the struct's previous field id.
func (t *thriftReader) field(last *int16) (id int16, typ byte, ok bool) {
	b, ok := t.byte()
	if !ok {
		return 0, 0, false
	}
	if b == thriftStop {
		return 0, thriftStop, true
	}
	typ = b & 0x0f
	if delta := int16(b >> 4); delta != 0 {
		id = *last + delta
	} else {
		v, ok := t.zigzag()
		if !ok {
			return 0, 0, false
		}
		id = int16(v)
	}
	*last = id
	return id, typ, true
}

// list reads a list or set header.
func (t *thriftReader) list() (size int, elem byte, ok bool) {
	b, ok := t.byte()
	if !ok {
		return 0, 0, false
	}
	elem = b & 0x0f
	n := uint64(b >> 4)
	if n == 15 {
		if n, ok = t.varint(); !ok {
			return 0, 0, false
		}
	}
	// Every element takes at least a byte.
	if n > uint64(len(t.buf)-t.pos) {
		return 0, 0, false
	}
	return int(n), elem, true
}

// skip passes over a value of type typ.
func (t *thriftReader) skip(typ byte, depth int) bool {
	if depth > thriftDepth {
		return false
	}
	switch typ {
	case thriftTrue, thriftFalse:
		return true
	case thriftByte:
		return t.advance(1)
	case thriftI16, thriftI32, thriftI64:
		_, ok := t.varint()
		return ok
	case thriftDouble:
		return t.advance(8)
	case thriftBinary:
		_, ok := t.binary()
		return ok
	case thriftList, thriftSet:
		size, elem, ok := t.list()
		if !ok {
			return false
		}
		for i := 0; i < size; i++ {
			if !t.skipElement(elem, depth+1) {
				return false
			}
		}
		return true
	case thriftMap:
		n, ok := t.varint()
		if !ok || n > uint64(len(t.buf)-t.pos) {
			return false
		}
		if n == 0 {
			return true
		}
		kv, ok := t.byte()
		if !ok {
			return false
		}
		for i := uint64(0); i < n; i++ {
			if !t.skipElement(kv>>4, depth+1) || !t.skipElement(kv&0x0f, depth+1) {
				return false
			}
		}
		return true
	case thriftStruct:
		var last int16
		for {
			_, ft, ok := t.field(&last)
			if !ok {
				return false
			}
			if ft == thriftStop {
				return true
			}
			if !t.skip(ft, depth+1) {
				return false
			}
		}
	}
	return false
}

// skipElement passes over a list, set or map element: a boolean there
// takes a byte, where a boolean field's value is in its header.
func (t *thriftReader) skipElement(typ byte, depth int) bool {
	if typ == thriftTrue || typ == thriftFalse {
		return t.advance(1)
	}
	return t.skip(typ, depth)
}

// schemaElement reads one SchemaElement: its name and how many
// children it has.
func (t *thriftReader) schemaElement() (name string, children int, ok bool) {
	var last int16
	for {
		id, typ, ok := t.field(&last)
		if !ok {
			return "", 0, false
		}
		switch {
		case typ == thriftStop:
			return name, children, true
		case id == 4 && typ == thriftBinary:
			b, ok := t.binary()
			if !ok {
				return "", 0, false
			}
			name = string(b)
		case id == 5 && typ == thriftI32:
			v, ok := t.zigzag()
			if !ok || v < 0 || v > int64(len(t.buf)) {
				return "", 0, false
			}
			children = int(v)
		default:
			if !t.skip(typ, 0) {
				return "", 0, false
			}
		}
	}
}

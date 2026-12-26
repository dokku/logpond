package segments

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The page headers of a new import are compared with its footer (#425).
// A footer can claim rows that the file does not have, which passes every
// check of the footer and fails every read. Reading a row of each row
// group would find that too, but a row is read by decompressing its
// pages, and DuckDB writes a page for a whole column chunk, so that would
// decompress the file. The headers say how many values each page holds
// and are not compressed.
//
// What is in the pages is not looked at: text that is not UTF-8, JSON
// that is none and compressed bytes that are damaged are found when a
// search reads them (internal/query/unreadable.go).

const (
	// parquetPagesMost is how many page headers one import has read. A
	// file from DuckDB has one a column chunk and row group, one from
	// pyarrow about one a megabyte.
	parquetPagesMost = 1 << 20
	// parquetPageHeaderFirst and parquetPageHeaderMost are how much is
	// read for a header at first, and at most when it does not end there:
	// some writers put the page's least and greatest value in it.
	parquetPageHeaderFirst = 512
	parquetPageHeaderMost  = 1 << 20
	// parquetHeadersMost is how many bytes of page headers one import has
	// read. A header takes some 30 bytes, and what it holds beyond that is
	// the writer's choice; many chunks can also name the same one.
	parquetHeadersMost = 64 << 20
	// parquetHeadersCheck is after how many bytes of headers, or pages,
	// the check looks whether it is to end.
	parquetHeadersCheck, parquetPagesCheck = 1 << 20, 256
)

// errPagesUnknown ends a check that cannot tell anything more.
var errPagesUnknown = errors.New("page headers not checked further")

// parquetChunk is a column chunk of a footer.
type parquetChunk struct {
	column             string
	values, data, dict int64
}

// CheckParquetPages gives a *ParquetFooterError when the pages of the
// top-level columns named, in lower case, hold fewer values than the
// footer of the Parquet at path gives them, or have no readable header.
// The footer must have passed GuardParquetFooter. It stops without an
// error past parquetPagesMost pages or parquetHeadersMost, and gives ctx's error when that
// ends. Any other error is one of reading the file.
func CheckParquetPages(ctx context.Context, path string, columns []string) error {
	n, err := duckdb.ParquetFooterBytes(path)
	if err != nil {
		return err
	}
	fh, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = fh.Close() }()
	st, err := fh.Stat()
	if err != nil {
		return err
	}
	footer := make([]byte, n)
	dataEnd := st.Size() - 8 - n
	if _, err := fh.ReadAt(footer, dataEnd); err != nil {
		return err
	}
	c := &pageChecker{ctx: ctx, file: fh, end: dataEnd, want: map[string]bool{}, buf: make([]byte, parquetPageHeaderFirst)}
	for _, name := range columns {
		c.want[name] = true
	}
	if err := c.footer(footer); err != nil && !errors.Is(err, errPagesUnknown) {
		return err
	}
	return nil
}

type pageChecker struct {
	ctx   context.Context
	file  io.ReaderAt
	end   int64 // where the pages end and the footer starts
	want  map[string]bool
	buf   []byte
	pages int
	read  int64 // the bytes of headers looked at
	next  int64 // looks at ctx once read is past it
}

// footer checks the chunks of each row group as it comes to it.
func (c *pageChecker) footer(buf []byte) error {
	t := &thriftReader{buf: buf}
	return eachField(t, func(id int16, typ byte) (bool, error) {
		if id != 4 || typ != thriftList {
			return false, nil
		}
		return true, eachStruct(t, func() error { return c.rowGroup(t) })
	})
}

func (c *pageChecker) rowGroup(t *thriftReader) error {
	var chunks []parquetChunk
	var rows int64
	err := eachField(t, func(id int16, typ byte) (bool, error) {
		switch {
		case id == 1 && typ == thriftList:
			return true, eachStruct(t, func() error {
				ch, err := readChunk(t)
				if c.want[ch.column] {
					chunks = append(chunks, ch)
				}
				return err
			})
		case id == 3 && typ == thriftI64:
			return true, readInt(t, &rows)
		}
		return false, nil
	})
	if err != nil {
		return err
	}
	for _, ch := range chunks {
		if ch.values < rows {
			return fewerValues(ch.column)
		}
		if err := c.chunk(ch); err != nil {
			return err
		}
	}
	return nil
}

// readChunk reads a ColumnChunk. Its column is "" for one inside another.
func readChunk(t *thriftReader) (parquetChunk, error) {
	var ch parquetChunk
	err := eachField(t, func(id int16, typ byte) (bool, error) {
		if id != 3 || typ != thriftStruct {
			return false, nil
		}
		return true, eachField(t, func(id int16, typ byte) (bool, error) {
			switch {
			case id == 3 && typ == thriftList:
				size, _, ok := t.list()
				if !ok {
					return true, errFooterDamaged
				}
				for range size {
					name, ok := t.binary()
					if !ok {
						return true, errFooterDamaged
					}
					if size == 1 {
						ch.column = asciiLower(string(name))
					}
				}
				return true, nil
			case id == 5 && typ == thriftI64:
				return true, readInt(t, &ch.values)
			case id == 9 && typ == thriftI64:
				return true, readInt(t, &ch.data)
			case id == 11 && typ == thriftI64:
				return true, readInt(t, &ch.dict)
			}
			return false, nil
		})
	})
	return ch, err
}

// chunk adds up the values of a chunk's pages until they are as many as
// the footer says.
func (c *pageChecker) chunk(ch parquetChunk) error {
	at := ch.data
	if ch.dict > 0 && ch.dict < at {
		at = ch.dict
	}
	for left := ch.values; left > 0; {
		if c.pages++; c.pages > parquetPagesMost {
			return errPagesUnknown
		}
		if c.pages%parquetPagesCheck == 0 && c.ctx.Err() != nil {
			return c.ctx.Err()
		}
		if at >= c.end {
			return fewerValues(ch.column)
		}
		length, size, values, err := c.header(at)
		if errors.Is(err, errFooterDamaged) {
			return &ParquetFooterError{Why: fmt.Sprintf("the pages of its column %q are damaged", ch.column)}
		}
		if err != nil {
			return err
		}
		if at += length; size > c.end-at {
			return fewerValues(ch.column)
		}
		at += size
		left -= values
	}
	return nil
}

func fewerValues(column string) error {
	return &ParquetFooterError{Why: fmt.Sprintf("its column %q has fewer values than its footer says", column)}
}

// header reads the page header at at: its own length, that of the page
// behind it, and how many values a data page has.
func (c *pageChecker) header(at int64) (length, size, values int64, err error) {
	for want := int64(parquetPageHeaderFirst); ; want = min(want*8, parquetPageHeaderMost) {
		if c.read > parquetHeadersMost {
			return 0, 0, 0, errPagesUnknown
		}
		if c.read >= c.next {
			c.next = c.read + parquetHeadersCheck
			if err := c.ctx.Err(); err != nil {
				return 0, 0, 0, err
			}
		}
		got := min(want, c.end-at)
		if int64(len(c.buf)) < got {
			c.buf = make([]byte, got)
		}
		if _, err := c.file.ReadAt(c.buf[:got], at); err != nil {
			return 0, 0, 0, err
		}
		t := &thriftReader{buf: c.buf[:got]}
		size, values, err = pageHeader(t)
		if c.read += int64(t.pos); err != nil {
			c.read += got - int64(t.pos)
		}
		switch {
		case err == nil:
			return int64(t.pos), size, values, nil
		case got < want:
			return 0, 0, 0, err
		case want >= parquetPageHeaderMost:
			return 0, 0, 0, errPagesUnknown
		}
	}
}

// pageHeader reads a PageHeader: the compressed size of its page, and the
// values of a data page of either version.
func pageHeader(t *thriftReader) (size, values int64, err error) {
	size = -1
	err = eachField(t, func(id int16, typ byte) (bool, error) {
		switch {
		case id == 3 && typ == thriftI32:
			return true, readInt(t, &size)
		case (id == 5 || id == 8) && typ == thriftStruct:
			return true, eachField(t, func(id int16, typ byte) (bool, error) {
				if id == 1 && typ == thriftI32 {
					return true, readInt(t, &values)
				}
				return false, nil
			})
		}
		return false, nil
	})
	if err == nil && (size < 0 || values < 0) {
		err = errFooterDamaged
	}
	return size, values, err
}

func readInt(t *thriftReader, v *int64) error {
	n, ok := t.zigzag()
	if !ok {
		return errFooterDamaged
	}
	*v = n
	return nil
}

// eachField hands the fields of a struct to f, which reports whether it
// has read the field's value; one it has not is passed over.
func eachField(t *thriftReader, f func(id int16, typ byte) (bool, error)) error {
	var last int16
	for {
		id, typ, ok := t.field(&last)
		if !ok {
			return errFooterDamaged
		}
		if typ == thriftStop {
			return nil
		}
		done, err := f(id, typ)
		if err != nil {
			return err
		}
		if !done && !t.skip(typ, 0) {
			return errFooterDamaged
		}
	}
}

func eachStruct(t *thriftReader, f func() error) error {
	n, elem, ok := t.list()
	if !ok || elem != thriftStruct && n > 0 {
		return errFooterDamaged
	}
	for range n {
		if err := f(); err != nil {
			return err
		}
	}
	return nil
}

// asciiLower is s with its ASCII letters in lower case, which is all
// that DuckDB ignores the case of in a name.
func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if 'A' <= r && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

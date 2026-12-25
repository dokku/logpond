package duckdb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
)

// ParquetFooterBytes is the length of a Parquet file's footer, from the
// four bytes before its closing "PAR1" (#304). DuckDB reads the whole
// footer into one buffer under memory_limit, and its parsed copy, about
// 3.4 times the footer, lives outside it, so readers size their limits
// and grants by it. A file too short for a Parquet file, without the
// closing magic, or whose length is 0 or runs past the file's leading
// "PAR1" is an error. A missing file's error satisfies os.IsNotExist.
func ParquetFooterBytes(path string) (int64, error) {
	fh, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return 0, err
	}
	size := st.Size()
	// "PAR1", at least one byte of footer, its length and "PAR1".
	if size < 12 {
		return 0, footerErrorf("%s: too short for a Parquet file (%d bytes)", path, size)
	}
	var tail [8]byte
	if _, err := fh.ReadAt(tail[:], size-8); err != nil {
		return 0, err
	}
	if string(tail[4:]) != "PAR1" {
		return 0, footerErrorf("%s: no Parquet footer", path)
	}
	n := int64(binary.LittleEndian.Uint32(tail[:4]))
	if n == 0 || n > size-12 {
		return 0, footerErrorf("%s: Parquet footer length %d does not fit a %d-byte file", path, n, size)
	}
	return n, nil
}

// ErrParquetFooter is a file that has no Parquet footer where one must
// be, as opposed to one that could not be read.
var ErrParquetFooter = errors.New("no Parquet footer")

type footerError struct{ msg string }

func (e *footerError) Error() string { return e.msg }
func (e *footerError) Unwrap() error { return ErrParquetFooter }

func footerErrorf(format string, args ...any) error {
	return &footerError{fmt.Sprintf(format, args...)}
}

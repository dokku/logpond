package segments

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// countingReader is a page header at 0 and zeros after it. It counts
// what is read.
type countingReader struct {
	head []byte
	read int64
}

func (r *countingReader) ReadAt(p []byte, off int64) (int, error) {
	r.read += int64(len(p))
	clear(p)
	if off < int64(len(r.head)) {
		copy(p, r.head[off:])
	}
	return len(p), nil
}

// header425 is the header of a data page with one value, with n bytes of
// something else in it.
func header425(n int) []byte {
	b := []byte{0x15, 0, 0x15, 0, 0x15, 0} // type and sizes, i32 fields 1 to 3
	b = append(b, 0x2c, 0x15, 2)           // field 5, a struct whose field 1 is one value
	b = append(b, 0x48)                    // its field 5, a binary
	v := uint64(n)
	for ; v >= 0x80; v >>= 7 {
		b = append(b, byte(v)|0x80)
	}
	b = append(b, byte(v))
	b = append(b, bytes.Repeat([]byte{'x'}, n)...)
	return append(b, 0, 0)
}

// #425: many chunks at one large header are looked at up to a total of
// bytes, and the check ends when ctx does.
func TestCheckParquetPages425_HeaderBytes(t *testing.T) {
	walk := func(ctx context.Context, n int) (int64, int, error) {
		r := &countingReader{head: header425(n)}
		c := &pageChecker{ctx: ctx, file: r, end: 1 << 30, buf: make([]byte, parquetPageHeaderFirst)}
		for i := range 40000 {
			if err := c.chunk(parquetChunk{column: "raw", values: 1}); err != nil {
				return r.read, i, err
			}
		}
		return r.read, 40000, nil
	}
	if _, n, err := walk(context.Background(), 20); err != nil {
		t.Errorf("small headers: %v after %d chunks", err, n)
	}
	read, n, err := walk(context.Background(), 900<<10)
	if !errors.Is(err, errPagesUnknown) || n == 0 || read > 2*parquetHeadersMost {
		t.Errorf("large headers: %v after %d chunks and %d bytes", err, n, read)
	}
	read, n, err = walk(context.Background(), 1900<<10)
	if !errors.Is(err, errPagesUnknown) || n != 0 || read > 2*parquetPageHeaderMost {
		t.Errorf("one over the limit: %v after %d chunks and %d bytes", err, n, read)
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if _, n, err := walk(ended, 900<<10); !errors.Is(err, context.Canceled) || n > 1 {
		t.Errorf("cancelled: %v after %d chunks", err, n)
	}
}

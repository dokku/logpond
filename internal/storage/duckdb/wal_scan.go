package duckdb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/dokku/logpond/internal/limits"
)

// walScanBuffer is how much of a WAL is read at a time.
const walScanBuffer = 64 << 10

// The parts of DuckDB's WAL format the scan reads. A WAL begins with a
// version entry, which has no checksum; every later entry is its size
// and its checksum, 8 bytes each, and then its bytes. A transaction ends
// with a flush entry.
var (
	walHeaderV2   = []byte{0x64, 0x00, 0x62, 0x65, 0x00, 0x02, 0xff, 0xff}
	walFlushEntry = []byte{0x64, 0x00, 0x64, 0xff, 0xff}
)

// errWALFormat is a WAL the scan does not understand.
var errWALFormat = errors.New("not a WAL this version of Logpond can read")

// largestTransaction is the size of the largest transaction in the WAL
// at path, 0 for no WAL. It relies on DuckDB's file format, so anything
// it does not know (another version, an entry past the end of the file,
// a tail with no flush entry, an entry of a strange size) counts as one
// transaction with all that follows the last flush entry before it: a
// kill or a full disk leaves such a tail, and the replay stops there. It
// reads sizes only, and never
// allocates by one.
func largestTransaction(path string) int64 {
	f, err := os.Open(path)
	if err != nil {
		if st, serr := os.Stat(path); serr == nil {
			return st.Size()
		}
		return 0
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil || st.Size() == 0 {
		return 0
	}
	n, read, err := scanTransactions(f, st.Size())
	if err != nil {
		return max(n, st.Size()-read)
	}
	return n
}

// scanTransactions is the largest whole transaction, and where the last
// one ends when an error stops the scan.
func scanTransactions(f *os.File, size int64) (largest, read int64, err error) {
	r := bufio.NewReaderSize(f, walScanBuffer)
	head := make([]byte, len(walHeaderV2))
	if _, err := io.ReadFull(r, head); err != nil || !bytes.Equal(head, walHeaderV2) {
		return largest, read, errWALFormat
	}
	off := int64(len(head))
	var tx int64
	var frame [16]byte
	for off < size {
		if size-off < int64(len(frame)) {
			return largest, read, errWALFormat
		}
		if _, err := io.ReadFull(r, frame[:]); err != nil {
			return largest, read, err
		}
		off += int64(len(frame))
		n := binary.LittleEndian.Uint64(frame[:8])
		if n == 0 || n > uint64(size-off) {
			return largest, read, errWALFormat
		}
		flush := false
		if n == uint64(len(walFlushEntry)) {
			b, err := r.Peek(len(walFlushEntry))
			if err != nil {
				return largest, read, err
			}
			flush = bytes.Equal(b, walFlushEntry)
		}
		off += int64(n)
		if int64(n) <= int64(r.Buffered()) {
			if _, err := r.Discard(int(n)); err != nil {
				return largest, read, err
			}
		} else {
			if _, err := f.Seek(off, io.SeekStart); err != nil {
				return largest, read, err
			}
			r.Reset(f)
		}
		tx += int64(len(frame)) + int64(n)
		if flush {
			largest = max(largest, tx)
			tx, read = 0, off
		}
	}
	if tx != 0 {
		return largest, read, errWALFormat
	}
	return largest, read, nil
}

// replayNeed is the least memory limit that may replay the WALs of the
// database files at paths, and room the one that is enough
// (limits.ReplayNeed, ReplayRoom), 0 when none has one. Files are
// replayed one after the other.
func replayNeed(paths []string) (need, room int64) {
	var tx int64
	for _, p := range paths {
		tx = max(tx, largestTransaction(p+".wal"))
	}
	if tx == 0 {
		return 0, 0
	}
	return limits.ReplayNeed(tx), limits.ReplayRoom(tx)
}

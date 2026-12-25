package ingest

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"
	"unicode/utf8"
)

// The dead-letter folder (#326) keeps accepted events that a segment
// refuses for good, so the rest of their batch is stored and ingest goes
// on. Each record is one JSON line with the event's source and raw line,
// enough to send it again once the cause is fixed. Modelled on
// Logstash's dead letter queue: files rolled at a size, a total cap, and
// newer records dropped (and counted) when the cap is reached.

const (
	// DeadLetterMaxBytes caps the folder's total size.
	DeadLetterMaxBytes = 64 << 20
	// deadLetterFileBytes is the size past which a new file is started.
	deadLetterFileBytes = 8 << 20
	deadLetterExt       = ".ndjson"
)

// DeadLetterOptions configures OpenDeadLetter.
type DeadLetterOptions struct {
	// Dir is the folder, <data_dir>/ingest-deadletter.
	Dir string
	// MaxBytes and FileBytes override the cap and the roll size (tests).
	MaxBytes, FileBytes int64
	Logger              *slog.Logger
	// OnBytes is told the folder's size after each write and at open.
	OnBytes func(int64)
}

// DeadLetter writes the dead-letter folder. It is used by the flusher's
// goroutine only.
type DeadLetter struct {
	dir                 string
	maxBytes, fileBytes int64
	logger              *slog.Logger
	onBytes             func(int64)
	now                 func() time.Time

	cur     string // the file being written, "" before the first record
	curSize int64

	open func(path string) (deadLetterFile, error)
}

// deadLetterFile is the part of *os.File the writer uses, so tests can
// make writes fail.
type deadLetterFile interface {
	io.Writer
	Sync() error
	Truncate(size int64) error
	Close() error
	Stat() (os.FileInfo, error)
}

// OpenDeadLetter returns the writer for opts.Dir. The folder is created
// at the first record; its size is read now for the metric.
func OpenDeadLetter(opts DeadLetterOptions) *DeadLetter {
	d := &DeadLetter{
		dir: opts.Dir, maxBytes: opts.MaxBytes, fileBytes: opts.FileBytes,
		logger: opts.Logger, onBytes: opts.OnBytes, now: time.Now,
		open: func(path string) (deadLetterFile, error) {
			return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		},
	}
	if d.maxBytes <= 0 {
		d.maxBytes = DeadLetterMaxBytes
	}
	if d.fileBytes <= 0 {
		d.fileBytes = deadLetterFileBytes
	}
	if d.logger == nil {
		d.logger = slog.Default()
	}
	if d.onBytes == nil {
		d.onBytes = func(int64) {}
	}
	d.onBytes(d.size())
	return d
}

// Dir returns the folder.
func (d *DeadLetter) Dir() string { return d.dir }

// deadEvent is an event set aside, with why.
type deadEvent struct {
	ev     Event
	reason string
	err    error
	// repeat is set for an unknown row set aside at once because its
	// message matched one set aside before in the same segment (#330).
	repeat bool
}

type deadLetterRecord struct {
	Time      string `json:"time"`
	Reason    string `json:"reason"`
	Error     string `json:"error"`
	Source    string `json:"source"`
	Timestamp string `json:"timestamp"`
	Raw       string `json:"raw"`
	RawBase64 string `json:"raw_base64,omitempty"`
}

func encodeDeadLetter(at time.Time, de deadEvent) []byte {
	line := de.ev.RawLine()
	rec := deadLetterRecord{
		Time:   at.UTC().Format(time.RFC3339Nano),
		Reason: de.reason,
		Source: de.ev.Source,
		// Format, not MarshalJSON: it writes years past 9999 too.
		Timestamp: de.ev.Timestamp.UTC().Format(time.RFC3339Nano),
		Raw:       line,
	}
	if de.err != nil {
		rec.Error = de.err.Error()
	}
	if !utf8.ValidString(line) {
		// JSON replaces invalid bytes with U+FFFD; keep the original.
		rec.RawBase64 = base64.StdEncoding.EncodeToString([]byte(line))
	}
	b, _ := json.Marshal(rec)
	return append(b, '\n')
}

// size returns the folder's total size on disk, read each time so files
// an operator removes free room without a restart.
func (d *DeadLetter) size() int64 {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return 0
	}
	var n int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if info, err := e.Info(); err == nil {
			n += info.Size()
		}
	}
	return n
}

// Write appends events' records, in order, while they fit under the
// cap: a record larger than the cap is written only into an empty
// folder. It returns how many it wrote (always a prefix) and, when not
// all, why the rest were not.
func (d *DeadLetter) Write(events []deadEvent) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	if err := os.MkdirAll(d.dir, 0o755); err != nil {
		return 0, err
	}
	total := d.size()
	at := d.now()
	var buf []byte
	n := 0
	var capErr error
	for _, de := range events {
		rec := encodeDeadLetter(at, de)
		size := int64(len(rec))
		if total+int64(len(buf))+size > d.maxBytes && (total+int64(len(buf)) > 0) {
			capErr = fmt.Errorf("the dead-letter folder is at its cap of %d bytes", d.maxBytes)
			break
		}
		buf = append(buf, rec...)
		n++
	}
	if n == 0 {
		return 0, capErr
	}
	if err := d.append(buf); err != nil {
		return 0, err
	}
	d.onBytes(total + int64(len(buf)))
	return n, capErr
}

// append writes buf to the current file, starting a new one first when
// there is none or it is past the roll size. The file's size is read
// from the open file each time, since an operator may delete or edit it.
// A failed or short write is cut back to that size.
func (d *DeadLetter) append(buf []byte) error {
	created := false
	if d.cur == "" || d.curSize >= d.fileBytes {
		d.cur = filepath.Join(d.dir, d.now().UTC().Format("20060102T150405.000000000Z")+deadLetterExt)
		created = true
	}
	f, err := d.open(d.cur)
	if err != nil {
		d.cur = ""
		return err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		d.cur = ""
		return err
	}
	base := st.Size()
	if !created && base >= d.fileBytes {
		// Grown past the roll size since the last write: roll now.
		_ = f.Close()
		d.cur, d.curSize = "", base
		return d.append(buf)
	}
	if base == 0 {
		created = true
	}
	n, werr := f.Write(buf)
	if werr == nil && n < len(buf) {
		werr = io.ErrShortWrite
	}
	if werr != nil {
		if n > 0 {
			_ = f.Truncate(base)
		}
		_ = f.Close()
		d.curSize = base
		return werr
	}
	if err := f.Sync(); err != nil {
		// Not known to be on disk: counted as not written, so cut.
		_ = f.Truncate(base)
		_ = f.Close()
		d.curSize = base
		return err
	}
	if err := f.Close(); err != nil {
		// The records are on disk already (synced): not a failure.
		d.logger.Warn("closing a dead-letter file failed after writing it", "path", d.cur, "err", err)
	}
	if created {
		syncDir(d.dir)
		syncDir(filepath.Dir(d.dir))
	}
	d.curSize = base + int64(len(buf))
	return nil
}

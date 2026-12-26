package duckdb

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/dokku/logpond/internal/limits"
)

// What #144 (guard disk space) needs from an open segment's database:
// its size on disk, a reopen that reports a broken result, a thaw, and a
// cap on the spill folder.

// SpillDir is the folder DuckDB spills an open segment at path to.
func SpillDir(path string) string { return path + ".tmp" }

// FileSizes is an open segment's size on disk: Files is its two database
// files and their WALs (FilePaths), Spill the files in its spill folder.
type FileSizes struct {
	Files int64
	Spill int64
}

// Total is Files plus Spill.
func (s FileSizes) Total() int64 { return s.Files + s.Spill }

// FileBytesAt measures the files of the segment at path, skipping the
// ones that do not exist.
func FileBytesAt(path string) FileSizes {
	var out FileSizes
	for _, p := range FilePaths(path) {
		if st, err := os.Stat(p); err == nil {
			out.Files += st.Size()
		}
	}
	out.Spill = DirBytes(SpillDir(path))
	return out
}

// DirBytes is the total size of the regular files under dir, 0 when it
// does not exist.
func DirBytes(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type().IsRegular() {
			if info, err := d.Info(); err == nil {
				n += info.Size()
			}
		}
		return nil
	})
	return n
}

// FileBytes measures the connection's files (FileBytesAt). An in-memory
// connection has none.
func (c *Connection) FileBytes() FileSizes {
	if c.path == "" {
		return FileSizes{}
	}
	return FileBytesAt(c.path)
}

// ErrBroken is what Reopen returns when the files could not be attached
// again: the connection's handles are closed until a later reopen, or
// the next write, attaches them.
var ErrBroken = errors.New("the database could not be reopened")

// Reopen closes the database and opens its files again, replaying both
// WALs, as a fatal error does (#204's reopen with the current
// generation). It waits outside mu for a background operation in
// progress and, with no time bound, for reads that still hold the old
// instance. The new instance starts with DuckDB's defaults for every
// setting made with SET alone (threads, preserve_insertion_order,
// max_temp_directory_size) and without the old instance's TEMP tables;
// the memory limit and the freeze are kept. The spill folder is removed
// once the old instance is gone (#144).
//
// It returns an error wrapping ErrBroken when the connection is broken
// afterwards, also when another reopen ran meanwhile and left it so.
func (c *Connection) Reopen(ctx context.Context) error {
	if c.path == "" {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.reopenLocked(ctx)
	}
	c.mu.Lock()
	gen := c.ck.gen
	c.mu.Unlock()
	err := c.reopen(ctx, gen)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errClosed
	}
	if c.broken {
		if err == nil {
			err = ErrBroken
		} else if !errors.Is(err, ErrBroken) {
			err = fmt.Errorf("%w: %w", ErrBroken, err)
		}
		return err
	}
	return err
}

// Broken reports whether the last reopen failed and none is in
// progress, so the connection cannot be read until the next write
// reopens it. A reopen in progress is not broken: Query waits for it
// (#233). Tests use it; the segment manager reads ReopenState, which
// also gives the cause.
func (c *Connection) Broken() bool {
	broken, _ := c.ReopenState()
	return broken
}

// ReopenState is Broken and, when it holds, the failed attach's error,
// read as one. The caller classifies the error (a full disk or
// not); it names the database file. It takes no lock: a write or a
// replay holds mu for as long as it runs, and /healthz and /metrics ask
// every open segment (#443).
func (c *Connection) ReopenState() (broken bool, err error) {
	u := c.unreadable.Load()
	if u == nil {
		return false, nil
	}
	return true, u.err
}

type unreadable struct{ err error }

// noteStateLocked updates ReopenState's answer, after every change of
// closed, broken, reopenErr or ck.stopping. mu is held.
func (c *Connection) noteStateLocked() {
	broken := c.broken && !c.ck.stopping
	if c.closed {
		broken = needsReopen(c.reopenErr) // closed because it could not reopen (#443)
	}
	if !broken {
		c.unreadable.Store(nil)
		return
	}
	c.unreadable.Store(&unreadable{c.reopenErr})
}

// Reopening reports whether a reopen is in progress; a Close in
// progress is not one. Tests use it to wait for a reopen to start.
func (c *Connection) Reopening() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || !c.ck.stopping {
		return false
	}
	select {
	case <-c.ck.quit:
		return false
	default:
		return true
	}
}

// SetMaxTempDirectorySize caps how much the database may spill, for a
// seal (#144). DuckDB's default is 90% of the free space. A reopen
// starts the new instance without the cap.
func (c *Connection) SetMaxTempDirectorySize(ctx context.Context, bytes int64) error {
	if err := c.lockSettled(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	size := limits.FormatDuckDB(bytes)
	if _, err := c.conn.ExecContext(ctx, "SET max_temp_directory_size="+quoteString(size)); err != nil {
		return fmt.Errorf("setting max_temp_directory_size %s: %w", size, err)
	}
	c.spillCap = bytes
	return nil
}

// IsTempSpaceExhausted reports whether err is DuckDB refusing to spill
// past max_temp_directory_size. DuckDB reports it as an out-of-memory
// error from a statement, but as a TransactionContext error from a WAL
// replay (#236); either message names the setting.
func IsTempSpaceExhausted(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrSealPartsOverCap) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "max_temp_directory_size")
}

// PrivateOptions configure a private in-memory instance that reads a
// segment file on its own (FoldWALWith, CountFiles, ExportLateParquet):
// where it spills, how much, and its memory limit. Empty values leave
// DuckDB's defaults, except TempDir, whose default would be a ".tmp"
// folder in the working directory.
type PrivateOptions struct {
	TempDir string
	// MaxTempDirectoryBytes caps the spill, and an export's parts with
	// it (#162); 0 leaves DuckDB's default and no cap on the parts.
	MaxTempDirectoryBytes int64
	MemoryLimit           string
}

func (o PrivateOptions) statements() []string {
	var out []string
	if o.TempDir != "" {
		out = append(out, "SET temp_directory="+quoteString(o.TempDir))
	}
	if o.MaxTempDirectoryBytes > 0 {
		out = append(out, "SET max_temp_directory_size="+quoteString(limits.FormatDuckDB(o.MaxTempDirectoryBytes)))
	}
	return out
}

// openPrivate opens an in-memory instance set up by o.
func openPrivate(ctx context.Context, o PrivateOptions) (*Connection, error) {
	c, err := Open(ctx, "", o.MemoryLimit)
	if err != nil {
		return nil, fmt.Errorf("opening in-memory duckdb: %w", err)
	}
	for _, stmt := range o.statements() {
		if _, err := c.Conn().ExecContext(ctx, stmt); err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("%s: %w", stmt, err)
		}
	}
	c.mu.Lock()
	c.spillCap = o.MaxTempDirectoryBytes
	c.privateTemp = o.TempDir
	c.mu.Unlock()
	return c, nil
}

// CountFiles counts the events in each existing database file of paths,
// attaching each read-only in a private instance: a read-only attach
// replays a WAL in memory and leaves it on disk, creates no missing
// file and starts no checkpointer (#144). A path that does not exist
// counts 0.
func CountFiles(ctx context.Context, paths []string, o PrivateOptions) ([]int64, error) {
	out := make([]int64, len(paths))
	c, err := openPrivate(ctx, o)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Close() }()
	conn := c.Conn()
	for i, p := range paths {
		if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) {
			continue
		}
		alias := fmt.Sprintf("count%d", i)
		if _, err := conn.ExecContext(ctx, "ATTACH "+quoteString(p)+" AS "+alias+" (READ_ONLY)"); err != nil {
			return nil, fmt.Errorf("attaching %s: %w", p, err)
		}
		err := conn.QueryRowContext(ctx, "SELECT count(*) FROM "+alias+".main.events").Scan(&out[i])
		_, _ = conn.ExecContext(ctx, "DETACH "+alias)
		if err != nil {
			return nil, fmt.Errorf("counting %s: %w", p, err)
		}
	}
	return out, nil
}

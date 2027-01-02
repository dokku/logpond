package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/limits"
)

// errNotFrozen is CheckpointFrozen's error on a connection that is not
// frozen.
var errNotFrozen = errors.New("connection is not frozen")

// checkpointFrozenHook, when set by a test, runs before each file's
// checkpoint in CheckpointFrozen with the file's catalog; an error it
// returns is that checkpoint's.
var checkpointFrozenHook func(cat string) error

// CheckpointFrozen checkpoints each of a frozen connection's files whose
// WAL is not empty, on the seal's own connection, so a reader opened
// afterwards (OpenReader) attaches files with nothing to replay (#209).
// No read runs beside it: the freeze holds the read gate. It runs under
// whatever memory limit the caller set, the seal's. A checkpoint that
// fails may leave the database invalidated (IsInvalidated); the caller
// reopens it then, which replays the WAL without checkpointing.
func (c *Connection) CheckpointFrozen(ctx context.Context) error {
	if !c.frozen.Load() {
		return errNotFrozen
	}
	if c.path == "" {
		return nil
	}
	for f, cat := range catalogs {
		if c.walBytes(f) == 0 {
			continue
		}
		if checkpointFrozenHook != nil {
			if err := checkpointFrozenHook(cat); err != nil {
				c.noteCheckpointMemory(err)
				return fmt.Errorf("checkpointing %s before its seal: %w", dbFile(c.path, f), err)
			}
		}
		conn := c.Conn()
		if conn == nil {
			return errClosed
		}
		// A frozen connection runs no read, so its threads stop at once.
		exec := connExec(conn)
		if err := c.set.lowerThreads(ctx, exec); err != nil {
			return fmt.Errorf("checkpointing %s before its seal: %w", dbFile(c.path, f), err)
		}
		err := c.setMerges(ctx, conn, f)
		if err == nil {
			_, err = conn.ExecContext(ctx, "CHECKPOINT "+quoteIdent(cat))
		}
		c.raiseThreads(exec)
		if err != nil {
			c.noteCheckpointMemory(err)
			return fmt.Errorf("checkpointing %s before its seal: %w", dbFile(c.path, f), err)
		}
	}
	return nil
}

// WALBytes is the size of the connection's WALs together, 0 when they
// are empty or absent.
func (c *Connection) WALBytes() int64 {
	return c.walBytes(0) + c.walBytes(1)
}

// WALBytesAt is the size of the WALs of the segment at path together,
// whether or not a connection has it open.
func WALBytesAt(path string) int64 {
	var n int64
	for f := range catalogs {
		if st, err := os.Stat(dbFile(path, f) + ".wal"); err == nil {
			n += st.Size()
		}
	}
	return n
}

// DisableCheckpointOnShutdown makes the instance close without
// checkpointing (#209), for a connection whose files are about to be
// removed: its close then writes nothing to them, WAL or not, so a
// reader still open on them is undisturbed. It is instance-wide and
// runs on the cached connection; only a close whose files go to the
// tombstone calls it, right before Close.
func (c *Connection) DisableCheckpointOnShutdown(ctx context.Context) error {
	c.mu.Lock()
	c.closeDry = true
	c.mu.Unlock()
	conn := c.Conn()
	if conn == nil {
		return errClosed
	}
	_, err := conn.ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown")
	return err
}

// ErrReaderUnavailable is a read of a sealing segment whose reader could
// not open (#209): its attach failed, or the pool had no room for its
// WAL replay. It is diskspace.ErrSegmentUnavailable as well, so search
// lists the segment as unavailable; an export or an event lookup answers
// that the segment is sealing.
var ErrReaderUnavailable error = readerUnavailable{}

type readerUnavailable struct{}

func (readerUnavailable) Error() string {
	return "the sealing segment cannot be read now"
}

func (readerUnavailable) Is(target error) bool { return target == diskspace.ErrSegmentUnavailable }

// ErrReaderClosed is a Reader's error for a statement it interrupted or
// refused because it is closing.
var ErrReaderClosed = errors.New("segment reader is closing")

// ReaderOptions configure OpenReader.
type ReaderOptions struct {
	// TempDir is the reader's own spill folder, made by the caller and
	// used by no other instance; it is set once, before the attaches.
	// Empty: DuckDB's default.
	TempDir string
	// MemoryLimit, Threads and MaxTempBytes are the instance's settings
	// while it attaches, which replays any WAL: a replay grant, or the
	// floor. MaxTempBytes below 0 leaves the spill uncapped.
	MemoryLimit  int64
	Threads      int
	MaxTempBytes int64
	// OnHeldReads, when set, is told once when Close has waited
	// heldReadWarnAfter for reads still open.
	OnHeldReads func(open int, d time.Duration)
	// Legacy says which of the two files has the events table of before
	// #143: the segment's Connection.LegacyFiles.
	Legacy [2]bool
	// LineLimit, above 0, is the longest line a filter on raw builds on
	// the reader (#394): the line buffer is outside memory_limit, so it
	// is held to what one thread of a statement is granted. A longer
	// line fails the statement with ErrLineMemory.
	LineLimit int64
}

// Reader is a read-only DuckDB instance on an active segment's two files
// (#209), for reads while the segment seals: the seal's own instance
// runs no query. It attaches both files READ_ONLY as catalogs a and b,
// with the same events and events_keyed views as the writer, so every
// statement written for an open segment runs on it unchanged; a WAL left
// on the files is replayed in memory and left on disk.
//
// Nothing in DuckDB protects a reader from a writer that writes the
// files under it, so the files must not be written while it is open:
// the segment manager closes it before any reopen or close of the
// writer that could. Close interrupts its statements and waits for
// every connection of its pool, as a reopen of the writer does (#204).
type Reader struct {
	path string
	db   *sql.DB
	// base ends every statement when Close cancels it.
	base   context.Context
	cancel context.CancelFunc
	opts   ReaderOptions
	closed atomic.Bool
	once   sync.Once
}

// OpenReader opens a reader on the segment at path. The settings, the
// spill folder and the attaches run once, on the pool's first
// connection: temp_directory cannot change once it has been used.
func OpenReader(ctx context.Context, path string, o ReaderOptions) (*Reader, error) {
	for _, p := range []string{dbFile(path, 0), dbFile(path, 1)} {
		if _, err := os.Stat(p); err != nil {
			return nil, fmt.Errorf("opening a reader on %s: %w", path, err)
		}
	}
	var once sync.Once
	var initErr error
	connector, err := newConnector(func(execer driver.ExecerContext) error {
		bg := context.Background()
		exec := func(stmt string) error {
			_, err := execer.ExecContext(bg, stmt, nil)
			return err
		}
		if err := exec("SET TimeZone='UTC'"); err != nil {
			return err
		}
		once.Do(func() {
			stmts := readerSettings(o.MemoryLimit, o.Threads, o.MaxTempBytes)
			if o.TempDir != "" {
				stmts = append(stmts, "SET temp_directory="+quoteString(o.TempDir))
			}
			for f, cat := range catalogs {
				stmts = append(stmts, fmt.Sprintf("ATTACH %s AS %s (READ_ONLY)", quoteString(dbFile(path, f)), quoteIdent(cat)))
			}
			stmts = append(stmts, "USE memory")
			for _, s := range stmts {
				if initErr = exec(s); initErr != nil {
					return
				}
			}
			// The views read each file as version 2 rows, whichever
			// table it has (#143).
			for _, s := range viewsSQL(o.Legacy) {
				if initErr = exec(s); initErr != nil {
					return
				}
			}
		})
		if initErr != nil {
			return initErr
		}
		return exec("USE memory")
	})
	if err != nil {
		return nil, fmt.Errorf("opening a reader on %s: %w", path, err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("opening a reader on %s: %w", path, err)
	}
	if err := registerFunctions(ctx, db, o.LineLimit, nil); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("opening a reader on %s: %w", path, err)
	}
	base, cancel := context.WithCancel(context.Background())
	return &Reader{path: path, db: db, base: base, cancel: cancel, opts: o}, nil
}

// readerSettings are the SETs for a memory limit, threads and spill cap.
func readerSettings(limit int64, threads int, maxTemp int64) []string {
	var out []string
	if limit > 0 {
		out = append(out, "SET memory_limit="+quoteString(limits.FormatDuckDB(limit)))
	}
	if threads > 0 {
		out = append(out, "SET threads="+strconv.Itoa(threads))
	}
	if maxTemp >= 0 {
		out = append(out, "SET max_temp_directory_size="+quoteString(limits.FormatDuckDB(maxTemp)))
	}
	return out
}

// Set applies a statement's memory limit, threads and spill cap, or puts
// the floor back after one. The segment manager runs one statement at a
// time on a reader, so the instance-wide settings are the statement's.
func (r *Reader) Set(ctx context.Context, limit int64, threads int, maxTemp int64) error {
	if r.closed.Load() {
		return ErrReaderClosed
	}
	for _, s := range readerSettings(limit, threads, maxTemp) {
		if _, err := r.db.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("setting the segment reader's limits: %w", err)
		}
	}
	return nil
}

// stmt is ctx also ended by Close.
func (r *Reader) stmt(ctx context.Context) (context.Context, context.CancelFunc, func() bool) {
	sctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.base, cancel)
	return sctx, cancel, stop
}

// readErr is err, or ErrReaderClosed when Close ended the statement
// while the caller's context is live.
func (r *Reader) readErr(ctx context.Context, err error) error {
	if err == nil || ctx.Err() != nil {
		return err
	}
	if r.base.Err() != nil {
		return ErrReaderClosed
	}
	return err
}

// Query runs a read and returns its rows, which hold a connection of
// the reader until they are closed; Close waits for that, and closes
// rows still held when it starts.
func (r *Reader) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return r.QueryThen(ctx, nil, query, args...)
}

// QueryThen is Query, calling done (when not nil) once the statement has
// ended: when its rows are closed, or before it returns an error.
func (r *Reader) QueryThen(ctx context.Context, done func(), query string, args ...any) (*sql.Rows, error) {
	if done == nil {
		done = func() {}
	}
	if r.closed.Load() {
		done()
		return nil, ErrReaderClosed
	}
	sctx, cancel, stop := r.stmt(ctx)
	conn, err := r.db.Conn(sctx)
	if err != nil {
		stop()
		cancel()
		done()
		return nil, r.readErr(ctx, err)
	}
	rows, err := conn.QueryContext(sctx, query, args...)
	if err != nil {
		stop()
		cancel()
		_ = conn.Close()
		done()
		return nil, r.readErr(ctx, err)
	}
	// The rows keep the statement's context, which Close cancels, so a
	// Close closes them and its drain does not wait on a slow reader.
	// conn.Close returns once the rows are closed.
	go func() {
		_ = conn.Close()
		stop()
		cancel()
		done()
	}()
	return rows, nil
}

// QueryUnordered runs query with insertion order off for that statement
// and hands its rows to scan, as Connection.QueryUnordered does.
func (r *Reader) QueryUnordered(ctx context.Context, scan func(*sql.Rows) error, query string, args ...any) error {
	return r.pinned(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		err = scan(rows)
		if cerr := rows.Close(); err == nil {
			err = cerr
		}
		if err == nil {
			err = rows.Err()
		}
		return err
	})
}

// CountUnordered runs query, which returns one count, with insertion
// order off, as Connection.CountUnordered does.
func (r *Reader) CountUnordered(ctx context.Context, query string, args ...any) (int64, error) {
	var n int64
	err := r.pinned(ctx, func(ctx context.Context, conn *sql.Conn) error {
		return conn.QueryRowContext(ctx, query, args...).Scan(&n)
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// pinned runs fn on a pinned connection with insertion order off, reset
// afterwards; a connection whose SET or reset fails is closed rather
// than pooled.
func (r *Reader) pinned(ctx context.Context, fn func(context.Context, *sql.Conn) error) (err error) {
	if r.closed.Load() {
		return ErrReaderClosed
	}
	caller := ctx
	ctx, cancel, stop := r.stmt(ctx)
	defer func() {
		stop()
		cancel()
		err = r.readErr(caller, err)
	}()
	conn, err := r.db.Conn(ctx)
	if err != nil {
		return err
	}
	bad := false
	defer func() {
		if bad {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = conn.Close()
	}()
	if _, err := conn.ExecContext(ctx, unorderedSQL); err != nil {
		bad = true
		return err
	}
	qerr := ctx.Err()
	if qerr == nil {
		qerr = fn(ctx, conn)
	}
	rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), resetUnorderedTimeout)
	defer rcancel()
	if _, rerr := conn.ExecContext(rctx, resetUnorderedSQL); rerr != nil {
		bad = true
	}
	return qerr
}

// MemoryBytes is what the reader's instance holds now, from
// duckdb_memory(), for a measurement.
func (r *Reader) MemoryBytes(ctx context.Context) (int64, error) {
	if r.closed.Load() {
		return 0, ErrReaderClosed
	}
	var n int64
	err := r.db.QueryRowContext(ctx, "SELECT coalesce(sum(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory()").Scan(&n)
	return n, err
}

// SpillBytes is what the reader's spill folder holds now.
func (r *Reader) SpillBytes() int64 {
	if r.opts.TempDir == "" {
		return 0
	}
	return DirBytes(r.opts.TempDir)
}

// Close interrupts the reader's statements, closes rows still held, and
// waits, with no bound, until every connection of its pool is gone: the
// instance lives until then, and the writer must not reopen or close
// the files beside it (#204). The spill folder is removed last.
func (r *Reader) Close() error {
	var err error
	r.once.Do(func() {
		r.closed.Store(true)
		r.cancel()
		err = r.db.Close()
		start := time.Now()
		warned := false
		poll := time.Millisecond
		for openConns(r.db) > 0 {
			if !warned && time.Since(start) >= heldReadWarnAfter {
				warned = true
				if r.opts.OnHeldReads != nil {
					r.opts.OnHeldReads(openConns(r.db), time.Since(start))
				}
			}
			time.Sleep(poll)
			if poll < 50*time.Millisecond {
				poll *= 2
			}
		}
		if r.opts.TempDir != "" {
			_ = os.RemoveAll(r.opts.TempDir)
		}
	})
	return err
}

// ParseSettingSize parses a size as current_setting('memory_limit')
// gives it ("122.0 MiB", "1.0 GiB", "976.5 KiB", "512 bytes"). A size of
// 0 or one that does not parse is an error.
func ParseSettingSize(s string) (int64, error) {
	fields := strings.Fields(s)
	if len(fields) != 2 {
		return 0, fmt.Errorf("unrecognized size %q", s)
	}
	n, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return 0, fmt.Errorf("unrecognized size %q", s)
	}
	units := map[string]float64{
		"bytes": 1, "byte": 1, "B": 1,
		"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40,
		"KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
	}
	u, ok := units[fields[1]]
	if !ok {
		return 0, fmt.Errorf("unrecognized size %q", s)
	}
	v := int64(n * u)
	if v <= 0 {
		return 0, fmt.Errorf("size %q is not positive", s)
	}
	return v, nil
}

// Package duckdb wraps the embedded DuckDB engine that backs Logpond's
// active segments. Each open segment file is one *Connection; once a
// segment seals (PRD §7.2) the file is exported to Parquet and the
// connection is closed.
package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	duckdbdriver "github.com/marcboeker/go-duckdb/v2"
)

// SchemaSQL creates the events table that matches PRD §7.2's row schema.
// Exposed so callers can also issue the same CREATE TABLE against an
// in-memory DuckDB for tests that want to inspect rows without a file.
const SchemaSQL = `CREATE TABLE IF NOT EXISTS events (
    timestamp TIMESTAMP NOT NULL,
    service VARCHAR,
    level VARCHAR,
    message VARCHAR,
    host VARCHAR,
    source VARCHAR NOT NULL,
    attributes VARCHAR,
    raw VARCHAR
)`

// Connection owns a single DuckDB database file and a cached sql.Conn
// that writes go through. A write that leaves the database invalidated
// (DuckDB's fatal errors, such as a failed checkpoint) reopens the file,
// which replays its WAL, so the Connection stays usable (#165).
type Connection struct {
	path string

	hmu  sync.RWMutex // guards db and conn, which a reopen replaces
	db   *sql.DB
	conn *sql.Conn

	mu              sync.Mutex // serializes writes, checkpoints and reopens
	closed          bool
	broken          bool   // the last reopen failed; db and conn are closed
	memoryLimit     string // the memory_limit in effect, reapplied on reopen
	checkpointBytes int64  // WAL size at which CheckpointIfDue checkpoints
	// opts are the options the file was opened with. A reopen attaches
	// it with the same row group size (#192).
	opts OpenOptions

	// frozen is set by Freeze under mu (#208); see Freeze. Writers check
	// it before taking mu and again under it. A reopen keeps it.
	frozen atomic.Bool
	// inTx, when set by a test, runs inside InsertBatch's transaction
	// just before it commits.
	inTx func()
}

// OpenOptions configures OpenWith. Zero values mean the package
// defaults, today's constants.
type OpenOptions struct {
	// MemoryLimit is DuckDB's memory_limit; "" leaves DuckDB's default.
	MemoryLimit string
	// RowGroupSize is the ROW_GROUP_SIZE a database file is attached
	// with; 0 means ActiveRowGroupSize. DuckDB requires a multiple of
	// 2,048.
	RowGroupSize int
	// CheckpointBytes is the WAL size at which CheckpointIfDue
	// checkpoints, and the value SetCheckpointThreshold("") restores;
	// 0 means DefaultCheckpointBytes.
	CheckpointBytes int64
}

func (o OpenOptions) withDefaults() OpenOptions {
	if o.RowGroupSize <= 0 {
		o.RowGroupSize = ActiveRowGroupSize
	}
	if o.CheckpointBytes <= 0 {
		o.CheckpointBytes = DefaultCheckpointBytes
	}
	return o
}

// ErrFrozen is returned by writes to a connection whose segment has
// started sealing (Freeze). The caller writes the rows elsewhere.
var ErrFrozen = errors.New("segment is sealing and takes no more writes")

// DefaultCheckpointBytes is the WAL size at which CheckpointIfDue
// checkpoints a database file: DuckDB's own checkpoint_threshold default.
const DefaultCheckpointBytes = 16 << 20

// disabledCheckpointThreshold is the checkpoint_threshold every database
// file is opened with, so DuckDB never checkpoints on its own when a
// transaction commits (#165). A checkpoint that fails inside a commit
// (DuckDB 1.4.1, for example out of memory on 128KB events) drops every
// row the table held, in memory and in the file, and the commit's error
// is the only sign. An explicit CHECKPOINT that fails invalidates the
// database instead and leaves the rows in the WAL, so Logpond checkpoints
// itself (CheckpointIfDue) and reopens the file when one fails.
const disabledCheckpointThreshold = "1TB"

// ActiveRowGroupSize is the default row group size of an active
// segment's database file, in rows (#116); #192 derives it from the
// expected event size (internal/limits), and this is its value up to
// 1KB events. DuckDB's default is 122,880 rows, over
// 60MB of log events, and every checkpoint that adds rows to the last,
// partly filled row group reads that whole row group back into memory
// to compress it again. At 1,000 events a second the row group fills
// about every two minutes, and the checkpoints near the end of each fill
// pushed resident memory 100-150MB above steady state for a moment.
// With 16,384 rows (about 8MB) those spikes stay under 60MB. The cost is
// a slightly larger active file (about 8% at 1,000 events a second);
// sealed Parquet files are not affected.
const ActiveRowGroupSize = 16384

// attachedName is the catalog name a file-backed Connection attaches its
// database file under.
const attachedName = "segment"

// Open opens or creates a DuckDB database at path, applies the memory
// limit (PRD §7.11.1 default 128MB), and ensures the events table
// exists. Pass an empty memoryLimit to skip the pragma. An empty path
// opens an in-memory database.
//
// A database file is attached with ActiveRowGroupSize rows per row group
// (OpenWith sets another size)
// and made every connection's default catalog, so statements need no
// catalog prefix. The row group size is an ATTACH option, not a
// setting, which is why the file is attached to an in-memory database
// instead of opened directly. Spill files go to path + ".tmp", where
// DuckDB puts them for a database file it opens directly.
//
// Every connection pins the session time zone to UTC. DuckDB defaults it
// to the host's local zone, and that zone is what converts between
// TIMESTAMP and TIMESTAMP WITH TIME ZONE: sealing casts the active
// table's UTC TIMESTAMP column to TIMESTAMPTZ, and queries compare
// sealed TIMESTAMPTZ columns against bound time.Time values. Both must
// read wall-clock values as UTC (PRD §7.2), or times shift by the
// host's offset.
//
// A database file never checkpoints on its own (see
// disabledCheckpointThreshold); the writer calls CheckpointIfDue.
func Open(ctx context.Context, path string, memoryLimit string) (*Connection, error) {
	return OpenWith(ctx, path, OpenOptions{MemoryLimit: memoryLimit})
}

// OpenWith is Open with a row group size and checkpoint threshold
// (#192). The options are kept for reopens.
func OpenWith(ctx context.Context, path string, opts OpenOptions) (*Connection, error) {
	opts = opts.withDefaults()
	db, conn, err := openDB(ctx, path, opts.MemoryLimit, opts.RowGroupSize)
	if err != nil {
		return nil, err
	}
	return &Connection{path: path, db: db, conn: conn, memoryLimit: opts.MemoryLimit, checkpointBytes: opts.CheckpointBytes, opts: opts}, nil
}

func openDB(ctx context.Context, path string, memoryLimit string, rowGroupSize int) (*sql.DB, *sql.Conn, error) {
	// The connector runs this for every new connection; the database,
	// and so the attached file, is shared by all of them. Connections are
	// also opened long after Open returns, so they do not use its ctx.
	var attachOnce sync.Once
	var attachErr error
	connector, err := duckdbdriver.NewConnector("", func(execer driver.ExecerContext) error {
		ctx := context.Background()
		if _, err := execer.ExecContext(ctx, "SET TimeZone='UTC'", nil); err != nil {
			return err
		}
		if path != "" {
			attachOnce.Do(func() {
				if _, attachErr = execer.ExecContext(ctx, "SET temp_directory="+quoteString(path+".tmp"), nil); attachErr != nil {
					return
				}
				if _, attachErr = execer.ExecContext(ctx, "SET checkpoint_threshold="+quoteString(disabledCheckpointThreshold), nil); attachErr != nil {
					return
				}
				_, attachErr = execer.ExecContext(ctx, fmt.Sprintf("ATTACH %s AS %s (ROW_GROUP_SIZE %d)",
					quoteString(path), quoteIdent(attachedName), rowGroupSize), nil)
			})
			if attachErr != nil {
				return attachErr
			}
			if _, err := execer.ExecContext(ctx, "USE "+quoteIdent(attachedName), nil); err != nil {
				return err
			}
		}
		if memoryLimit == "" {
			return nil
		}
		_, err := execer.ExecContext(ctx, fmt.Sprintf("SET memory_limit='%s'", memoryLimit), nil)
		return err
	})
	if err != nil {
		return nil, nil, fmt.Errorf("opening duckdb %s: %w", path, err)
	}
	db := sql.OpenDB(connector)
	// Writes hold one sql.Conn for the lifetime of the segment; allow a
	// small pool so reader queries (counts, sealing exports) can run
	// alongside it without deadlocking on the writer's conn.
	db.SetMaxOpenConns(4)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("pinging duckdb %s: %w", path, err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("acquiring duckdb conn: %w", err)
	}
	if _, err := conn.ExecContext(ctx, SchemaSQL); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, nil, fmt.Errorf("creating events table: %w", err)
	}
	return db, conn, nil
}

// Path returns the database file path.
func (c *Connection) Path() string { return c.path }

// DB exposes the underlying *sql.DB for ad-hoc queries (sealing reads
// row counts, tests issue SELECTs). Do not close it directly — use
// Connection.Close. A reopen replaces it, so fetch it for each use.
func (c *Connection) DB() *sql.DB {
	c.hmu.RLock()
	defer c.hmu.RUnlock()
	return c.db
}

// Conn returns the cached *sql.Conn that writes go through. Useful for
// running statements (e.g. COPY) against the same connection that owns
// the database file. A reopen replaces it, so fetch it for each use.
func (c *Connection) Conn() *sql.Conn {
	c.hmu.RLock()
	defer c.hmu.RUnlock()
	return c.conn
}

// InsertBatch appends events in one transaction, through a DuckDB
// appender made for the batch. It is all or nothing: on success every
// event is committed (in the WAL, so it survives a crash), and on error
// none is, so the caller can retry the whole batch without duplicating
// rows (#165). An error that invalidated the database reopens it first,
// so a retry can succeed.
func (c *Connection) InsertBatch(ctx context.Context, events []ingest.Event) error {
	if len(events) == 0 {
		return nil
	}
	// A writer holding a connection from before the seal started returns
	// here without waiting on the seal's Close, which takes mu.
	if c.frozen.Load() {
		return ErrFrozen
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen.Load() {
		return ErrFrozen
	}
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	if err := c.insertLocked(ctx, events); err != nil {
		return c.recoverLocked(ctx, err)
	}
	return nil
}

func (c *Connection) insertLocked(ctx context.Context, events []ingest.Event) error {
	if _, err := c.conn.ExecContext(ctx, "BEGIN TRANSACTION"); err != nil {
		return fmt.Errorf("beginning transaction: %w", err)
	}
	// A failed statement can end the transaction on its own, so the
	// rollback's error says nothing more than the first one.
	rollback := func(err error) error {
		_, _ = c.conn.ExecContext(context.Background(), "ROLLBACK")
		return err
	}
	appender, err := c.newAppender()
	if err != nil {
		return rollback(err)
	}
	for i := range events {
		ev := &events[i]
		if err := appender.AppendRow(
			ev.Timestamp.UTC(),
			nullableString(ev.Service),
			nullableString(ev.Level),
			nullableString(ev.Message),
			nullableString(ev.Host),
			ev.Source,
			encodeAttributes(ev.Attributes),
			ev.Raw,
		); err != nil {
			// Close flushes what was appended into the open transaction,
			// which the rollback then discards.
			_ = appender.Close()
			return rollback(fmt.Errorf("appending row %d: %w", i, err))
		}
	}
	// A DuckDB appender keeps rows whose flush failed and flushes them
	// again later, so it never outlives its transaction: Close flushes
	// and destroys it, and the rows are either committed below or
	// rolled back with it.
	if err := appender.Close(); err != nil {
		return rollback(fmt.Errorf("flushing appender: %w", err))
	}
	if c.inTx != nil {
		c.inTx()
	}
	if _, err := c.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return rollback(fmt.Errorf("committing: %w", err))
	}
	return nil
}

// CheckpointIfDue checkpoints the database once its WAL has grown past
// the checkpoint threshold (DefaultCheckpointBytes, or what
// SetCheckpointThreshold set), and reports whether it tried. A
// checkpoint that fails invalidates the database; its committed rows are
// still in the WAL, and the database is reopened, which replays it. A
// frozen connection (Freeze) never checkpoints here.
func (c *Connection) CheckpointIfDue(ctx context.Context) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.frozen.Load() || c.path == "" || c.walBytes() < c.checkpointBytes {
		return false, nil
	}
	if err := c.ensureOpenLocked(ctx); err != nil {
		return true, err
	}
	return true, c.checkpointLocked(ctx)
}

func (c *Connection) checkpointLocked(ctx context.Context) error {
	if _, err := c.conn.ExecContext(ctx, "CHECKPOINT"); err != nil {
		return c.recoverLocked(ctx, fmt.Errorf("checkpointing: %w", err))
	}
	return nil
}

// walBytes is the size of the database's WAL file, 0 when it has none.
func (c *Connection) walBytes() int64 {
	st, err := os.Stat(c.path + ".wal")
	if err != nil {
		return 0
	}
	return st.Size()
}

// IsInvalidated reports whether err left the database unusable until it
// is reopened: DuckDB's fatal errors, after which every statement fails
// with "database has been invalidated".
func IsInvalidated(err error) bool {
	if err == nil {
		return false
	}
	var de *duckdbdriver.Error
	if errors.As(err, &de) && de.Type == duckdbdriver.ErrorTypeFatal {
		return true
	}
	return strings.Contains(err.Error(), "database has been invalidated")
}

// recoverLocked reopens the database when err invalidated it and
// returns err, joined with the reopen's error if that failed too.
func (c *Connection) recoverLocked(ctx context.Context, err error) error {
	if c.path == "" || !IsInvalidated(err) {
		return err
	}
	if rerr := c.reopenLocked(ctx); rerr != nil {
		return errors.Join(err, rerr)
	}
	return err
}

// ensureOpenLocked reopens a database whose last reopen failed.
func (c *Connection) ensureOpenLocked(ctx context.Context) error {
	if c.closed {
		return errors.New("connection is closed")
	}
	if !c.broken {
		return nil
	}
	return c.reopenLocked(ctx)
}

// reopenLocked closes the database and opens its file again under the
// memory limit in effect. Opening replays the WAL, so every committed
// row is back. Queries running on the old handle fail, and DB and Conn
// wait for the reopen rather than return a handle that is going away.
// If the file does not open, the closed handles stay in place, so
// callers get errors rather than nil, and the next write tries again.
func (c *Connection) reopenLocked(ctx context.Context) error {
	c.hmu.Lock()
	defer c.hmu.Unlock()
	if c.conn != nil {
		_ = c.conn.Close()
	}
	if c.db != nil {
		_ = c.db.Close()
	}
	db, conn, err := openDB(ctx, c.path, c.memoryLimit, c.opts.withDefaults().RowGroupSize)
	if err != nil {
		c.broken = true
		return fmt.Errorf("reopening %s: %w", c.path, err)
	}
	c.db, c.conn, c.broken = db, conn, false
	return nil
}

func (c *Connection) newAppender() (*duckdbdriver.Appender, error) {
	var appender *duckdbdriver.Appender
	err := c.conn.Raw(func(driverConn any) error {
		dc, ok := driverConn.(driver.Conn)
		if !ok {
			return fmt.Errorf("driver connection does not implement driver.Conn (got %T)", driverConn)
		}
		a, err := duckdbdriver.NewAppenderFromConn(dc, "", "events")
		if err != nil {
			return err
		}
		appender = a
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("opening appender: %w", err)
	}
	return appender, nil
}

// RowCount returns the number of rows currently in the events table.
func (c *Connection) RowCount(ctx context.Context) (int64, error) {
	var n int64
	row := c.Conn().QueryRowContext(ctx, "SELECT count(*) FROM events")
	if err := row.Scan(&n); err != nil {
		return 0, fmt.Errorf("counting events: %w", err)
	}
	return n, nil
}

// TimeRange returns the min/max event timestamps in the segment, or
// (zero, zero, false) when the table is empty.
func (c *Connection) TimeRange(ctx context.Context) (time.Time, time.Time, bool, error) {
	var lo, hi sql.NullTime
	row := c.Conn().QueryRowContext(ctx, "SELECT min(timestamp), max(timestamp) FROM events")
	if err := row.Scan(&lo, &hi); err != nil {
		return time.Time{}, time.Time{}, false, fmt.Errorf("scanning time range: %w", err)
	}
	if !lo.Valid || !hi.Valid {
		return time.Time{}, time.Time{}, false, nil
	}
	return lo.Time.UTC(), hi.Time.UTC(), true, nil
}

// SourceNames returns the distinct source values present in the events
// table (PRD §10.2 segments.source_names).
func (c *Connection) SourceNames(ctx context.Context) ([]string, error) {
	rows, err := c.Conn().QueryContext(ctx, "SELECT DISTINCT source FROM events ORDER BY source")
	if err != nil {
		return nil, fmt.Errorf("listing source names: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s sql.NullString
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		if s.Valid {
			out = append(out, s.String)
		}
	}
	return out, rows.Err()
}

// exportColumns is the column list sealing copies to Parquet. The active
// table keeps timestamp as a UTC TIMESTAMP and attributes as VARCHAR;
// the casts give the Parquet file the PRD §7.2 / §8.5 types instead:
// TIMESTAMP_MICROS with isAdjustedToUTC=true, and the JSON logical type.
// The JSON cast keeps the stored text byte for byte.
const exportColumns = `CAST("timestamp" AS TIMESTAMPTZ) AS "timestamp", service, level, message, host, source, CAST(attributes AS JSON) AS attributes, raw`

// SealRowGroupBytes caps the uncompressed size of one Parquet row group
// written by ExportParquet. The writer holds a whole row group in memory
// before it compresses and writes it, and DuckDB's default (122,880
// rows) is over 100MB of log events, more than the 128MB memory limit
// leaves next to everything else.
const SealRowGroupBytes = "8MB"

// SealMemoryLimit is the memory limit a segment's database is lowered to
// before it seals (#116), when its own limit is higher. A seal runs next
// to the new active segment's database, each with its own limit, and at
// the default 128MB the sealing database used all of it: resident memory
// peaked near 300MB. The export sorts one sealSliceBytes slice at a time
// and spills the rest, so it needs far less: at 64MB a full hour of
// 300-byte events sealed in about the same time as at 128MB (19-21s
// against 19s) with resident memory under 200MB, and at 32MB it ran out
// of memory. Events of 8KB each also run out at 64MB; the segment
// manager then retries under the configured limit.
const SealMemoryLimit = "64MB"

// IsOutOfMemory reports whether err is DuckDB's out-of-memory error.
func IsOutOfMemory(err error) bool {
	var de *duckdbdriver.Error
	return errors.As(err, &de) && de.Type == duckdbdriver.ErrorTypeOutOfMemory
}

// SetMemoryLimit sets the database's memory_limit, for example to
// SealMemoryLimit before sealing. It applies to the whole database.
func (c *Connection) SetMemoryLimit(ctx context.Context, limit string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	if _, err := c.conn.ExecContext(ctx, "SET memory_limit="+quoteString(limit)); err != nil {
		return fmt.Errorf("setting memory_limit %s: %w", limit, err)
	}
	c.memoryLimit = limit
	return nil
}

// MemoryLimit returns the memory_limit last set through Open,
// SetMemoryLimit or ReleaseMemory, "" for DuckDB's default.
func (c *Connection) MemoryLimit() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.memoryLimit
}

// ReleaseMemory checkpoints the database, drops the blocks its buffer
// manager caches and caps its memory_limit at limit, for a segment that
// no longer takes regular writes (#116). The buffer manager keeps blocks
// it has read or written until it needs the room, so a segment that has
// filled its window holds up to its whole limit; lowering the limit to
// next to nothing evicts them (they are on disk after the checkpoint),
// and the new limit applies from then on. Later reads load blocks again.
//
// On a frozen connection it does nothing and returns ErrFrozen: the
// seal sets its own limit, and 1MB would fail its export.
func (c *Connection) ReleaseMemory(ctx context.Context, limit string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen.Load() {
		return ErrFrozen
	}
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	if err := c.checkpointLocked(ctx); err != nil {
		return err
	}
	if _, err := c.conn.ExecContext(ctx, "SET memory_limit='1MB'"); err != nil {
		return fmt.Errorf("evicting cached blocks: %w", err)
	}
	if _, err := c.conn.ExecContext(ctx, "SET memory_limit="+quoteString(limit)); err != nil {
		return fmt.Errorf("setting memory_limit %s: %w", limit, err)
	}
	c.memoryLimit = limit
	return nil
}

// SetCheckpointThreshold sets the WAL size at which CheckpointIfDue
// checkpoints, as a size such as "256MB"; "" restores the threshold the
// connection was opened with (OpenOptions.CheckpointBytes). The segment manager raises it on the active
// segments while another segment seals, so their checkpoints wait until
// the seal's memory is free (#116).
func (c *Connection) SetCheckpointThreshold(_ context.Context, threshold string) error {
	n := c.opts.withDefaults().CheckpointBytes
	if threshold != "" {
		var err error
		if n, err = config.ParseSize(threshold); err != nil {
			return fmt.Errorf("parsing checkpoint threshold %q: %w", threshold, err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("connection is closed")
	}
	c.checkpointBytes = n
	return nil
}

// CheckpointThreshold returns the WAL size, in bytes, at which
// CheckpointIfDue checkpoints.
func (c *Connection) CheckpointThreshold() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.checkpointBytes
}

// ResetMemoryLimit restores DuckDB's default memory_limit, for a
// database opened without one.
func (c *Connection) ResetMemoryLimit(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	if _, err := c.conn.ExecContext(ctx, "RESET memory_limit"); err != nil {
		return fmt.Errorf("resetting memory_limit: %w", err)
	}
	c.memoryLimit = ""
	return nil
}

// Freeze stops the connection taking writes, for a segment that starts
// sealing (#208). It waits for the write, checkpoint or reopen in
// progress, so every row committed before it returns is in the table,
// and from then on InsertBatch returns ErrFrozen, CheckpointIfDue does
// nothing and ReleaseMemory returns ErrFrozen. Reads, SetMemoryLimit,
// ResetMemoryLimit, ExportParquet and Close work as before, and a
// reopen keeps the connection frozen.
//
// The seal's reads (RowCount, TimeRange, SourceNames and ExportParquet)
// run on the cached sql.Conn without mu, the conn InsertBatch runs its
// transactions on. They rely on the freeze for exclusive use of it:
// without it they could run inside an insert's transaction, or have its
// rollback undo the export's statements.
//
// Freeze is idempotent and fails only on a closed connection.
func (c *Connection) Freeze(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("connection is closed")
	}
	c.frozen.Store(true)
	return nil
}

// Frozen reports whether Freeze has run.
func (c *Connection) Frozen() bool { return c.frozen.Load() }

// sealSliceBytes is about how much event text sealing sorts at once.
// Small enough that a slice sorts in memory with room to spare inside
// the 128MB limit, large enough that an hour at 1,000 events a second
// is a few hundred slices rather than thousands.
const sealSliceBytes = 16 << 20

// ExportParquet writes the events table to outPath as Parquet with
// zstd-3 compression, rows in timestamp order. The file is written via
// DuckDB's COPY statement, which guarantees a file readable by the
// DuckDB CLI and pyarrow.
//
// Each promoted field becomes one more column after raw, named after
// the field ("attributes.http.status_code") and holding
// promote.ValueSQL computed from the attributes JSON, so a reader gets
// the same value from the column as from the JSON. The value also
// stays inside attributes.
//
// Sealing a full window has to fit the segment's memory limit (#93), so
// the export runs on one thread in two steps:
//
//  1. Sort the rows into a temporary table one time slice at a time
//     (see sealSlices). Slices are appended in time order, so the table
//     ends up sorted, and each sort only holds one slice. The table
//     spills to the database's temp directory when it outgrows memory.
//  2. Copy the sorted table to Parquet. This step streams: the casts and
//     promoted columns are computed one chunk at a time, and the writer
//     buffers one row group of at most SealRowGroupBytes.
//
// A single COPY that sorted the whole window ran out of memory: the sort
// took most of the limit, leaving too little for wide rows, the
// projection and the writer's row group (DuckDB's default row group is
// over 100MB of log events). With several threads each one also held its
// own sort run and row group. threads and preserve_insertion_order are
// database-wide settings, which is fine because a sealing segment's
// database takes no other work; the connection should be closed
// afterwards. ExportParquet freezes the connection first (Freeze), so
// the table it exports takes no more writes.
func (c *Connection) ExportParquet(ctx context.Context, outPath string, promoted ...promote.Field) error {
	if err := c.Freeze(ctx); err != nil {
		return fmt.Errorf("copying to parquet %s: %w", outPath, err)
	}
	conn := c.Conn()
	fail := func(err error) error { return fmt.Errorf("copying to parquet %s: %w", outPath, err) }
	// tr times the steps below in soaksample builds (#129) and does
	// nothing otherwise.
	tr := newSealTrace(ctx, conn, c.path)
	defer tr.done()
	exec := func(stmt string, args ...any) error {
		_, err := conn.ExecContext(ctx, stmt, args...)
		tr.statement()
		return err
	}
	if err := exec("SET threads=1"); err != nil {
		return fail(err)
	}
	tr.step("slices")
	bounds, rows, err := c.sealSlices(ctx)
	if err != nil {
		return fail(err)
	}
	tr.step("sort")
	if err := exec("CREATE OR REPLACE TEMP TABLE sealing AS FROM events LIMIT 0"); err != nil {
		return fail(err)
	}
	// preserve_insertion_order is still on, so each INSERT appends its
	// slice in ORDER BY order.
	for i := 0; i <= len(bounds); i++ {
		where, args := sliceFilter(bounds, i)
		if err := exec(`INSERT INTO sealing SELECT * FROM events`+where+` ORDER BY "timestamp"`, args...); err != nil {
			return fail(err)
		}
	}
	tr.step("check")
	var sorted int64
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM sealing").Scan(&sorted); err != nil {
		return fail(err)
	}
	if sorted != rows {
		return fail(fmt.Errorf("sorted %d of %d rows", sorted, rows))
	}

	cols := exportColumns
	for _, f := range promoted {
		cols += ", " + promote.ValueSQL(f) + " AS " + quoteIdent(f.Name)
	}
	// The writer only honors ROW_GROUP_SIZE_BYTES without insertion
	// order; with one thread the scan still reads the table in order.
	if err := exec("SET preserve_insertion_order=false"); err != nil {
		return fail(err)
	}
	tr.step("copy")
	if err := exec(fmt.Sprintf(
		`COPY (SELECT %s FROM sealing) TO %s (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '%s')`,
		cols, quoteString(outPath), SealRowGroupBytes,
	)); err != nil {
		return fail(err)
	}
	tr.step("drop")
	if err := exec("DROP TABLE sealing"); err != nil {
		return fail(err)
	}
	return nil
}

// sealSlices splits the events table into time slices of about
// sealSliceBytes of event text each and returns the boundaries between
// them, ascending and distinct, with the table's row count. The
// boundaries are approximate quantiles of the timestamps, so a burst
// gets narrower slices; slice sizes only need to be roughly right. No
// boundaries means one slice.
func (c *Connection) sealSlices(ctx context.Context) ([]time.Time, int64, error) {
	var rows int64
	var size sql.NullInt64
	err := c.Conn().QueryRowContext(ctx,
		`SELECT count(*), sum(coalesce(strlen(raw), 0) + coalesce(strlen(attributes), 0) + coalesce(strlen(message), 0)) FROM events`,
	).Scan(&rows, &size)
	if err != nil {
		return nil, 0, fmt.Errorf("sizing slices: %w", err)
	}
	n := int(size.Int64/sealSliceBytes) + 1
	if n < 2 {
		return nil, rows, nil
	}
	qs := make([]string, n-1)
	for i := range qs {
		qs[i] = fmt.Sprintf("%g", float64(i+1)/float64(n))
	}
	var list duckdbdriver.Composite[[]time.Time]
	err = c.Conn().QueryRowContext(ctx,
		`SELECT approx_quantile("timestamp", [`+strings.Join(qs, ", ")+`]) FROM events`,
	).Scan(&list)
	if err != nil {
		return nil, 0, fmt.Errorf("finding slice boundaries: %w", err)
	}
	var bounds []time.Time
	for _, t := range list.Get() {
		if len(bounds) == 0 || t.After(bounds[len(bounds)-1]) {
			bounds = append(bounds, t)
		}
	}
	return bounds, rows, nil
}

// sliceFilter is the WHERE clause for slice i of the slices bounds
// splits the table into: the first slice is everything before bounds[0]
// (late events included), the last everything from the last bound on.
func sliceFilter(bounds []time.Time, i int) (string, []any) {
	switch {
	case len(bounds) == 0:
		return "", nil
	case i == 0:
		return ` WHERE "timestamp" < ?`, []any{bounds[0]}
	case i == len(bounds):
		return ` WHERE "timestamp" >= ?`, []any{bounds[i-1]}
	}
	return ` WHERE "timestamp" >= ? AND "timestamp" < ?`, []any{bounds[i-1], bounds[i]}
}

// Close releases the cached connection and database handle. DuckDB
// checkpoints the file as it closes; when that fails, the rows stay in
// the WAL and the next Open replays them.
func (c *Connection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.hmu.Lock()
	defer c.hmu.Unlock()
	var firstErr error
	if c.conn != nil {
		if err := c.conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing duckdb conn: %w", err)
		}
		c.conn = nil
	}
	if c.db != nil {
		if err := c.db.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing duckdb db: %w", err)
		}
		c.db = nil
	}
	return firstErr
}

// encodeAttributes is the attributes column's JSON. Attributes that do
// not encode (a NaN parsed from a logfmt value, say) are replaced by an
// object naming the error, so the event is still stored, with its raw
// line intact, instead of failing its whole batch on every retry.
func encodeAttributes(attrs map[string]any) string {
	if len(attrs) == 0 {
		return "{}"
	}
	b, err := json.Marshal(attrs)
	if err != nil {
		b, _ = json.Marshal(map[string]string{"logpond_attributes_error": err.Error()})
	}
	return string(b)
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func quoteString(s string) string {
	// Single-quote literal with embedded single-quotes doubled.
	out := make([]byte, 0, len(s)+2)
	out = append(out, '\'')
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			out = append(out, '\'')
		}
		out = append(out, s[i])
	}
	out = append(out, '\'')
	return string(out)
}

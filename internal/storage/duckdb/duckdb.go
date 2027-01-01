// Package duckdb wraps the embedded DuckDB engine that backs Logpond's
// active segments. Each open segment file is one *Connection; once a
// segment seals (PRD §7.2) the file is exported to Parquet and the
// connection is closed.
package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	duckdbdriver "github.com/duckdb/duckdb-go/v2"
)

// SchemaSQL creates the events table that matches PRD §7.2's row schema,
// version 2 (#143): an event's line is stored as message and rest, with
// message_at the byte offset in rest where the message goes back (NULL
// for a row whose rest is the whole line) and line_bytes the line's
// length for a split row. body_offset, body_length and body_cuts are
// for events stored outside the table and are NULL in every row.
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
    rest VARCHAR,
    message_at INTEGER,
    line_bytes INTEGER,
    body_offset BIGINT,
    body_length INTEGER,
    body_cuts VARCHAR[]
)`

// LegacySchemaSQL is the events table of a database file created before
// #143, which stores an event's whole line in raw. Such a file is never
// altered: it is read through a projection (legacyProjection) and
// written with its own eight columns until its segment seals. Logpond
// creates no such table; tests and fixtures do.
const LegacySchemaSQL = `CREATE TABLE IF NOT EXISTS events (
    timestamp TIMESTAMP NOT NULL,
    service VARCHAR,
    level VARCHAR,
    message VARCHAR,
    host VARCHAR,
    source VARCHAR NOT NULL,
    attributes VARCHAR,
    raw VARCHAR
)`

// legacyProjection selects a legacy table's rows as version 2 rows:
// each is a whole-line row, its line in rest.
const legacyProjection = `"timestamp", service, level, message, host, source, attributes, raw AS rest, ` +
	`CAST(NULL AS INTEGER) AS message_at, CAST(NULL AS INTEGER) AS line_bytes, CAST(NULL AS BIGINT) AS body_offset, ` +
	`CAST(NULL AS INTEGER) AS body_length, CAST(NULL AS VARCHAR[]) AS body_cuts`

// projection is the select list that reads a file's events table as
// version 2 rows.
func projection(legacy bool) string {
	if legacy {
		return legacyProjection
	}
	return "*"
}

// Connection owns an active segment's DuckDB database and a cached
// sql.Conn that writes go through. A write that leaves the database
// invalidated (DuckDB's fatal errors, such as a failed checkpoint)
// reopens it, which replays its WALs, so the Connection stays usable
// (#165).
//
// A file-backed Connection holds two database files, A at path and B at
// path + ".b", attached to one DuckDB instance as catalogs "a" and "b"
// (#204). Writes go to one of them while the other is checkpointed in
// the background (see checkpointer.go), because a checkpoint blocks
// every write to its own file. The view memory.main.events is the union
// of both files' events tables, so reads name "events" as before. An
// in-memory Connection (an empty path) has one plain events table and
// no checkpointer.
type Connection struct {
	path string

	// legacy says which of the two files has the events table of before
	// #143 (LegacySchemaSQL). It is read from the files at open and is
	// the same at every reopen, since a file's table never changes. A
	// reopen stores it again while readers load it (LegacyFiles), so it
	// is atomic: bit f is file f.
	legacy atomic.Uint32

	hmu      sync.RWMutex // guards db, conn and ckptConn, which a reopen replaces
	db       *sql.DB
	conn     *sql.Conn
	ckptConn *sql.Conn // the checkpointer's own connection; nil in memory

	mu     sync.Mutex // serializes writes, operation starts and reopens
	closed bool
	broken bool // db and conn are closed: a reopen is under way or failed
	// reopenErr is the error of the last attach that failed, nil once
	// one succeeds (#233). With broken and no reopen in progress, it is
	// why the connection cannot be read.
	reopenErr error
	// unreadable is what ReopenState answers, nil for a connection that
	// can be read: closed, broken, reopenErr and ck.stopping as they were
	// last changed (noteStateLocked).
	unreadable atomic.Pointer[unreadable]
	// set holds the memory_limit and threads in effect, which the
	// connector applies on every new connection and a reopen keeps
	// (#217).
	set             *settings
	checkpointBytes int64 // WAL size at which a file is checkpointed
	// opts are the options the file was opened with. A reopen attaches
	// it with the same row group size (#192).
	opts OpenOptions

	// frozen is set by Freeze under mu (#208); see Freeze. Writers check
	// it before taking mu and again under it. A reopen keeps it.
	frozen atomic.Bool
	// frozenHold is set while Freeze holds the read gate (#209), under
	// mu: the gate is held once however often Freeze runs, and released
	// once, by Thaw or Close. Reads check it first and are refused with
	// ErrFrozenRead, before any wait for a reopen.
	frozenHold atomic.Bool
	// scope is the context every read statement also runs under; Freeze
	// cancels it, which interrupts the statements running on the
	// instance, and Thaw installs a fresh one (#209).
	scope atomic.Pointer[readScope]
	// inTx, when set by a test, runs inside InsertBatch's transaction
	// just before it commits.
	inTx func()
	// commitReply, when set by a test, gets COMMIT's error and returns
	// the one InsertBatch sees.
	commitReply func(error) error
	// testCheckpoint, when set by a test, holds seams inside a
	// background checkpoint (checkpointTestHooks).
	testCheckpoint atomic.Pointer[checkpointTestHooks]
	// testWaitReopen, when set by a test, runs as Query starts to wait
	// for a reopen in progress.
	testWaitReopen atomic.Pointer[func()]
	// readRetries counts the reads Query discarded and ran again.
	readRetries atomic.Int64
	// loopTurns counts the checkpointer loop's turns, for tests that
	// check it does not spin (#144).
	loopTurns atomic.Int64
	// rt is what Query needs to know about background checkpoints. It
	// has its own lock, so a read never needs mu.
	rt readTrack
	// held is the reads Query returned that may still hold a connection,
	// so a reopen that waits long for them can name them.
	held heldReads
	// reads keeps statements off the instance while a memory release
	// evicts its cache under a 1MB limit (#297).
	reads readGate
	// commits keeps commits and reads apart (#449).
	commits commitGate

	ck checkpointState // guarded by mu; see checkpointer.go

	// rows is how many events each file holds, -1 when that could not be
	// counted; guarded by mu. An attach counts them and a store adds its
	// own, so a store whose COMMIT failed can tell after the reopen
	// whether it is there (insertFile). Nothing else writes to the files.
	rows [2]int64

	// spillCap is the max_temp_directory_size set on the instance, in
	// bytes, 0 for none; guarded by mu. ExportParquet holds its parts to
	// it (#162), since DuckDB does not count files written by COPY. A
	// reopen starts the new instance without the cap, so detachLocked
	// clears it.
	spillCap int64
	// closeDry makes Close write nothing to the files; guarded by mu
	// (DisableCheckpointOnShutdown).
	closeDry bool
	// memoryFailedAt is the highest memory limit a checkpoint ran out at
	// since the last one that succeeded, 0 for none: a reopen folds the
	// files with more, or not at all (#443).
	memoryFailedAt atomic.Int64
	// privateTemp is PrivateOptions.TempDir for a private instance, ""
	// otherwise; guarded by mu. ExportParquet puts its parts there.
	privateTemp string
}

// OpenOptions configures OpenWith. Zero values mean the package
// defaults, today's constants.
type OpenOptions struct {
	// MemoryLimit is DuckDB's memory_limit; "" leaves DuckDB's default.
	MemoryLimit string
	// EventSize is the expected event size in bytes and MaxThreads the
	// most threads the host allows (limits.MaxThreads). With both set and
	// a MemoryLimit, the instance runs as many threads as the limit holds
	// reader threads (limits.ReaderThreads), re-derived whenever the limit
	// changes (#217); otherwise DuckDB picks its own thread count.
	EventSize  int64
	MaxThreads int
	// RowGroupSize is the ROW_GROUP_SIZE a database file is attached
	// with; 0 means ActiveRowGroupSize. DuckDB requires a multiple of
	// 2,048.
	RowGroupSize int
	// CheckpointBytes is the WAL size at which CheckpointIfDue
	// checkpoints, and the value SetCheckpointThreshold("") restores;
	// 0 means DefaultCheckpointBytes.
	CheckpointBytes int64
	// RaiseReplay, when set, grants more memory than MemoryLimit for one
	// replay of the files' WALs that needs it (#443). Nil never raises.
	RaiseReplay RaiseReplay
	// MemoryFailedAt is a memory limit a checkpoint of the files is known
	// to have run out at, 0 for none.
	MemoryFailedAt int64
	// LazyFunctions leaves this package's SQL functions (MaskFunction)
	// off an in-memory instance until Functions is called. A request's
	// sealed reads open an instance each, and few of them filter on raw.
	LazyFunctions bool
	// Observer, when set, is told about each background checkpoint,
	// each write that waited for one and each write past the WAL cap.
	Observer CheckpointObserver
	// BeforeCheckpoint, when set, runs just before each checkpoint of a
	// database file, with the file's catalog name. Tests use it to hold
	// a checkpoint open.
	BeforeCheckpoint func(file string)
	// OnAttach, when set, runs each time the files are attached, on
	// open and on every reopen. Tests use it to check that no
	// checkpoint of the previous instance is still running.
	OnAttach func()
	// BeforeAttach, when set, runs before each reopen opens the files
	// again; an error fails that attach as a failed open would. Tests
	// use it to fail a reopen (#233).
	BeforeAttach func() error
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

// ErrFrozenRead is returned by reads of a connection whose segment has
// started sealing (#209): from the freeze on, the seal's instance runs
// no query. A read arriving then is refused at once, and one running at
// the freeze is interrupted and answers it too, unless its own context
// ended first. The segment manager reads the segment through its
// read-only reader instead (OpenReader); callers outside it never see
// this error.
var ErrFrozenRead = errors.New("segment is sealing: read it through its reader")

// queryReturnedHook, when set by a test, runs in queryGated between the
// statement returning and the end of its freeze watch.
var queryReturnedHook func()

// readScope is a connection's read context (#209).
type readScope struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func newReadScope() *readScope {
	ctx, cancel := context.WithCancel(context.Background())
	return &readScope{ctx: ctx, cancel: cancel}
}

// stmtContext is ctx, also ended when the connection's read scope is
// cancelled by a freeze. stop unregisters the scope's watch and reports
// whether the scope had already ended the statement; the returned
// cancel ends ctx and must be called once nothing reads with it, which
// for returned rows is once they are closed. watched is the scope's
// context the statement watches, for frozenReadErr.
func (c *Connection) stmtContext(ctx context.Context) (sctx context.Context, cancel context.CancelFunc, stop func() bool, watched context.Context) {
	sctx, cancel = context.WithCancel(ctx)
	sc := c.scope.Load()
	if sc == nil {
		return sctx, cancel, func() bool { return true }, nil
	}
	unwatch := context.AfterFunc(sc.ctx, cancel)
	return sctx, cancel, unwatch, sc.ctx
}

// frozenReadErr is err, or ErrFrozenRead when the scope the statement
// watched (stmtContext) has ended, which only a freeze does, while the
// caller's own context is still live. It does not look at the current
// scope or frozenHold, so a Thaw landing between the interrupt and here
// still answers ErrFrozenRead, and the read is routed again.
func frozenReadErr(ctx, watched context.Context, err error) error {
	if err == nil || ctx.Err() != nil {
		return err
	}
	if errors.Is(err, ErrFrozenRead) {
		return err
	}
	if watched != nil && watched.Err() != nil {
		return ErrFrozenRead
	}
	return err
}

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

// CatalogA and CatalogB are the catalog names a file-backed Connection
// attaches its two database files under (#204): A, the file at path,
// and B, the file at path + ".b". Statements that write to a file name
// its catalog (INSERT INTO a.events); reads use the events view.
const (
	CatalogA = "a"
	CatalogB = "b"
)

var catalogs = [2]string{CatalogA, CatalogB}

// FilePaths returns the paths of an active segment's database files and
// their WALs: A, A's WAL, B and B's WAL, in that order. The spill folder,
// path + ".tmp", is not included. Neither are DuckDB's .wal.checkpoint and
// .wal.recovery: they come only from a commit to a file that is being
// checkpointed, which Logpond never makes (#449,
// TestCheckpoint_NoSecondWAL).
func FilePaths(path string) []string {
	return []string{path, path + ".wal", path + ".b", path + ".b.wal"}
}

// dbFile is the path of database file f (0 is A, 1 is B).
func dbFile(path string, f int) string {
	if f == 0 {
		return path
	}
	return path + ".b"
}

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
	set := newSettings(opts)
	h, failed, err := openFiles(ctx, path, set, opts, opts.MemoryFailedAt)
	if err != nil {
		return nil, err
	}
	c := &Connection{path: path, db: h.db, conn: h.conn, ckptConn: h.ckptConn, set: set, checkpointBytes: opts.CheckpointBytes, opts: opts, rows: h.rows}
	c.setLegacy(h.legacy)
	c.scope.Store(newReadScope())
	c.memoryFailedAt.Store(failed)
	if path != "" {
		if opts.OnAttach != nil {
			opts.OnAttach()
		}
		c.startCheckpointer()
	}
	return c, nil
}

// handles are what openDB opens.
type handles struct {
	db       *sql.DB
	conn     *sql.Conn
	ckptConn *sql.Conn
	legacy   [2]bool
	rows     [2]int64 // see Connection.rows
}

// schemaFor is SchemaSQL creating the events table in catalog cat.
func schemaFor(cat string) string {
	return strings.Replace(SchemaSQL, "CREATE TABLE IF NOT EXISTS events", "CREATE TABLE IF NOT EXISTS "+quoteIdent(cat)+".main.events", 1)
}

// eventsViewSQL makes events the union of both files' tables, each read
// as version 2 rows.
func eventsViewSQL(legacy [2]bool) string {
	return fmt.Sprintf(`CREATE OR REPLACE VIEW memory.main.events AS SELECT %s FROM %s.main.events UNION ALL SELECT %s FROM %s.main.events`,
		projection(legacy[0]), quoteIdent(CatalogA), projection(legacy[1]), quoteIdent(CatalogB))
}

// KeyedEventsView is a view of an active segment's events with two more
// columns, KeyFileColumn and KeyRowColumn, which tell every row apart:
// the file it is in and its rowid there. Rows are only ever appended to
// an active segment, so a row keeps its key while the segment is open.
// Export pages through it in a total order (#204).
const (
	KeyedEventsView = "events_keyed"
	KeyFileColumn   = "lp_file"
	KeyRowColumn    = "lp_row"
)

func keyedEventsViewSQL(legacy [2]bool) string {
	return fmt.Sprintf(`CREATE OR REPLACE VIEW memory.main.%s AS SELECT %s, 0 AS %s, rowid AS %s FROM %s.main.events UNION ALL SELECT %s, 1, rowid FROM %s.main.events`,
		KeyedEventsView, projection(legacy[0]), KeyFileColumn, KeyRowColumn, quoteIdent(CatalogA), projection(legacy[1]), quoteIdent(CatalogB))
}

// FileEventsView is the view of the rows of one of an active segment's
// files (0 is A, 1 is B) as version 2 rows, with the row's rowid in
// KeyRowColumn. A read of rows by their keys names it, so it needs not
// know whether the file is from before #143.
func FileEventsView(f int) string {
	if f == 0 {
		return "events_a"
	}
	return "events_b"
}

func fileEventsViewSQL(f int, legacy bool) string {
	return fmt.Sprintf(`CREATE OR REPLACE VIEW memory.main.%s AS SELECT %s, rowid AS %s FROM %s.main.events`,
		FileEventsView(f), projection(legacy), KeyRowColumn, quoteIdent(catalogs[f]))
}

// viewsSQL is the statements that create every view over the two
// files.
func viewsSQL(legacy [2]bool) []string {
	return []string{eventsViewSQL(legacy), keyedEventsViewSQL(legacy), fileEventsViewSQL(0, legacy[0]), fileEventsViewSQL(1, legacy[1])}
}

// legacyTableSQL counts the raw column of catalog cat's events table: 1
// for a table from before #143, 0 for today's.
func legacyTableSQL(cat string) string {
	return fmt.Sprintf(`SELECT count(*) FROM duckdb_columns() WHERE database_name = %s AND schema_name = 'main' AND table_name = 'events' AND column_name = 'raw'`,
		quoteString(cat))
}

// maxConns is the most connections a file-backed database's pool opens;
// an in-memory database's opens one fewer, having no checkpointer.
const maxConns = 5

// instanceDSN opens every instance in memory with DuckDB's external file
// cache off (#356). The cache keeps an aged file's footer under
// memory_limit, and on an instance without parquet_metadata_cache a
// read after parquet_kv_metadata or a grouped parquet_metadata of the
// same file needs about twice the footer (#355). Logpond reads only
// local files through DuckDB, so the cache held nothing but footers
// the page cache already has. The driver rejects an unknown option, so
// a renamed setting fails every open.
//
// New files are written in the storage format of DuckDB 1.3 (#453). An
// older DuckDB can't open 2.0's own format, so there would be no way back
// to an earlier Logpond with the open hours it left. In the format of
// DuckDB 1.0, which 1.x wrote by default, a checkpoint tries dictionary
// and FSST compression, and 2.0 counts the strings it collects for that
// against memory_limit: 104MB for 4KB events, where 1.5.6 counted 22MB.
// Since 1.3 one method replaces both and needs far less. A file that an
// earlier Logpond left keeps its format, so newConnector turns the
// two off, and the rest of its hour is stored uncompressed.
//
// The format of 1.3 also allows ZSTD, which DuckDB considers for a text
// column whose values average 4,096 bytes or more, and picks for larger
// ones: not yet at 8KB, but at 16KB. It packs 2,048 values as one stream,
// and a read of one unpacks all before it: with 32KB events a seal took
// four times as long, and opening ten single events of the open hour, one
// after the other, 2.1s. newConnector turns it off as well. Sealed
// Parquet files are still written with zstd, which the setting does not
// reach.
//
// async_threads are the threads 2.0 starts beside the ones of the threads
// setting, four for each CPU in every instance, to read and write in the
// background (#453). Logpond has an instance for each open hour and each
// request, plans memory by its threads, and checkpoints on one of them.
// With none DuckDB does the work on the statement's threads, as before
// 2.0. The files of a read are then also opened one after the other, not
// ahead of it, which held the footers of several at once.
const instanceDSN = "?enable_external_file_cache=false&storage_compatibility_version=v1.3.0&async_threads=0"

func openDB(ctx context.Context, path string, set *settings, rowGroupSize int) (handles, error) {
	if path != "" {
		if err := checkReplaySpace(path, set.Limit()); err != nil {
			return handles{}, err
		}
	}
	// The connector runs this for every new connection; the database,
	// and so the attached file, is shared by all of them. Connections are
	// also opened long after Open returns, so they do not use its ctx.
	var attachOnce sync.Once
	var attachErr error
	connector, err := newConnector(func(execer driver.ExecerContext) error {
		ctx := context.Background()
		exec := func(ctx context.Context, stmt string) error {
			_, err := execer.ExecContext(ctx, stmt, nil)
			return err
		}
		if _, err := execer.ExecContext(ctx, "SET TimeZone='UTC'", nil); err != nil {
			return err
		}
		attached := false
		if path != "" {
			attachOnce.Do(func() {
				attached = true
				// The memory limit and threads must be in effect before
				// the ATTACH, which replays the files' WALs: a replay
				// under DuckDB's default limit (80% of RAM) took
				// gigabytes for a full hour left in the WAL (#236).
				// Under the limit it spills to temp_directory instead.
				// set.mu is not held across the ATTACH.
				if attachErr = set.applyNew(ctx, exec); attachErr != nil {
					return
				}
				if _, attachErr = execer.ExecContext(ctx, "SET temp_directory="+quoteString(path+".tmp"), nil); attachErr != nil {
					return
				}
				if _, attachErr = execer.ExecContext(ctx, "SET checkpoint_threshold="+quoteString(disabledCheckpointThreshold), nil); attachErr != nil {
					return
				}
				// Only Close folds the WALs as it closes the instance. A
				// reopen after a failed commit must not: the fold would
				// write what the commit left in memory to the file (#449).
				if _, attachErr = execer.ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown", nil); attachErr != nil {
					return
				}
				if attachErr = beforeReplayTest(exec); attachErr != nil {
					return
				}
				for f, cat := range catalogs {
					if _, attachErr = execer.ExecContext(ctx, fmt.Sprintf("ATTACH %s AS %s (ROW_GROUP_SIZE %d)",
						quoteString(dbFile(path, f)), quoteIdent(cat), rowGroupSize), nil); attachErr != nil {
						return
					}
					afterReplayTest(execer)
				}
			})
			if attachErr != nil {
				return attachErr
			}
			// The events view lives in the in-memory catalog, which is
			// every connection's default.
			if _, err := execer.ExecContext(ctx, "USE memory", nil); err != nil {
				return err
			}
		}
		// The settings in effect, not the ones the database was opened
		// with: a limit lowered since must hold on new connections too.
		set.mu.Lock()
		defer set.mu.Unlock()
		set.connectorRuns.Add(1)
		if attached {
			// The instance is no longer at DuckDB's defaults, so set or
			// reset both values: one stored while the ATTACH ran may be
			// a default again.
			return set.applyLocked(ctx, exec)
		}
		return set.applyNewLocked(ctx, exec)
	})
	if err != nil {
		return handles{}, fmt.Errorf("opening duckdb %s: %w", path, err)
	}
	db := sql.OpenDB(connector)
	// Writes hold one sql.Conn for the lifetime of the segment, and a
	// file-backed segment's checkpointer holds another (#204); the rest
	// of the pool, three connections either way, is for reader queries
	// (counts, searches, sealing exports), so they never wait on the
	// writer's conn and never starve a checkpoint of one.
	// Idle connections are kept up to the same number, so readers rarely
	// open new ones.
	if path != "" {
		db.SetMaxOpenConns(maxConns)
		db.SetMaxIdleConns(maxConns)
	} else {
		db.SetMaxOpenConns(maxConns - 1)
		db.SetMaxIdleConns(maxConns - 1)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return handles{}, fmt.Errorf("pinging duckdb %s: %w", path, err)
	}
	if path != "" || !set.lazyFunctions {
		// A database file is an open segment's: its statements have no
		// grant, so their large line buffers are held to the memory
		// limit it was opened with (lineBudget).
		var lines *lineBudget
		if path != "" {
			lines = set.lines
		}
		if err := registerFunctions(ctx, db, 0, lines); err != nil {
			_ = db.Close()
			return handles{}, fmt.Errorf("opening duckdb %s: %w", path, err)
		}
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return handles{}, fmt.Errorf("acquiring duckdb conn: %w", err)
	}
	h := handles{db: db, conn: conn}
	fail := func(err error) (handles, error) {
		if h.ckptConn != nil {
			_ = h.ckptConn.Close()
		}
		_ = conn.Close()
		_ = db.Close()
		return handles{}, err
	}
	if path == "" {
		if _, err := conn.ExecContext(ctx, SchemaSQL); err != nil {
			return fail(fmt.Errorf("creating events table: %w", err))
		}
		return h, nil
	}
	for f, cat := range catalogs {
		// A file from before #143 keeps the table it has: the statement
		// creates one only in a new file.
		if _, err := conn.ExecContext(ctx, schemaFor(cat)); err != nil {
			return fail(fmt.Errorf("creating events table in %s: %w", cat, err))
		}
		var raw int
		if err := conn.QueryRowContext(ctx, legacyTableSQL(cat)).Scan(&raw); err != nil {
			return fail(fmt.Errorf("reading the events table of %s: %w", cat, err))
		}
		h.legacy[f] = raw > 0
		// Without a count the files are as good as before.
		if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM "+quoteIdent(cat)+".main.events").Scan(&h.rows[f]); err != nil {
			h.rows[f] = -1
		}
	}
	for _, stmt := range viewsSQL(h.legacy) {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fail(fmt.Errorf("creating the events views: %w", err))
		}
	}
	if h.ckptConn, err = db.Conn(ctx); err != nil {
		return fail(fmt.Errorf("acquiring checkpoint conn: %w", err))
	}
	return h, nil
}

// Path returns the database file path.
func (c *Connection) Path() string { return c.path }

// Query runs a read on the reader pool. DuckDB computes the whole
// result before QueryContext returns, so on a file-backed connection
// Query then checks the background checkpoints the read ran beside: a
// read beside a checkpoint that fails fatally can come back short with
// no error, missing the rows of the file being checkpointed (#204). It
// waits for such a checkpoint to end and, if it failed, discards the
// result and reads again, after the reopen when it invalidated the
// database. A read that fails because the database was invalidated or
// reopened under it is retried the same way.
//
// A retry that waited out a reopen, or ran across one, is not one of
// the read's maxReadAttempts: it counts against maxReopenRetries, and
// the time spent waiting for reopens in progress against maxReopenWait,
// past which the read fails with ErrReopening (#233). A reopen stops a
// statement that runs for more than reopenReadWait. A read that lost a
// try of that length to a reopen is read again once, and fails with
// ErrReopening the second time (#449).
//
// The rows hold a connection to the instance until they are closed, and
// a reopen waits for that before it opens the files again, so close
// them promptly: copy what a slow consumer needs first. While it holds
// them, a caller must never write to this connection or call Query on
// it again: a reopen starting in between would wait for the rows, and
// the write or read would wait for the reopen, forever.
func (c *Connection) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if c.path == "" {
		return c.queryGated(ctx, c.DB(), query, args...)
	}
	var rows *sql.Rows
	var gen uint64
	var started time.Time
	err := c.readRetrying(ctx, func(ctx context.Context, db *sql.DB, g uint64) (func(), error) {
		gen, started = g, time.Now()
		r, err := c.queryGated(ctx, db, query, args...)
		rows = r
		return func() {
			if r != nil {
				_ = r.Close()
			}
			rows = nil
		}, err
	})
	if rows != nil {
		c.held.add(heldRead{rows: rows, query: query, started: started, gen: gen})
	}
	return rows, err
}

// queryGated runs query on a connection of db inside the read gate
// (#297). The connection is taken first and the gate entered only then,
// so a counted read never waits for a connection; the gate is left as
// soon as the statement returns. The rows keep the connection: it goes
// back to the pool once they close, through a Close that waits for
// them. The driver never reports driver.ErrBadConn and has no session
// check, so returning it that way loses nothing; a connection to an
// invalidated instance fails its next statement, which reads again
// after the reopen.
func (c *Connection) queryGated(ctx context.Context, db *sql.DB, query string, args ...any) (*sql.Rows, error) {
	if c.frozenHold.Load() {
		return nil, ErrFrozenRead
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	// The statement also ends when a freeze cancels the read scope
	// (#209). The watch stops once the statement returns: the rows are
	// computed by then, and a later freeze must not close rows a caller
	// is reading. The statement's context is cancelled only once the
	// rows close, since database/sql closes rows whose context ends.
	sctx, cancel, stop, watched := c.stmtContext(ctx)
	leave, err := c.enterRead(sctx, cancel)
	if err != nil {
		stop()
		cancel()
		_ = conn.Close()
		return nil, frozenReadErr(ctx, watched, err)
	}
	if queryAttemptHook != nil {
		queryAttemptHook()
	}
	rows, err := conn.QueryContext(sctx, query, args...)
	if queryReturnedHook != nil {
		queryReturnedHook()
	}
	live := stop()
	if stopped := leave(); (stopped || !live) && err == nil {
		// A freeze or a reopen cancelled the statement as it returned: its
		// rows would end part way through, so they are not handed on.
		_ = rows.Close()
		err = context.Canceled
	}
	if err != nil {
		cancel()
		_ = conn.Close()
		return nil, frozenReadErr(ctx, watched, err)
	}
	go func() {
		_ = conn.Close()
		cancel()
	}()
	return rows, nil
}

// queryAttemptHook, when set, runs inside Query's attempt once it is in
// the read gate, before its statement starts.
var queryAttemptHook func()

// maxReadAttempts bounds how often Query reads again for reasons other
// than a reopen: beside a checkpoint that failed without invalidating
// the database, or after a reopen that failed.
const maxReadAttempts = 4

// maxReopenRetries bounds how often Query reads again after a reopen;
// at the bound it returns errTornRead.
// Failing checkpoints were seen to reopen a segment about once a second
// (12 in 14s at 64MB in CI, #233): checkpoints a seal or a release asks
// for, reopens a write starts and the seal's reopens are not backed
// off. So 16 is roughly 10-20 seconds of reopens.
const maxReopenRetries = 16

// maxReopenWait bounds the time one Query waits, in all, for reopens in
// progress (#233). A variable so tests can shorten it.
var maxReopenWait = 30 * time.Second

// ErrReopening is Query's error when it waited maxReopenWait for reopens
// of the database and one is still in progress.
var ErrReopening = errors.New("the open segment is being reopened; try again")

// isClosedDB reports whether err came from a sql.DB or connection that
// was closed, as a reopen closes the old one.
func isClosedDB(err error) bool {
	return errors.Is(err, sql.ErrConnDone) || errors.Is(err, driver.ErrBadConn) ||
		strings.Contains(err.Error(), "sql: database is closed")
}

// reopening reports whether a reopen is in progress, or the last one
// failed, so the handles are closed.
func (c *Connection) reopening() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && (c.ck.stopping || c.broken)
}

// reopenedSince reports whether a reopen (or a Close) is in progress or
// one has run since generation gen, read under one lock: detachLocked
// moves ck.gen and the read tracker's generation together under mu, so
// a whole reopen between two separate reads cannot be missed (#233).
func (c *Connection) reopenedSince(gen uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && (c.ck.stopping || c.ck.gen != gen)
}

// errTornRead is Query's error when every attempt ran beside a
// checkpoint that failed.
var errTornRead = errors.New("a background checkpoint failed during the read; try again")

// readTrack mirrors, under its own lock, the background operations a
// read can run beside: the id of the last one started, whether it still
// runs and its done channel, the ids of the latest ones that failed,
// and the generation.
type readTrack struct {
	mu      sync.Mutex
	opSeq   uint64
	running bool
	done    chan struct{}
	failed  []uint64
	gen     uint64
}

// maxFailedKept is how many failed operations Query remembers.
const maxFailedKept = 16

func (r *readTrack) opStarted(id uint64, done chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.opSeq, r.running, r.done = id, true, done
}

// opEnded is called before the operation's done channel closes, so a
// read woken by it finds the operation's outcome. A read beside any
// failed checkpoint counts as torn, not only beside one that
// invalidated the database: reading again costs one more read.
func (r *readTrack) opEnded(id uint64, failed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.opSeq == id {
		r.running = false
	}
	if failed {
		r.failed = append(r.failed, id)
		if len(r.failed) > maxFailedKept {
			r.failed = r.failed[len(r.failed)-maxFailedKept:]
		}
	}
}

func (r *readTrack) setGen(gen uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gen = gen
}

// start returns the id of the first operation a read starting now could
// run beside, and the generation.
func (r *readTrack) start() (uint64, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running {
		return r.opSeq, r.gen
	}
	return r.opSeq + 1, r.gen
}

// end waits for an operation the read ran beside to end, and reports
// whether one of those failed, and whether the database was reopened
// since the read started.
func (r *readTrack) end(ctx context.Context, first, gen uint64) (torn, regen bool, err error) {
	r.mu.Lock()
	last := r.opSeq
	for r.running && r.opSeq == last && last >= first {
		ch := r.done
		r.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return false, false, ctx.Err()
		}
		r.mu.Lock()
	}
	defer r.mu.Unlock()
	for _, id := range r.failed {
		if id >= first && id <= last {
			torn = true
		}
	}
	return torn, r.gen != gen, nil
}

// drain waits until none of db's connections is open any more, for a
// database file whose db was closed by a reopen or Close of generation
// gen. database/sql closes a connection in use only when it is
// released, and the DuckDB instance lives until its last connection
// closes, so a reopen that attached the files in a new instance before
// then would have two instances on the same files, which crashes the
// process (SIGBUS) when the old one goes (#204). So the wait has no
// bound, but a reopen stops the statements still running after
// reopenReadWait (stopReads); their reads run again on the new instance
// (readRetrying). It runs outside mu, with stopping set: writers wait for it
// outside the lock, and ingest backs off with 429s rather than losing
// anything. A wait past heldReadWarnAfter is reported once to the
// observer, with the reads still open.
func (c *Connection) drain(db *sql.DB, gen uint64, stopReads bool) {
	if c.path == "" || db == nil {
		return
	}
	start := time.Now()
	warned := false
	poll := time.Millisecond
	for {
		open := openConns(db)
		if open == 0 {
			return
		}
		if stopReads {
			// Each time round: a read that had its connection before the
			// reopen can still enter.
			c.commits.stopReads(time.Since(start) >= reopenReadWait)
		}
		if !warned && time.Since(start) >= heldReadWarnAfter {
			warned = true
			if obs := c.opts.Observer; obs != nil {
				obs.ObserveHeldReads(open, c.held.describe(gen), time.Since(start))
			}
		}
		time.Sleep(poll)
		if poll < 50*time.Millisecond {
			poll *= 2
		}
	}
}

// heldReadWarnAfter is how long a reopen or Close waits for reads on
// the old instance before it reports them. A variable so tests can
// shorten it.
var heldReadWarnAfter = 30 * time.Second

// heldRead is a result Query returned on generation gen, or a count
// CountUnordered is running on a connection it pinned (rows nil, done
// set once that connection is closed).
type heldRead struct {
	rows    *sql.Rows
	done    *atomic.Bool
	query   string
	started time.Time
	gen     uint64
}

// heldReads is the results Query returned that may still be open.
// Closed ones are dropped whenever one is added or the list is read.
type heldReads struct {
	mu    sync.Mutex
	reads []heldRead
}

func (h *heldReads) add(r heldRead) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked()
	h.reads = append(h.reads, r)
}

// pruneLocked drops the results that were closed and the counts that
// ended. Rows.Columns fails only on closed rows, and is safe beside the
// reader's own calls.
func (h *heldReads) pruneLocked() {
	kept := h.reads[:0]
	for _, r := range h.reads {
		if r.rows == nil {
			if !r.done.Load() {
				kept = append(kept, r)
			}
			continue
		}
		if _, err := r.rows.Columns(); err == nil {
			kept = append(kept, r)
		}
	}
	for i := len(kept); i < len(h.reads); i++ {
		h.reads[i] = heldRead{}
	}
	h.reads = kept
}

// describe names the reads of generation gen, or older, still open: the
// statement and how long ago it started.
func (h *heldReads) describe(gen uint64) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked()
	var out []string
	for _, r := range h.reads {
		if r.gen > gen {
			continue
		}
		q := strings.Join(strings.Fields(r.query), " ")
		if len(q) > 120 {
			q = q[:120] + "..."
		}
		out = append(out, fmt.Sprintf("%q started %s ago", q, time.Since(r.started).Round(time.Millisecond)))
	}
	return out
}

// waitReopen waits for a reopen in progress, or pauses briefly after
// one that failed. It reports whether it waited for a reopen. The time
// it waits for reopens comes out of *budget; once that is spent it
// returns ErrReopening.
func (c *Connection) waitReopen(ctx context.Context, budget *time.Duration) (bool, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false, errClosed
	}
	if !c.ck.stopping {
		broken := c.broken
		c.mu.Unlock()
		if !broken {
			return false, nil
		}
		// The last reopen failed; the next write tries again. A short
		// pause gives it the chance before the read does.
		t := time.NewTimer(failedReopenPause)
		defer t.Stop()
		select {
		case <-t.C:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	ch := c.ck.stopDone
	c.mu.Unlock()
	if fn := c.testWaitReopen.Load(); fn != nil {
		(*fn)()
	}
	if *budget <= 0 {
		return true, ErrReopening
	}
	start := time.Now()
	t := time.NewTimer(*budget)
	defer t.Stop()
	select {
	case <-ch:
	case <-c.ck.quit:
		return true, errClosed
	case <-ctx.Done():
		return true, ctx.Err()
	case <-t.C:
		*budget = 0
		return true, ErrReopening
	}
	*budget -= time.Since(start)
	return true, nil
}

// failedReopenPause is how long a read waits before it reads again after
// a reopen that failed.
const failedReopenPause = 100 * time.Millisecond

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
// rows (#165). An error that invalidated the database, and any failed
// COMMIT, reopens it first, so a retry can succeed.
//
// DuckDB can report a failed COMMIT for a batch it stored (#453). On a
// file-backed connection InsertBatch counts the rows after the reopen and
// returns nil when the batch is there. One case is left where an error
// does not mean that nothing is stored: the COMMIT failed and the reopen,
// or its count, failed too. The batch is then retried and may be stored
// twice, since leaving it out could lose it. An in-memory connection
// returns COMMIT's error as it is.
//
// An error from appending the rows or flushing the appender that is not
// known to be transient comes back as an *ingest.PoisonError (#326), so
// the caller can look for the rows that cause it.
//
// On a file-backed connection the batch goes to the file writes are
// routed to, and a checkpoint that becomes due runs in the background
// (#204); see insertFile.
func (c *Connection) InsertBatch(ctx context.Context, events []ingest.Event) error {
	if len(events) == 0 {
		return nil
	}
	// A writer holding a connection from before the seal started returns
	// here without waiting on the seal's Close, which takes mu.
	if c.frozen.Load() {
		return ErrFrozen
	}
	if c.path != "" {
		return c.insertFile(ctx, events)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen.Load() {
		return ErrFrozen
	}
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	return c.insertLocked(ctx, events, "")
}

// insertLocked writes events in one transaction into catalog cat's
// events table, or the default catalog's when cat is "".
func (c *Connection) insertLocked(ctx context.Context, events []ingest.Event, cat string) error {
	if _, err := c.conn.ExecContext(ctx, "BEGIN TRANSACTION"); err != nil {
		// An interrupt (ctx cancelled) can land after the BEGIN took
		// effect and leave the transaction open and aborted, which fails
		// every later BEGIN on the connection (#381).
		_, _ = c.conn.ExecContext(context.Background(), "ROLLBACK")
		return fmt.Errorf("beginning transaction: %w", err)
	}
	// A failed statement can end the transaction on its own, so the
	// rollback's error says nothing more than the first one.
	rollback := func(err error) error {
		_, _ = c.conn.ExecContext(context.Background(), "ROLLBACK")
		return err
	}
	appender, err := c.newAppender(cat)
	if err != nil {
		return rollback(err)
	}
	// A file from before #143 takes its own eight columns, the line
	// whole (#143).
	legacy := c.legacyCatalog(cat)
	for i := range events {
		ev := &events[i]
		var err error
		if legacy {
			err = appendRow(appender,
				ev.Timestamp.UTC(),
				nullableString(ev.Service),
				nullableString(ev.Level),
				nullableString(ev.Message),
				nullableString(ev.Host),
				ev.Source,
				ingest.EncodeAttributes(ev.Attributes),
				ev.RawLine(),
			)
		} else {
			var at, lineBytes any
			if ev.IsSplit() {
				at, lineBytes = ev.MessageAt, int32(ev.LineBytes())
			}
			err = appendRow(appender,
				ev.Timestamp.UTC(),
				nullableString(ev.Service),
				nullableString(ev.Level),
				nullableString(ev.Message),
				nullableString(ev.Host),
				ev.Source,
				ingest.EncodeAttributes(ev.Attributes),
				ev.Rest,
				at,
				lineBytes,
				nil, nil, nil,
			)
		}
		if err != nil {
			// Close flushes what was appended into the open transaction,
			// which the rollback then discards.
			_ = appender.Close()
			return rollback(classifyAppendError(fmt.Errorf("appending row %d: %w", i, err)))
		}
	}
	// A DuckDB appender keeps rows whose flush failed and flushes them
	// again later, so it never outlives its transaction: Close flushes
	// and destroys it, and the rows are either committed below or
	// rolled back with it.
	if err := appender.Close(); err != nil {
		return rollback(classifyAppendError(fmt.Errorf("flushing appender: %w", err)))
	}
	if c.inTx != nil {
		c.inTx()
	}
	// The commit is not cancelled with ctx, which would leave open whether
	// it stored the batch: everything before it stores nothing when
	// cancelled (#166).
	_, err = c.conn.ExecContext(context.WithoutCancel(ctx), "COMMIT")
	if c.commitReply != nil {
		err = c.commitReply(err)
	}
	if err != nil {
		return rollback(&commitError{err})
	}
	c.markStored(events, cat)
	return nil
}

// markStored marks events stored in a file from before #143 as the
// whole-line rows they are there: the live tail mints an event's id from
// how it was stored (PRD §13.32).
func (c *Connection) markStored(events []ingest.Event, cat string) {
	if !c.legacyCatalog(cat) {
		return
	}
	for i := range events {
		events[i] = events[i].WholeLine()
	}
}

// commitError is a failed COMMIT. DuckDB 1.5 can leave part of the batch
// behind, some columns longer than others, when it runs out of memory
// while it appends (#449), so the database is reopened after one, as if
// it had been invalidated. It does not say that the batch is not stored:
// DuckDB 2.0 allocates the statement's result once the transaction is
// committed, and returns an error when there is no memory for it (#453).
type commitError struct{ err error }

func (e *commitError) Error() string { return "committing: " + e.err.Error() }
func (e *commitError) Unwrap() error { return e.err }

func needsReopenAfterWrite(err error) bool {
	var ce *commitError
	return IsInvalidated(err) || errors.As(err, &ce)
}

// legacyCatalog reports whether catalog cat's events table is from
// before #143. The in-memory table ("") never is.
func (c *Connection) legacyCatalog(cat string) bool {
	for f, name := range catalogs {
		if name == cat {
			return c.LegacyFiles()[f]
		}
	}
	return false
}

// LegacyFiles says which of the segment's two files (A, B) has the
// events table of before #143. A reader on the same files takes it
// (ReaderOptions.Legacy).
func (c *Connection) LegacyFiles() [2]bool {
	bits := c.legacy.Load()
	return [2]bool{bits&1 != 0, bits&2 != 0}
}

func (c *Connection) setLegacy(legacy [2]bool) {
	var bits uint32
	for f, old := range legacy {
		if old {
			bits |= 1 << f
		}
	}
	c.legacy.Store(bits)
}

// CheckpointIfDue checkpoints a database file whose WAL has grown past
// the checkpoint threshold (DefaultCheckpointBytes, or what
// SetCheckpointThreshold set), and reports whether it tried. A
// checkpoint that fails invalidates the database; its committed rows are
// still in the WAL, and the database is reopened, which replays it. A
// frozen connection (Freeze) never checkpoints here.
//
// Open segments are checkpointed in the background (#204); this runs a
// due checkpoint now, on the checkpointer, and waits for it. Tests and
// callers that need a checkpoint at a known point use it.
func (c *Connection) CheckpointIfDue(ctx context.Context) (bool, error) {
	if c.path == "" {
		return false, nil
	}
	return c.request(ctx, opRequest{kind: reqCheckpoint})
}

// walBytes is the size of database file f's WAL, 0 when it has none.
func (c *Connection) walBytes(f int) int64 {
	if c.path == "" {
		return 0
	}
	st, err := os.Stat(dbFile(c.path, f) + ".wal")
	if err != nil {
		return 0
	}
	return st.Size()
}

// IsInvalidated reports whether err left the database unusable until it
// is reopened: DuckDB's fatal errors, and the errors for a database whose
// checkpoint failed. DuckDB 1.5 invalidates only that attached database,
// and what it says of it afterwards names it (#449).
func IsInvalidated(err error) bool {
	if err == nil {
		return false
	}
	var de *duckdbdriver.Error
	if errors.As(err, &de) && de.Type == duckdbdriver.ErrorTypeFatal {
		return true
	}
	return invalidatedText.MatchString(err.Error())
}

var invalidatedText = regexp.MustCompile(`database has been invalidated|Database "[^"]*" has been invalidated because checkpointing failed`)

// errClosed is what a closed connection returns.
var errClosed = errors.New("connection is closed")

// errReopening is what ensureOpenLocked returns while a reopen waits
// for the old instance to go; callers wait for stopping first.
var errReopening = errors.New("the database is being reopened")

// ensureOpenLocked opens the files again for a database whose last
// reopen failed. Its old instance is gone by then (a reopen drains it
// before it attaches), so the open can run under mu; while a reopen is
// still draining it, it never opens a second one.
func (c *Connection) ensureOpenLocked(ctx context.Context) error {
	if c.closed {
		return errClosed
	}
	if !c.broken {
		return nil
	}
	if c.ck.stopping {
		return errReopening
	}
	if needsReopen(c.reopenErr) {
		return c.reopenErr
	}
	return c.attachLocked(ctx)
}

// lockSettled takes mu once no reopen is in progress, waiting for one
// outside mu. On success it returns with mu held.
func (c *Connection) lockSettled(ctx context.Context) error {
	for {
		c.mu.Lock()
		if c.closed || !c.ck.stopping {
			return nil
		}
		ch := c.ck.stopDone
		c.mu.Unlock()
		if err := c.waitStop(ctx, ch); err != nil {
			return err
		}
	}
}

// reopenLocked closes the database and opens its files again, all under
// mu. Only an in-memory connection's tests use it; a database file is
// reopened by finishReopen, which waits for the old instance outside mu.
func (c *Connection) reopenLocked(ctx context.Context) error {
	old, gen := c.detachLocked()
	c.drain(old, gen, false)
	return c.attachLocked(ctx)
}

// detachLocked closes the handles and starts a new generation, leaving
// the connection broken until attachLocked opens the files again. The
// closed handles stay in place, so callers get errors rather than nil;
// Query reads again once the reopen ends. It returns the closed db, for
// drain, and the generation it served.
//
// The caller holds mu, and no background operation is running: a reopen
// waits for one first (#204), since closing the sql.DB does not wait for
// a statement in progress on another connection.
func (c *Connection) detachLocked() (*sql.DB, uint64) {
	c.hmu.Lock()
	defer c.hmu.Unlock()
	if c.ckptConn != nil {
		_ = c.ckptConn.Close()
	}
	if c.conn != nil {
		_ = c.conn.Close()
	}
	if c.db != nil {
		_ = c.db.Close()
	}
	gen := c.ck.gen
	c.ck.gen++
	c.rt.setGen(c.ck.gen)
	c.broken = true
	c.noteStateLocked()
	c.spillCap = 0
	return c.db, gen
}

// attachLocked opens the files under the memory limit in effect, once
// the old instance is gone. Opening replays the WALs, so every committed
// row is back. If the files do not open, the connection stays broken
// and the next write tries again.
func (c *Connection) attachLocked(ctx context.Context) error {
	var h handles
	var err error
	if c.opts.BeforeAttach != nil {
		err = c.opts.BeforeAttach()
	}
	if err == nil {
		var failed int64
		h, failed, err = openFiles(ctx, c.path, c.set, c.opts.withDefaults(), c.memoryFailedAt.Load())
		c.memoryFailedAt.Store(failed)
	}
	if err != nil {
		c.reopenErr = fmt.Errorf("reopening %s: %w", c.path, err)
		c.noteStateLocked()
		return c.reopenErr
	}
	c.reopenErr = nil
	c.hmu.Lock()
	c.db, c.conn, c.ckptConn, c.broken = h.db, h.conn, h.ckptConn, false
	c.hmu.Unlock()
	c.rows = h.rows
	c.setLegacy(h.legacy)
	c.noteStateLocked()
	if c.opts.OnAttach != nil {
		c.opts.OnAttach()
	}
	c.afterAttachLocked()
	return nil
}

// afterAttachLocked restarts the checkpointer's work once the files are
// attached again: the loop armed no retry while the connection was
// broken (#144).
func (c *Connection) afterAttachLocked() {
	c.maybeStartLocked()
	c.pokeLocked()
}

// errInvalidUTF8 refuses a row for a string that is not UTF-8. Its text
// is a refusal marker (classifyAppendError).
var errInvalidUTF8 = errors.New("could not append row: Invalid unicode (not UTF-8)")

// appendRow appends a row with every string whole, or refuses it. The
// driver appends a Go string as a C string, which ends at its first NUL
// byte, and a []byte with its length (#406). A VARCHAR column takes both,
// so only a string that holds a NUL is converted.
//
// Since 1.5 DuckDB stores NULL, without an error, for a string that is
// not UTF-8. Extract repairs those, so none should get here; one that
// does is refused, as DuckDB 1.4 did, rather than lost (#449). Every
// value is looked at, whatever its column.
func appendRow(a *duckdbdriver.Appender, vals ...driver.Value) error {
	for i, v := range vals {
		switch s := v.(type) {
		case string:
			if !utf8.ValidString(s) {
				return fmt.Errorf("column %d: %w", i, errInvalidUTF8)
			}
			if strings.IndexByte(s, 0) >= 0 {
				vals[i] = []byte(s)
			}
		case []byte:
			if !utf8.Valid(s) {
				return fmt.Errorf("column %d: %w", i, errInvalidUTF8)
			}
		}
	}
	return a.AppendRow(vals...)
}

// newAppender opens an appender on catalog cat's events table, or the
// default catalog's when cat is "".
func (c *Connection) newAppender(cat string) (*duckdbdriver.Appender, error) {
	var appender *duckdbdriver.Appender
	err := c.conn.Raw(func(raw any) error {
		dc := driverConn(raw)
		var a *duckdbdriver.Appender
		var err error
		if cat == "" {
			a, err = duckdbdriver.NewAppenderFromConn(dc, "", "events")
		} else {
			a, err = duckdbdriver.NewAppender(dc, cat, "main", "events")
		}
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

// SetMemoryLimit sets the database's memory_limit, for example to
// SealMemoryLimit before sealing. It applies to the whole database.
func (c *Connection) SetMemoryLimit(ctx context.Context, limit string) error {
	if err := c.lockSettled(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	return c.set.setLimit(ctx, limit, connExec(c.conn))
}

// MemoryLimit returns the memory_limit last set through Open,
// SetMemoryLimit or ReleaseMemory, "" for DuckDB's default.
func (c *Connection) MemoryLimit() string {
	return c.set.Limit()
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
//
// On a file-backed connection the release runs on the checkpointer
// (#204): it checkpoints each file in turn while writes go to the other,
// and evicts under mu only once no checkpoint runs, so late events never
// wait for its checkpoints and no checkpoint runs under the 1MB limit.
//
// memory_limit applies to the whole instance, so the eviction also keeps
// reads off it (#297): it waits for the reads running to finish while
// new ones wait for it, for at most releaseReadWait. If reads still run
// then, it only caps the limit, which frees the cache above the cap, and
// returns an error wrapping ErrEvictionSkipped.
func (c *Connection) ReleaseMemory(ctx context.Context, limit string) error {
	if c.frozen.Load() {
		return ErrFrozen
	}
	if c.path != "" {
		_, err := c.request(ctx, opRequest{kind: reqRelease, limit: limit})
		return err
	}
	werr := c.reads.hold(ctx, releaseReadWait, nil)
	defer c.reads.release()
	if werr != nil && !errors.Is(werr, errReadsRunning) {
		return werr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen.Load() {
		return ErrFrozen
	}
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	return c.evictOrCapLocked(ctx, limit, werr)
}

// evictOrCapLocked evicts the cached blocks and sets the limit, or,
// when reads kept running past the bound (errReadsRunning), only caps
// the limit. Called with mu and the read gate held.
func (c *Connection) evictOrCapLocked(ctx context.Context, limit string, holdErr error) error {
	if holdErr == nil {
		return c.evictLocked(ctx, limit)
	}
	c.set.mu.Lock()
	defer c.set.mu.Unlock()
	if err := c.set.capLimitLocked(ctx, limit, connExec(c.conn)); err != nil {
		return err
	}
	return fmt.Errorf("%w (past %s)", ErrEvictionSkipped, releaseReadWait)
}

// evictLocked drops the blocks the buffer manager caches and sets the
// memory limit to limit. Called with mu and the read gate held, so no
// other statement runs on the instance under the 1MB limit (#297).
func (c *Connection) evictLocked(ctx context.Context, limit string) error {
	c.set.mu.Lock()
	defer c.set.mu.Unlock()
	// The values are stored only once the 1MB SET has worked: if it
	// fails, the instance keeps its old limit. If the SET after it
	// fails, the instance stays at 1MB while the struct holds limit;
	// such a failure usually invalidates the database, and the reopen's
	// attach applies the stored value.
	if _, err := c.conn.ExecContext(ctx, "SET memory_limit='1MB'"); err != nil {
		return fmt.Errorf("evicting cached blocks: %w", err)
	}
	if evictHook != nil {
		evictHook()
	}
	return c.set.setLimitLocked(ctx, limit, connExec(c.conn))
}

// evictHook, when set, runs inside evictLocked while the instance is at
// the 1MB eviction limit. Tests use it to start reads beside it (#297).
var evictHook func()

// SetCheckpointThreshold sets the WAL size at which CheckpointIfDue
// checkpoints, as a size such as "256MB"; "" restores the threshold the
// connection was opened with (OpenOptions.CheckpointBytes). The segment
// manager sets a separate threshold on the active segments while another
// segment seals, higher or lower than their own, which bounds the rows
// they hold in memory beside the seal (#116, #161, #193).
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
	if err := c.lockSettled(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	return c.set.setLimit(ctx, "", connExec(c.conn))
}

// Freeze stops the connection taking writes, for a segment that starts
// sealing (#208). It waits for the write, background checkpoint, memory
// release or reopen in progress, so every row committed before it returns is in the table,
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
// On a file-backed connection Freeze also waits for a background
// checkpoint or memory release in progress, and none starts while the
// connection is frozen (#204), so the seal never runs next to one.
//
// Freeze is idempotent and fails only on a closed connection.
func (c *Connection) Freeze(ctx context.Context) error {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return errClosed
		}
		c.frozen.Store(true)
		c.commits.open()
		if c.ck.stopping {
			// A reopen waits for the checkpointer outside mu; the seal
			// must not start on the instance it is about to close.
			ch := c.ck.stopDone
			c.mu.Unlock()
			if err := c.waitStop(ctx, ch); err != nil {
				return err
			}
			continue
		}
		wait := c.settleOpLocked()
		if wait == nil {
			// Settled: no background operation runs, a memory release
			// included, and none starts while frozen, so the eviction's
			// hold and the freeze's never meet. The gate is held once:
			// a second Freeze (ExportParquetWith's) finds frozenHold set.
			hold := !c.frozenHold.Load()
			if hold {
				c.frozenHold.Store(true)
				if sc := c.scope.Load(); sc != nil {
					sc.cancel()
				}
			}
			c.mu.Unlock()
			if !hold {
				return nil
			}
			// No lock is held while the running reads leave (#297's
			// order). They were interrupted and leave promptly.
			return c.reads.holdFrozen(ctx)
		}
		c.mu.Unlock()
		<-wait
		// The operation may have ended by starting a reopen.
	}
}

// releaseFrozenLocked ends the freeze's hold on the read gate, if one
// is held, and installs a fresh read scope. With mu held.
func (c *Connection) releaseFrozenLocked() {
	if !c.frozenHold.Load() {
		return
	}
	c.reads.releaseFrozen()
	c.scope.Store(newReadScope())
	c.frozenHold.Store(false)
}

// Frozen reports whether Freeze has run.
func (c *Connection) Frozen() bool { return c.frozen.Load() }

// Thaw undoes Freeze, for a segment whose seal failed and that goes back
// to taking writes (#144). A file that came due while the connection
// was frozen is checkpointed at once.
//
// The seal ran on one thread with preserve_insertion_order off; Thaw
// stores the thread count for the limit in effect first, so the next
// connection or attach applies it even if the SET here fails, then sets
// both back on the instance.
func (c *Connection) Thaw() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen.Store(false)
	c.releaseFrozenLocked()
	if !c.closed && !c.broken && c.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c.set.mu.Lock()
		c.set.sealThreads, c.set.sealCopyThreads = false, 0
		err := c.set.applyThreadsLocked(ctx, connExec(c.conn))
		c.set.mu.Unlock()
		if err == nil {
			_, err = c.conn.ExecContext(ctx, "SET preserve_insertion_order=true")
		}
		cancel()
		if err != nil {
			slog.Default().Warn("restoring settings after a failed seal", "path", c.path, "error", err)
		}
	} else {
		c.set.mu.Lock()
		c.set.sealThreads, c.set.sealCopyThreads = false, 0
		c.set.mu.Unlock()
	}
	c.maybeStartLocked()
	c.pokeLocked()
}

// replayTestHooks are set by tests of the WAL replay on open (#236).
// before runs its statements on the connector's first connection just
// before the ATTACHes; after runs right after each ATTACH, before
// anything else touches the instance.
var replayTestHooks struct {
	before []string
	after  func(q driver.QueryerContext)
}

func beforeReplayTest(exec execer) error {
	for _, stmt := range replayTestHooks.before {
		if err := exec(context.Background(), stmt); err != nil {
			return err
		}
	}
	return nil
}

func afterReplayTest(execer driver.ExecerContext) {
	if replayTestHooks.after == nil {
		return
	}
	if q, ok := execer.(driver.QueryerContext); ok {
		replayTestHooks.after(q)
	}
}

// sealStepHook, when set by a test, runs as ExportParquet starts its
// sort step ("sort"), after each part it writes ("part") and after its
// final COPY ("copied"), and fails the export with the error it returns. It is an unsynchronized package
// variable: tests that set it must not run in parallel.
var sealStepHook func(step string) error

func sealStep(step string) error {
	if sealStepHook == nil {
		return nil
	}
	return sealStepHook(step)
}

// Close releases the cached connection and database handle. DuckDB
// checkpoints the files as it closes; when that fails, the rows stay in
// the WALs and the next Open replays them.
//
// On a file-backed connection Close first stops the checkpointer and
// waits for a checkpoint in progress to finish (#204); it does not
// interrupt one, since a cancelled checkpoint still runs to the end.
// Writers and reopens waiting on the connection then return an error.
func (c *Connection) Close() error {
	if c.path != "" {
		return c.closeFile()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.noteStateLocked()
	c.releaseFrozenLocked()
	_, err := c.closeHandlesLocked()
	return err
}

// closeHandlesLocked closes the cached connections and the database,
// and returns the closed db for drain.
func (c *Connection) closeHandlesLocked() (*sql.DB, error) {
	c.hmu.Lock()
	defer c.hmu.Unlock()
	var firstErr error
	if c.ckptConn != nil {
		if err := c.ckptConn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing duckdb checkpoint conn: %w", err)
		}
		c.ckptConn = nil
	}
	if c.conn != nil {
		if err := c.conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing duckdb conn: %w", err)
		}
		c.conn = nil
	}
	// The closed db stays in place, so a read that comes in late gets
	// an error rather than a nil handle.
	db := c.db
	if db != nil {
		if err := db.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing duckdb db: %w", err)
		}
	}
	return db, firstErr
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

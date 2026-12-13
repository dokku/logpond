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
	// inTx, when set by a test, runs inside InsertBatch's transaction
	// just before it commits.
	inTx func()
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

	ck checkpointState // guarded by mu; see checkpointer.go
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
// path + ".tmp", is not included.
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
	h, err := openDB(ctx, path, set, opts.RowGroupSize)
	if err != nil {
		return nil, err
	}
	c := &Connection{path: path, db: h.db, conn: h.conn, ckptConn: h.ckptConn, set: set, checkpointBytes: opts.CheckpointBytes, opts: opts}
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
}

// schemaFor is SchemaSQL creating the events table in catalog cat.
func schemaFor(cat string) string {
	return strings.Replace(SchemaSQL, "CREATE TABLE IF NOT EXISTS events", "CREATE TABLE IF NOT EXISTS "+quoteIdent(cat)+".main.events", 1)
}

// eventsViewSQL makes events the union of both files' tables.
var eventsViewSQL = fmt.Sprintf(`CREATE OR REPLACE VIEW memory.main.events AS SELECT * FROM %s.main.events UNION ALL SELECT * FROM %s.main.events`,
	quoteIdent(CatalogA), quoteIdent(CatalogB))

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

var keyedEventsViewSQL = fmt.Sprintf(`CREATE OR REPLACE VIEW memory.main.%s AS SELECT *, 0 AS %s, rowid AS %s FROM %s.main.events UNION ALL SELECT *, 1, rowid FROM %s.main.events`,
	KeyedEventsView, KeyFileColumn, KeyRowColumn, quoteIdent(CatalogA), quoteIdent(CatalogB))

// maxConns is the most connections a file-backed database's pool opens;
// an in-memory database's opens one fewer, having no checkpointer.
const maxConns = 5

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
	connector, err := duckdbdriver.NewConnector("", func(execer driver.ExecerContext) error {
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
	for _, cat := range catalogs {
		if _, err := conn.ExecContext(ctx, schemaFor(cat)); err != nil {
			return fail(fmt.Errorf("creating events table in %s: %w", cat, err))
		}
	}
	if _, err := conn.ExecContext(ctx, eventsViewSQL); err != nil {
		return fail(fmt.Errorf("creating events view: %w", err))
	}
	if _, err := conn.ExecContext(ctx, keyedEventsViewSQL); err != nil {
		return fail(fmt.Errorf("creating keyed events view: %w", err))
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
// past which the read fails with ErrReopening (#233).
//
// The rows hold a connection to the instance until they are closed, and
// a reopen waits for that before it opens the files again, so close
// them promptly: copy what a slow consumer needs first. While it holds
// them, a caller must never write to this connection or call Query on
// it again: a reopen starting in between would wait for the rows, and
// the write or read would wait for the reopen, forever.
func (c *Connection) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if c.path == "" {
		return c.DB().QueryContext(ctx, query, args...)
	}
	var reads, reopens int
	budget := maxReopenWait
	for {
		first, gen := c.rt.start()
		started := time.Now()
		rows, err := c.DB().QueryContext(ctx, query, args...)
		torn, regen, werr := c.rt.end(ctx, first, gen)
		if werr != nil {
			if rows != nil {
				_ = rows.Close()
			}
			return nil, werr
		}
		// A read that starts while a reopen waits for the old instance, or
		// replays the WALs, finds the closed handle: it waits for the
		// reopen and reads again, as one beside it does.
		retry := torn || (err != nil && (IsInvalidated(err) || regen || isClosedDB(err) || c.reopening()))
		if !retry {
			if rows != nil {
				c.held.add(heldRead{rows: rows, query: query, started: started, gen: gen})
			}
			return rows, err
		}
		if rows != nil {
			_ = rows.Close()
		}
		if err == nil {
			err = errTornRead
		}
		// A reopen ran across this attempt, or one is in progress that the
		// next attempt waits for; otherwise the retry is one of the read's
		// own attempts. Both bounds are checked before any wait.
		reopen := regen || c.reopenedSince(gen)
		if reopen {
			if reopens >= maxReopenRetries {
				return nil, errTornRead
			}
		} else {
			reads++
			if reads >= maxReadAttempts {
				return nil, err
			}
		}
		waited, werr := c.waitReopen(ctx, &budget)
		if werr != nil {
			return nil, werr
		}
		if waited && !reopen {
			reopen = true
			reads--
		}
		if reopen {
			reopens++
		}
		c.readRetries.Add(1)
	}
}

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
// bound. It runs outside mu, with stopping set: writers wait for it
// outside the lock, and ingest backs off with 429s rather than losing
// anything. A wait past heldReadWarnAfter is reported once to the
// observer, with the reads still open.
func (c *Connection) drain(db *sql.DB, gen uint64) {
	if c.path == "" || db == nil {
		return
	}
	start := time.Now()
	warned := false
	poll := time.Millisecond
	for {
		open := db.Stats().OpenConnections
		if open == 0 {
			return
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

// heldRead is a result Query returned on generation gen.
type heldRead struct {
	rows    *sql.Rows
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

// pruneLocked drops the results that were closed. Rows.Columns fails
// only on closed rows, and is safe beside the reader's own calls.
func (h *heldReads) pruneLocked() {
	kept := h.reads[:0]
	for _, r := range h.reads {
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
// rows (#165). An error that invalidated the database reopens it first,
// so a retry can succeed.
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
	for i := range events {
		ev := &events[i]
		if err := appender.AppendRow(
			ev.Timestamp.UTC(),
			nullableString(ev.Service),
			nullableString(ev.Level),
			nullableString(ev.Message),
			nullableString(ev.Host),
			ev.Source,
			ingest.EncodeAttributes(ev.Attributes),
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
	// The commit is not cancelled with ctx, so a store's outcome is
	// always known: everything before it stores nothing when cancelled
	// (#166).
	if _, err := c.conn.ExecContext(context.WithoutCancel(ctx), "COMMIT"); err != nil {
		return rollback(fmt.Errorf("committing: %w", err))
	}
	return nil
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
	c.drain(old, gen)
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
		h, err = openDB(ctx, c.path, c.set, c.opts.withDefaults().RowGroupSize)
	}
	if err != nil {
		c.reopenErr = fmt.Errorf("reopening %s: %w", c.path, err)
		return c.reopenErr
	}
	c.reopenErr = nil
	c.hmu.Lock()
	c.db, c.conn, c.ckptConn, c.broken = h.db, h.conn, h.ckptConn, false
	c.hmu.Unlock()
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

// newAppender opens an appender on catalog cat's events table, or the
// default catalog's when cat is "".
func (c *Connection) newAppender(cat string) (*duckdbdriver.Appender, error) {
	var appender *duckdbdriver.Appender
	err := c.conn.Raw(func(driverConn any) error {
		dc, ok := driverConn.(driver.Conn)
		if !ok {
			return fmt.Errorf("driver connection does not implement driver.Conn (got %T)", driverConn)
		}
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
func (c *Connection) ReleaseMemory(ctx context.Context, limit string) error {
	if c.frozen.Load() {
		return ErrFrozen
	}
	if c.path != "" {
		_, err := c.request(ctx, opRequest{kind: reqRelease, limit: limit})
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen.Load() {
		return ErrFrozen
	}
	if err := c.ensureOpenLocked(ctx); err != nil {
		return err
	}
	return c.evictLocked(ctx, limit)
}

// evictLocked drops the blocks the buffer manager caches and sets the
// memory limit to limit.
func (c *Connection) evictLocked(ctx context.Context, limit string) error {
	c.set.mu.Lock()
	defer c.set.mu.Unlock()
	c.set.limit, c.set.threads = limit, c.set.threadsFor(limit)
	// If the SET after this one fails, the instance stays at 1MB while
	// the struct holds limit; such a failure usually invalidates the
	// database, and the reopen's attach applies the stored value.
	if _, err := c.conn.ExecContext(ctx, "SET memory_limit='1MB'"); err != nil {
		return fmt.Errorf("evicting cached blocks: %w", err)
	}
	return c.set.applyLocked(ctx, connExec(c.conn))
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
		c.mu.Unlock()
		if wait == nil {
			return nil
		}
		<-wait
		// The operation may have ended by starting a reopen.
	}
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
	if !c.closed && !c.broken && c.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c.set.mu.Lock()
		c.set.sealThreads = false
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
		c.set.sealThreads = false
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
// sort step ("sort") and after its COPY step ("copied"), and fails the
// export with the error it returns. It is an unsynchronized package
// variable: tests that set it must not run in parallel.
var sealStepHook func(step string) error

func sealStep(step string) error {
	if sealStepHook == nil {
		return nil
	}
	return sealStepHook(step)
}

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
	// The seal owns the instance's threads until Thaw or Close: a limit
	// set meanwhile, or a new pool connection, keeps it at one (#217).
	c.set.mu.Lock()
	c.set.sealThreads = true
	err := c.set.applyThreadsLocked(ctx, func(_ context.Context, stmt string) error { return exec(stmt) })
	c.set.mu.Unlock()
	if err != nil {
		return fail(err)
	}
	// The sort below needs insertion order kept. A retry on this instance
	// finds it off if an earlier attempt got past the COPY step, so it is
	// set here, never left to the default.
	if err := exec("SET preserve_insertion_order=true"); err != nil {
		return fail(err)
	}
	tr.step("slices")
	bounds, rows, err := c.sealSlices(ctx)
	if err != nil {
		return fail(err)
	}
	tr.step("sort")
	if err := sealStep("sort"); err != nil {
		return fail(err)
	}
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
	if err := sealStep("copied"); err != nil {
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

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
	"fmt"
	"strings"
	"sync"
	"time"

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
// the appender is bound to. The cached connection is held for the life
// of the Connection so the appender keeps a stable driver.Conn.
type Connection struct {
	path string
	db   *sql.DB
	conn *sql.Conn

	mu       sync.Mutex
	appender *duckdbdriver.Appender
}

// Open opens or creates a DuckDB database at path, applies the memory
// limit (PRD §7.11.1 default 128MB), and ensures the events table
// exists. Pass an empty memoryLimit to skip the pragma.
//
// Every connection pins the session time zone to UTC. DuckDB defaults it
// to the host's local zone, and that zone is what converts between
// TIMESTAMP and TIMESTAMP WITH TIME ZONE: sealing casts the active
// table's UTC TIMESTAMP column to TIMESTAMPTZ, and queries compare
// sealed TIMESTAMPTZ columns against bound time.Time values. Both must
// read wall-clock values as UTC (PRD §7.2), or times shift by the
// host's offset.
func Open(ctx context.Context, path string, memoryLimit string) (*Connection, error) {
	connector, err := duckdbdriver.NewConnector(path, func(execer driver.ExecerContext) error {
		if _, err := execer.ExecContext(ctx, "SET TimeZone='UTC'", nil); err != nil {
			return err
		}
		if memoryLimit == "" {
			return nil
		}
		_, err := execer.ExecContext(ctx, fmt.Sprintf("SET memory_limit='%s'", memoryLimit), nil)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("opening duckdb %s: %w", path, err)
	}
	db := sql.OpenDB(connector)
	// The appender holds one sql.Conn for the lifetime of the segment;
	// allow a small pool so reader queries (counts, sealing exports)
	// can run alongside it without deadlocking on the appender's conn.
	db.SetMaxOpenConns(4)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("pinging duckdb %s: %w", path, err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("acquiring duckdb conn: %w", err)
	}
	if _, err := conn.ExecContext(ctx, SchemaSQL); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return nil, fmt.Errorf("creating events table: %w", err)
	}
	return &Connection{path: path, db: db, conn: conn}, nil
}

// Path returns the database file path.
func (c *Connection) Path() string { return c.path }

// DB exposes the underlying *sql.DB for ad-hoc queries (sealing reads
// row counts, tests issue SELECTs). Do not close it directly — use
// Connection.Close.
func (c *Connection) DB() *sql.DB { return c.db }

// Conn returns the cached *sql.Conn used by the appender. Useful for
// running statements (e.g. COPY) against the same connection that owns
// the database file.
func (c *Connection) Conn() *sql.Conn { return c.conn }

// InsertBatch appends events using DuckDB's row-at-a-time appender API
// and flushes at the end. The appender batches under the hood.
func (c *Connection) InsertBatch(ctx context.Context, events []ingest.Event) error {
	if len(events) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.appender == nil {
		if err := c.openAppender(ctx); err != nil {
			return err
		}
	}

	for i := range events {
		ev := &events[i]
		attrs, err := encodeAttributes(ev.Attributes)
		if err != nil {
			return fmt.Errorf("encoding attributes for event %d: %w", i, err)
		}
		if err := c.appender.AppendRow(
			ev.Timestamp.UTC(),
			nullableString(ev.Service),
			nullableString(ev.Level),
			nullableString(ev.Message),
			nullableString(ev.Host),
			ev.Source,
			attrs,
			ev.Raw,
		); err != nil {
			return fmt.Errorf("appending row %d: %w", i, err)
		}
	}
	if err := c.appender.Flush(); err != nil {
		return fmt.Errorf("flushing appender: %w", err)
	}
	return nil
}

func (c *Connection) openAppender(ctx context.Context) error {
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
		return fmt.Errorf("opening appender: %w", err)
	}
	c.appender = appender
	return nil
}

// RowCount returns the number of rows currently in the events table.
func (c *Connection) RowCount(ctx context.Context) (int64, error) {
	if err := c.flushAppender(); err != nil {
		return 0, err
	}
	var n int64
	row := c.conn.QueryRowContext(ctx, "SELECT count(*) FROM events")
	if err := row.Scan(&n); err != nil {
		return 0, fmt.Errorf("counting events: %w", err)
	}
	return n, nil
}

// TimeRange returns the min/max event timestamps in the segment, or
// (zero, zero, false) when the table is empty.
func (c *Connection) TimeRange(ctx context.Context) (time.Time, time.Time, bool, error) {
	if err := c.flushAppender(); err != nil {
		return time.Time{}, time.Time{}, false, err
	}
	var lo, hi sql.NullTime
	row := c.conn.QueryRowContext(ctx, "SELECT min(timestamp), max(timestamp) FROM events")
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
	if err := c.flushAppender(); err != nil {
		return nil, err
	}
	rows, err := c.conn.QueryContext(ctx, "SELECT DISTINCT source FROM events ORDER BY source")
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
// afterwards.
func (c *Connection) ExportParquet(ctx context.Context, outPath string, promoted ...promote.Field) error {
	if err := c.flushAppender(); err != nil {
		return err
	}
	fail := func(err error) error { return fmt.Errorf("copying to parquet %s: %w", outPath, err) }
	exec := func(stmt string, args ...any) error {
		_, err := c.conn.ExecContext(ctx, stmt, args...)
		return err
	}
	if err := exec("SET threads=1"); err != nil {
		return fail(err)
	}
	bounds, rows, err := c.sealSlices(ctx)
	if err != nil {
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
	var sorted int64
	if err := c.conn.QueryRowContext(ctx, "SELECT count(*) FROM sealing").Scan(&sorted); err != nil {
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
	if err := exec(fmt.Sprintf(
		`COPY (SELECT %s FROM sealing) TO %s (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '%s')`,
		cols, quoteString(outPath), SealRowGroupBytes,
	)); err != nil {
		return fail(err)
	}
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
	err := c.conn.QueryRowContext(ctx,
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
	err = c.conn.QueryRowContext(ctx,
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

// FlushAppender pushes any pending appender rows to disk. Useful before
// sealing and in tests that read from the same connection.
func (c *Connection) FlushAppender() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.flushAppender()
}

func (c *Connection) flushAppender() error {
	if c.appender == nil {
		return nil
	}
	return c.appender.Flush()
}

// Close releases the appender, cached connection, and database handle.
func (c *Connection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	if c.appender != nil {
		if err := c.appender.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing appender: %w", err)
		}
		c.appender = nil
	}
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

func encodeAttributes(attrs map[string]any) (string, error) {
	if len(attrs) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(attrs)
	if err != nil {
		return "", err
	}
	return string(b), nil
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

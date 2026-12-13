package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/promote"
	duckdbdriver "github.com/marcboeker/go-duckdb/v2"
)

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

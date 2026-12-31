package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/promote"
	duckdbdriver "github.com/duckdb/duckdb-go/v2"
)

// exportColumns is the column list sealing copies to Parquet. The active
// table keeps timestamp as a UTC TIMESTAMP and attributes as VARCHAR;
// the casts give the Parquet file the PRD §7.2 / §8.5 types instead:
// TIMESTAMP_MICROS with isAdjustedToUTC=true, and the JSON logical type.
// The JSON cast keeps the stored text byte for byte.
const exportColumns = `CAST("timestamp" AS TIMESTAMPTZ) AS "timestamp", service, level, message, host, source, CAST(attributes AS JSON) AS attributes, ` +
	`rest, message_at, line_bytes, body_offset, body_length, body_cuts`

// SchemaVersionKey is the key-value metadata key that holds a sealed
// Parquet's row schema version, so a file read without its manifest
// still says what it is (#143). SchemaVersion is the version this
// build seals.
const (
	SchemaVersionKey = "logpond.schema_version"
	SchemaVersion    = 2
)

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
// the 64MB seal limit next to the part writer's row group, large enough
// that an hour at 1,000 events a second is several hundred slices
// rather than thousands. Slice bounds are approximate quantiles, and a
// slice twice this size must still fit: at 16MB, which suited sorting
// into a table before #162, a sort into a part ran out of memory at
// 64MB. A variable so tests can make small slices.
var sealSliceBytes int64 = 8 << 20

// sliceBytes is sealSliceBytes, or threaded when the copy runs on
// several threads and it is set (SealExportOptions.ThreadedSliceBytes,
// #322): on several threads the sealed file gets one row group a part,
// so larger slices mean fewer row groups. A soak build given
// LOGPOND_SOAK_SEAL_LIMIT (#162) uses an eighth of that limit instead,
// the ratio of 8MB to the 64MB limit, so a lower limit is not measured
// with slices sized for 64MB; one given LOGPOND_SOAK_SEAL_SLICE_DIV cuts
// a seal whose copy runs on several threads into slices of limit / that
// divisor (#141), limit being the memory limit the seal runs under.
func sliceBytes(limit int64, copyThreads int, threaded int64) int64 {
	if d := soakSealSliceDiv(); d > 0 && copyThreads > 1 && limit > 0 {
		return max(limit/d, 1)
	}
	if n := soakSealLimitBytes(); n > 0 {
		return n / 8
	}
	if threaded > 0 && copyThreads > 1 {
		return threaded
	}
	return sealSliceBytes
}

// sealCopyHook, when set by a test, runs just before each attempt of
// the final copy with the threads it runs on; an error it returns is
// the copy's. It is an unsynchronized package variable: tests that set
// it must not run in parallel.
var sealCopyHook func(threads int) error

// sealBoundsHook, when set by a test, replaces the slice boundaries
// sealBounds finds; ExportParquet still sorts and deduplicates them. It
// is an unsynchronized package variable: tests that set it must not run
// in parallel.
var sealBoundsHook func() []time.Time

// SealZstdLevel is the zstd level sealed Parquet files are written at.
// Level 1 encodes about a third faster than level 3, the level before
// #162, for files about 17% larger with varied messages. The export
// records it in the file's key-value metadata under ZstdLevelKey, since
// Parquet does not record the level itself.
const SealZstdLevel = 1

// ZstdLevelKey is the Parquet key-value metadata key holding the zstd
// level a sealed file was written at. Files sealed before #162 have no
// such key and were written at level 3.
const ZstdLevelKey = "logpond_zstd_level"

// sealSampleRanges and sealSampleRows set the sample sealRowBytes reads:
// up to sealSampleRanges stretches of sealSampleRows rows, spread evenly
// over each file.
const (
	sealSampleRanges = 32
	sealSampleRows   = 64
)

// sealPartHook, when set by a test, receives each part's path as it is
// written. It is an unsynchronized package variable: tests that set it
// must not run in parallel.
var sealPartHook func(path string)

// sealStatsHook, when set by a test, receives the plan of every export
// as it starts copying rows. It is an unsynchronized package variable:
// tests that set it must not run in parallel.
var sealStatsHook func(SealStats)

// sealRowsHook, when set by a test, receives the rows written to the
// parts (step "parts") and by the final copy ("copy"), and returns the
// count the export checks against its plan.
var sealRowsHook func(step string, n int64) int64

func sealRows(step string, n int64) int64 {
	if sealRowsHook == nil {
		return n
	}
	return sealRowsHook(step, n)
}

// SealStats describes how ExportParquet sorted a segment's rows: how
// many there were and how many slices it cut them into.
type SealStats struct {
	Rows   int64
	Slices int
	// RowBytes is the estimated event text of a row, which sizes the
	// slices and the parts' row groups.
	RowBytes int64
}

// sealCopyKeepsOrderDefault is whether the final copy of the parts keeps
// insertion order (#162). With it, the order rests on DuckDB's
// documented order preservation; without it, the copy relies on one
// thread reading the parts in order, which checkRowGroupOrder confirms
// from the footer. Either way the row groups are sized in rows
// (sealCopyRowGroupRows).
const sealCopyKeepsOrderDefault = true

// SealExportOptions are how ExportParquetWith seals.
type SealExportOptions struct {
	// CopyThreads is the thread count the final copy runs on (#141); 0
	// or 1 is one thread. On more than one the copy keeps insertion
	// order with DuckDB's batch copy, which writes one row group for
	// each of the parts' row groups whatever ROW_GROUP_SIZE says, so the
	// sealed file has one row group a slice. The parts are always
	// sorted on one thread.
	CopyThreads int
	// ThreadedSliceBytes, when set, is the event text a slice holds when
	// CopyThreads is more than one, in place of sealSliceBytes (#322):
	// larger slices give the sealed file fewer row groups. A copy that
	// falls back to one thread keeps the parts it was given.
	ThreadedSliceBytes int64
}

// SealExportResult is how ExportParquetWith's final copy ran.
type SealExportResult struct {
	// CopyThreads is the thread count the final copy finished on: the
	// options' count, or 1 after a fallback.
	CopyThreads int
	// CopyFallback is set when the copy ran out of memory on several
	// threads and was run again on one, from the same parts.
	CopyFallback bool
}

// ExportParquet is ExportParquetWith on one thread.
func (c *Connection) ExportParquet(ctx context.Context, outPath string, promoted ...promote.Field) error {
	_, err := c.ExportParquetWith(ctx, outPath, SealExportOptions{}, promoted...)
	return err
}

// ExportParquetWith writes the events table to outPath as Parquet with
// zstd compression at SealZstdLevel, rows in timestamp order. The file
// is written via DuckDB's COPY statement, which guarantees a file
// readable by the DuckDB CLI and pyarrow.
//
// Each promoted field becomes one more column after body_cuts, named after
// the field ("attributes.http.status_code") and holding
// promote.ValueSQL computed from the attributes JSON, so a reader gets
// the same value from the column as from the JSON. The value also
// stays inside attributes.
//
// Sealing a full window has to fit the segment's memory limit (#93), so
// the export runs in three steps, the first two on one thread:
//
//  1. Plan (planSeal): estimate a row's event text from a sample and cut
//     the rows into time slices of about sealSliceBytes of it.
//  2. Sort each slice into its own small Parquet file, a part, so each
//     sort only holds one slice. The parts go to the database's spill
//     folder (sealPartsDir) and count against its spill cap.
//  3. Copy the parts, read in order by one read_parquet scan, to
//     outPath. This step streams: the casts and promoted columns are
//     computed one chunk at a time, and the writer buffers one row group.
//     It runs on o.CopyThreads threads (#141). If it runs out of memory
//     on more than one, the partial file is removed and the copy runs
//     again on one thread from the same parts; a temp-space failure is
//     returned as it is.
//
// Before #162 step 2 appended the sorted slices to a temporary table,
// and writing and reading back that table (several GB of spill for an
// hour of 1KB events) was most of a seal's time; the parts are a
// fraction of its size. A single COPY that sorted the whole window ran
// out of memory. #162 also tried copying slices whose rows were already
// in timestamp order run by run, without a sort; on the soak droplets
// that peaked higher than sorting every slice and was no faster. The
// order of the parts' rows is kept by preserve_insertion_order; see
// sealCopyKeepsOrder for the final copy's.
//
// Steps 1 and 2 rely on the freeze: they run on the frozen connection
// within one call, so the rows they read do not change between them,
// and a retry, on this instance or after a reopen, starts again from
// step 1. threads and preserve_insertion_order are database-wide
// settings, which is fine because a sealing segment's database takes no
// other work; the connection should be closed afterwards.
func (c *Connection) ExportParquetWith(ctx context.Context, outPath string, o SealExportOptions, promoted ...promote.Field) (SealExportResult, error) {
	result := SealExportResult{CopyThreads: 1}
	if err := c.Freeze(ctx); err != nil {
		return result, fmt.Errorf("copying to parquet %s: %w", outPath, err)
	}
	conn := c.Conn()
	wrap := func(err error) error { return fmt.Errorf("copying to parquet %s: %w", outPath, err) }
	fail := func(err error) (SealExportResult, error) { return result, wrap(err) }
	// tr times the steps below in soaksample builds (#129) and does
	// nothing otherwise.
	tr := newSealTrace(ctx, conn, c.path)
	defer tr.done()
	execN := func(stmt string, args ...any) (int64, error) {
		res, err := conn.ExecContext(ctx, stmt, args...)
		tr.statement()
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	exec := func(stmt string, args ...any) error {
		_, err := execN(stmt, args...)
		return err
	}
	// The seal owns the instance's threads until Thaw or Close: a limit
	// set meanwhile, or a new pool connection, keeps it at one (#217).
	c.set.mu.Lock()
	c.set.sealThreads = true
	err := c.set.applyThreadsLocked(ctx, func(_ context.Context, stmt string) error { return exec(stmt) })
	limitBytes, _ := config.ParseDuckDBSize(c.set.limit)
	c.set.mu.Unlock()
	if err != nil {
		return fail(err)
	}
	// The parts need insertion order kept (#217). A retry on this
	// instance finds it off if an earlier attempt got past the parts in a
	// soak build whose final copy drops it, so it is set here, never left
	// to the default.
	if err := exec("SET preserve_insertion_order=true"); err != nil {
		return fail(err)
	}
	plan, err := c.planSeal(ctx, conn, tr, sliceBytes(limitBytes, o.CopyThreads, o.ThreadedSliceBytes))
	if err != nil {
		return fail(err)
	}
	stats := plan.stats()
	tr.plan(stats)
	if sealStatsHook != nil {
		sealStatsHook(stats)
	}
	tr.step("parts")
	if err := sealStep("sort"); err != nil {
		return fail(err)
	}
	c.mu.Lock()
	limit, spill := c.spillCap, c.privateTemp
	c.mu.Unlock()
	if c.path != "" {
		spill = SpillDir(c.path)
	}
	dir, cleanup, err := sealPartsDir(spill)
	if err != nil {
		return fail(err)
	}
	defer cleanup()
	partRows := sealRowGroupRows(plan.rowBytes)
	var parts []string
	var written int64
	writePart := func(query string, args ...any) error {
		f := filepath.Join(dir, fmt.Sprintf("%06d.parquet", len(parts)))
		n, err := execN(fmt.Sprintf(`COPY (%s) TO %s (FORMAT PARQUET, COMPRESSION 'snappy', ROW_GROUP_SIZE %d)`, query, quoteString(f), partRows), args...)
		if err != nil {
			return err
		}
		if n == 0 {
			// A slice can be empty (#162): its part holds no rows.
			return os.Remove(f)
		}
		parts = append(parts, f)
		written += n
		if sealPartHook != nil {
			sealPartHook(f)
		}
		if err := sealStep("part"); err != nil {
			return err
		}
		return checkPartsCap(ctx, conn, dir, limit)
	}
	for i := 0; i < plan.slices; i++ {
		query, args := plan.sliceQuery(i)
		if err := writePart(query, args...); err != nil {
			return fail(err)
		}
	}
	// The folder is at its largest after the last part, for the trace.
	tr.parts(len(parts), DirBytes(dir))
	if written = sealRows("parts", written); written != plan.rows {
		return fail(fmt.Errorf("wrote %d of %d rows to the parts", written, plan.rows))
	}

	cols := exportColumns
	for _, f := range promoted {
		cols += ", " + promote.ValueSQL(f) + " AS " + quoteIdent(f.Name)
	}
	src := "events WHERE false"
	if len(parts) > 0 {
		quoted := make([]string, len(parts))
		for i, p := range parts {
			quoted[i] = quoteString(p)
		}
		src = "read_parquet([" + strings.Join(quoted, ", ") + "])"
	}
	keep := sealCopyKeepsOrder()
	rowGroup := fmt.Sprintf("ROW_GROUP_SIZE %d", sealCopyRowGroupRows(plan.rowBytes))
	if !keep {
		if err := exec("SET preserve_insertion_order=false"); err != nil {
			return fail(err)
		}
	}
	copyStmt := fmt.Sprintf(
		`COPY (SELECT %s FROM %s) TO %s (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL %d, %s, KV_METADATA {%s: '%d', %s: '%d'})`,
		cols, src, quoteString(outPath), SealZstdLevel, rowGroup, ZstdLevelKey, SealZstdLevel, quoteString(SchemaVersionKey), SchemaVersion,
	)
	// setCopyThreads stores the copy's thread count and applies it. The
	// clear after the copy runs on a context that is not cancelled, so a
	// shutdown mid-copy does not leave the instance on several threads.
	setCopyThreads := func(ctx context.Context, n int) error {
		c.set.mu.Lock()
		defer c.set.mu.Unlock()
		c.set.sealCopyThreads = n
		return c.set.applyThreadsLocked(ctx, func(ctx context.Context, stmt string) error {
			_, err := conn.ExecContext(ctx, stmt)
			tr.statement()
			return err
		})
	}
	if o.CopyThreads > 1 {
		if err := setCopyThreads(ctx, o.CopyThreads); err != nil {
			return fail(err)
		}
		result.CopyThreads = o.CopyThreads
		defer func() { _ = setCopyThreads(context.WithoutCancel(ctx), 0) }()
	}
	runCopy := func() (int64, error) {
		if sealCopyHook != nil {
			if err := sealCopyHook(result.CopyThreads); err != nil {
				return 0, err
			}
		}
		return execN(copyStmt)
	}
	tr.step("copy")
	tr.copyOrder(keep)
	n, err := runCopy()
	if err != nil && result.CopyThreads > 1 && !IsTempSpaceExhausted(err) && IsOutOfMemory(err) {
		// More threads hold more batches at once; one thread copies the
		// same parts within the limit as before #141. A temp-space
		// failure (which IsOutOfMemory also matches) is not about
		// threads, so it is returned as it is.
		_ = os.Remove(outPath)
		if serr := setCopyThreads(ctx, 0); serr != nil {
			return fail(serr)
		}
		result.CopyThreads, result.CopyFallback = 1, true
		tr.step("copy_one_thread")
		n, err = runCopy()
	}
	if err != nil {
		return fail(err)
	}
	if n = sealRows("copy", n); n != plan.rows {
		return fail(fmt.Errorf("copied %d of %d rows", n, plan.rows))
	}
	if !keep {
		if err := checkRowGroupOrder(ctx, conn, outPath); err != nil {
			return fail(err)
		}
	}
	if err := sealStep("copied"); err != nil {
		return fail(err)
	}
	tr.step("drop")
	cleanup()
	return result, nil
}

// SealPartsDir is the folder, inside a database's spill folder, that
// ExportParquet writes its parts to (#162). Nothing else uses it, so
// recovery removes it at startup.
const SealPartsDir = "logpond-seal-parts"

// ErrSealPartsOverCap is the error ExportParquet fails with when its
// parts and DuckDB's own spill together exceed the spill cap
// (SetMaxTempDirectorySize, PrivateOptions): DuckDB's
// max_temp_directory_size does not count files written by COPY.
// IsTempSpaceExhausted reports it.
var ErrSealPartsOverCap = errors.New("seal parts and spill exceed max_temp_directory_size")

// sealPartsDir makes an empty folder for the parts and returns it with
// a function that removes it. The folder is SealPartsDir inside spill,
// the instance's spill folder: SpillDir of a segment's path, where the
// seal's disk reserve counts it and the startup sweep finds it, or a
// private instance's PrivateOptions.TempDir. Either may be relative,
// with a relative data_dir, and is then relative to the working
// directory as DuckDB's own spill is. With no spill folder (a bare
// in-memory instance, whose DuckDB default is ".tmp" in the working
// directory) it is a new folder in the system's temp directory.
func sealPartsDir(spill string) (string, func(), error) {
	var dir string
	if spill != "" {
		dir = filepath.Join(spill, SealPartsDir)
		if err := os.RemoveAll(dir); err != nil {
			return "", nil, err
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", nil, err
		}
	} else {
		var err error
		if dir, err = os.MkdirTemp("", SealPartsDir+"-"); err != nil {
			return "", nil, err
		}
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}

// checkPartsCap fails with ErrSealPartsOverCap when the parts in dir and
// DuckDB's temp files together exceed limit bytes; 0 is no cap. It runs
// after each part, and DuckDB's own max_temp_directory_size does not
// count the parts, so while a part is sorted or the final copy runs the
// parts and DuckDB's spill together can pass the cap by up to the
// parts' size. The slices sort in memory and the copy streams, so in
// practice DuckDB spills little then, and for a segment the seal's disk
// reserve counts the parts with the rest of its spill folder.
func checkPartsCap(ctx context.Context, conn *sql.Conn, dir string, limit int64) error {
	if limit <= 0 {
		return nil
	}
	var temp int64
	if err := conn.QueryRowContext(ctx, "SELECT coalesce(sum(size), 0) FROM duckdb_temporary_files()").Scan(&temp); err != nil {
		return err
	}
	if used := DirBytes(dir) + temp; used > limit {
		return fmt.Errorf("%w: %d bytes of parts and %d of spill, cap %d", ErrSealPartsOverCap, used-temp, temp, limit)
	}
	return nil
}

// sealRowGroupRows is the parts' row group size, in rows: the whole
// 2,048-row chunks in about SealRowGroupBytes, between 2,048 and 16,384.
// With insertion order kept the writer cuts only between chunks, and
// DuckDB also cuts a part's row group at about 8MB on its own, so
// wide events get fewer rows than the setting (250 at 32KB, #162).
func sealRowGroupRows(rowBytes int64) int64 {
	n := sealRowGroupBytes / max(rowBytes, 1) / 2048 * 2048
	return min(max(n, 2048), 16384)
}

// sealCopyRowGroupRows is the sealed file's row group size, in rows.
// Read from a table before #162, DuckDB cut row groups at the first
// whole 2,048-row chunk past SealRowGroupBytes: 4,096 rows of 1KB events,
// 2,048 of rows wider than SealRowGroupBytes/2048. Read from the parts,
// chunks end where the parts' row groups do, short at each part's end,
// and the writer closes a row group at the first chunk that reaches the
// row count. Narrow rows get the old cut as the count, so the sealed
// file has about as many row groups as before, which sealed reads cost
// time by; a row group holds up to one chunk more, so its largest chunk
// can be up to twice the old one, and a sealed read's grant (nextpow2 of
// the largest chunk) with it. Left to the writer's byte estimate, 1KB row
// groups grew 40% past the old cut. Wide rows get 2,048, so a row group
// holds 2,048 rows to 2,048 plus one part row group: never fewer than
// before, as a smaller largest chunk can drop the footer's need below
// what the read takes (a 32KB row group of 31.8MB rounds to a 32MiB grant
// and ran out of memory where 33.6MB rounded to 64MiB).
func sealCopyRowGroupRows(rowBytes int64) int64 {
	q := sealRowGroupBytes / max(rowBytes, 1)
	if q < 2048 {
		return 2048
	}
	return q / 2048 * 2048
}

// sealRowGroupBytes is SealRowGroupBytes in bytes.
const sealRowGroupBytes = 8_000_000

// checkRowGroupOrder checks, from the footer of the Parquet at path,
// that each row group's timestamps start at or after the previous row
// group's end. When the final copy does not keep insertion order, it
// catches parts read out of order at a row group boundary; tests check
// the order of every row.
func checkRowGroupOrder(ctx context.Context, conn *sql.Conn, path string) error {
	var bad int64
	err := conn.QueryRowContext(ctx, `SELECT count(*) FROM (
  SELECT lo, lag(hi) OVER (ORDER BY row_group_id) AS prev FROM (
    SELECT row_group_id, CAST(stats_min_value AS TIMESTAMPTZ) AS lo, CAST(stats_max_value AS TIMESTAMPTZ) AS hi
    FROM parquet_metadata(`+quoteString(path)+`) WHERE path_in_schema = 'timestamp'
  )
) WHERE lo < prev`).Scan(&bad)
	if err != nil {
		return fmt.Errorf("checking the row group order of %s: %w", path, err)
	}
	if bad > 0 {
		return fmt.Errorf("%s has %d row groups that start before the previous one ends", path, bad)
	}
	return nil
}

// sealTable is the table holding file f's rows: catalog a's or b's
// events table on a file-backed connection, the one events table in
// memory.
func (c *Connection) sealTable(f int) string {
	if c.path == "" {
		return "events"
	}
	return quoteIdent(catalogs[f]) + ".main.events"
}

// sealPlan is how ExportParquet cuts the rows into slices: the bounds
// sliceFilter cuts them at, and the slices that makes.
type sealPlan struct {
	rows   int64
	bounds []time.Time
	slices int
	// full are the bounds whose own timestamp fills a slice or more
	// (fullTimes).
	full []time.Time
	// rowBytes is the estimated event text of a row (sealRowBytes).
	rowBytes int64
}

func (p *sealPlan) stats() SealStats {
	return SealStats{Rows: p.rows, Slices: p.slices, RowBytes: p.rowBytes}
}

// planSeal counts the rows, estimates a row's event text and cuts the
// rows into slices of about slice bytes of it (sliceBytes), at approximate quantiles of
// their timestamps. A slice can be empty; its part holds no rows and is
// dropped.
func (c *Connection) planSeal(ctx context.Context, conn *sql.Conn, tr *sealTrace, slice int64) (*sealPlan, error) {
	tr.step("size")
	p := &sealPlan{slices: 1}
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM events").Scan(&p.rows); err != nil {
		return nil, fmt.Errorf("counting rows: %w", err)
	}
	if p.rows == 0 {
		return p, nil
	}
	var err error
	if p.rowBytes, err = c.sealRowBytes(ctx, conn); err != nil {
		return nil, err
	}
	tr.statement()
	tr.step("slices")
	if sealBoundsHook != nil {
		p.bounds = sealBoundsHook()
	} else if p.bounds, err = sealBounds(ctx, conn, `"timestamp" FROM events`, p.rows*p.rowBytes, slice); err != nil {
		return nil, err
	}
	p.bounds, p.full = distinctBounds(p.bounds)
	p.slices = len(p.bounds) + 1
	return p, nil
}

// sealRowBytes estimates a row's event text as it was before #143 (the
// line, attributes and message) from a
// sample spread over each file: up to sealSampleRanges
// stretches of sealSampleRows rows, read through rowid ranges. It
// returns the larger of the sample's mean and its 90th percentile, so a
// burst of wider events between the stretches makes the slices smaller
// rather than larger. The estimate sizes the slices and the parts' row
// groups.
//
// A split row stores its message once, about half the text of a line
// that is mostly message, and is still counted by its whole line
// (line_bytes): sized by what is stored, a slice held twice the rows,
// and the sealed file of an hour of 4KB events had 29 row groups of
// 14MB of message where it had 39 of 10.5MB, which made a page of
// results slower to read (#394). Counted this way a slice, and so a row
// group, holds as many rows as before the split.
func (c *Connection) sealRowBytes(ctx context.Context, conn *sql.Conn) (int64, error) {
	files := 1
	if c.path != "" {
		files = len(catalogs)
	}
	var parts []string
	for f := 0; f < files; f++ {
		var n int64
		if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM "+c.sealTable(f)).Scan(&n); err != nil {
			return 0, fmt.Errorf("sizing the sample: %w", err)
		}
		if n == 0 {
			continue
		}
		k := min(int64(sealSampleRanges), max(1, n/sealSampleRows))
		step := n / k
		for j := int64(0); j < k; j++ {
			lo := j * step
			line := "coalesce(line_bytes, strlen(rest), 0)"
			if c.path != "" && c.LegacyFiles()[f] {
				line = "coalesce(strlen(raw), 0)"
			}
			parts = append(parts, fmt.Sprintf(`SELECT %s + coalesce(strlen(attributes), 0) + coalesce(strlen(message), 0) AS b FROM %s WHERE rowid BETWEEN %d AND %d`,
				line, c.sealTable(f), lo, lo+sealSampleRows-1))
		}
	}
	if len(parts) == 0 {
		return 1, nil
	}
	var mean, p90 sql.NullFloat64
	if err := conn.QueryRowContext(ctx, `SELECT avg(b), quantile_cont(b, 0.9) FROM (`+strings.Join(parts, " UNION ALL ")+`)`).Scan(&mean, &p90); err != nil {
		return 0, fmt.Errorf("sampling row sizes: %w", err)
	}
	return int64(max(mean.Float64, p90.Float64, 1)), nil
}

// sealBounds splits the rows into slices of about slice bytes of
// event text, given size, the estimated text of all rows, and returns
// the boundaries between them, for distinctBounds. The boundaries
// are approximate quantiles of the timestamps, so a burst gets narrower
// slices; slice sizes only need to be roughly right. No boundaries means
// one slice.
func sealBounds(ctx context.Context, conn *sql.Conn, src string, size, slice int64) ([]time.Time, error) {
	n := int(size/slice) + 1
	if n < 2 {
		return nil, nil
	}
	qs := make([]string, n-1)
	for i := range qs {
		qs[i] = fmt.Sprintf("%g", float64(i+1)/float64(n))
	}
	var list duckdbdriver.Composite[[]time.Time]
	err := conn.QueryRowContext(ctx,
		`SELECT approx_quantile(`+strings.Replace(src, " FROM ", ", ["+strings.Join(qs, ", ")+"]) FROM ", 1),
	).Scan(&list)
	if err != nil {
		return nil, fmt.Errorf("finding slice boundaries: %w", err)
	}
	return list.Get(), nil
}

// distinctBounds sorts bounds and drops repeats, as sliceFilter needs.
// full are the repeated ones: a slice's worth of rows lies between two
// quantiles, so the rows of that one timestamp fill a slice or more,
// which no boundary can cut (#449).
func distinctBounds(list []time.Time) (bounds, full []time.Time) {
	list = slices.SortedFunc(slices.Values(list), func(a, b time.Time) int { return a.Compare(b) })
	for _, t := range list {
		switch {
		case len(bounds) == 0 || t.After(bounds[len(bounds)-1]):
			bounds = append(bounds, t)
		case len(full) == 0 || t.After(full[len(full)-1]):
			full = append(full, t)
		}
	}
	return bounds, full
}

// sliceQuery selects slice i's rows by time. The rows of a timestamp
// that fills a slice are at its start and are read as they are stored,
// so that only the rest of the slice is held in memory to be sorted:
// DuckDB 1.5 merges a sort that spilled 122,880 rows at a time (#449).
// Both halves go to one part, so the parts stay as many as the slices.
func (p *sealPlan) sliceQuery(i int) (string, []any) {
	where, args := sliceFilter(p.bounds, i)
	if i == 0 || !slices.ContainsFunc(p.full, p.bounds[i-1].Equal) {
		return `SELECT * FROM events` + where + ` ORDER BY "timestamp"`, args
	}
	return `SELECT * FROM events WHERE "timestamp" = ? UNION ALL SELECT * FROM (SELECT * FROM events` +
		strings.Replace(where, ">=", ">", 1) + ` ORDER BY "timestamp")`, append([]any{p.bounds[i-1]}, args...)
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

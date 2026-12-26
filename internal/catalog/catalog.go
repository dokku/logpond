// Package catalog provides access to the SQLite database that is the
// authoritative index of every segment Logpond knows about. Schema
// reference: PRD §10.2.
package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Catalog wraps a *sql.DB connection to the catalog file. All read-side
// helpers required by later phases hang off this type; write-side helpers
// will be added as their callers come online.
type Catalog struct {
	db *sql.DB
}

// Open opens (or creates) the catalog file at path and applies the
// supplied migrations in version order. Pass nil to use the package's
// CoreMigrations.
func Open(ctx context.Context, path string, migrations []Migration) (*Catalog, error) {
	dsn := buildDSN(path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("opening catalog %s: %w", path, err)
	}
	// modernc.org/sqlite's "sqlite" driver is single-writer; cap the pool
	// so concurrent writers serialize through the same connection rather
	// than racing the WAL.
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("pinging catalog: %w", err)
	}
	if migrations == nil {
		migrations = CoreMigrations()
	}
	if err := applyMigrations(ctx, db, migrations); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Catalog{db: db}, nil
}

// Close releases the underlying database handle.
func (c *Catalog) Close() error { return c.db.Close() }

// DB exposes the underlying *sql.DB for callers that need to compose
// transactions across catalog and other state.
func (c *Catalog) DB() *sql.DB { return c.db }

func buildDSN(path string) string {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "synchronous(NORMAL)")
	return "file:" + path + "?" + q.Encode()
}

// Segment is the read-side projection of the segments row. Write-side
// fields will be filled in as their producers come online in later
// phases; for now we keep enough of the schema to satisfy the read stubs.
type Segment struct {
	ID             string
	State          string
	TimeStart      time.Time
	TimeEnd        time.Time
	RowCount       int64
	SizeBytes      int64
	SizeCompressed sql.NullInt64
	LocalPath      sql.NullString
	S3URL          sql.NullString
	ArchiveRef     sql.NullString
	ManifestSHA256 sql.NullString
	ParquetSHA256  sql.NullString
	SourceNames    sql.NullString
	CreatedAt      time.Time
	SealedAt       sql.NullTime
	ArchivedAt     sql.NullTime
	RehydratedAt   sql.NullTime
	EvictAfter     sql.NullTime
	// WindowStart and WindowEnd are the segment's window (#231): the
	// time range its id names, fixed when the row is created. Lifecycle
	// decisions (retention's max_age and max_size order, archive keys,
	// the Segments list) use the window; TimeStart and TimeEnd are the
	// events' earliest and latest times once sealed, which search uses.
	// A row the startup backfill has not filled yet reads its time
	// bounds as its window, and WindowStored reports false for it.
	WindowStart time.Time
	WindowEnd   time.Time
	// SchemaVersion is the row schema of the segment's Parquet (#143);
	// NULL is version 1, see Schema. The three Bodies columns describe
	// the segment's bodies file and are NULL for a segment without one.
	SchemaVersion     sql.NullInt64
	BodiesSize        sql.NullInt64
	BodiesSHA256      sql.NullString
	BodiesWindowBytes sql.NullInt64

	// windowUnset is true when the row read had no stored window, so
	// WindowStart and WindowEnd are its time bounds.
	windowUnset bool
}

// WindowStored reports whether WindowStart and WindowEnd were stored
// in the catalog rather than taken from the time bounds of a row the
// startup backfill has not filled (#231). A Segment built in code
// reports true.
func (s Segment) WindowStored() bool { return !s.windowUnset }

const segmentColumns = `id, state, time_start, time_end, row_count, size_bytes, size_compressed,
        local_path, s3_url, archive_ref, manifest_sha256, parquet_sha256, source_names,
        created_at, sealed_at, archived_at, rehydrated_at, evict_after, window_start, window_end,
        schema_version, bodies_size, bodies_sha256, bodies_window_bytes`

// ListSegments returns every segment ordered by window start
// descending, then id descending, so a late segment sits next to its
// window (#231).
func (c *Catalog) ListSegments(ctx context.Context) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT `+segmentColumns+` FROM segments ORDER BY COALESCE(window_start, time_start) DESC, id DESC`)
	if err != nil {
		return nil, fmt.Errorf("listing segments: %w", err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// GetSegment returns the segment with the given id. Returns
// sql.ErrNoRows if no such segment exists.
func (c *Catalog) GetSegment(ctx context.Context, id string) (Segment, error) {
	row := c.db.QueryRowContext(ctx, `SELECT `+segmentColumns+` FROM segments WHERE id = ?`, id)
	return scanSegment(row)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanSegment(r rowScanner) (Segment, error) {
	var s Segment
	var ts, te, ws, we segmentTime
	err := r.Scan(
		&s.ID, &s.State, &ts, &te, &s.RowCount, &s.SizeBytes, &s.SizeCompressed,
		&s.LocalPath, &s.S3URL, &s.ArchiveRef, &s.ManifestSHA256, &s.ParquetSHA256, &s.SourceNames,
		&s.CreatedAt, &s.SealedAt, &s.ArchivedAt, &s.RehydratedAt, &s.EvictAfter, &ws, &we,
		&s.SchemaVersion, &s.BodiesSize, &s.BodiesSHA256, &s.BodiesWindowBytes,
	)
	if err != nil {
		return Segment{}, err
	}
	s.TimeStart, s.TimeEnd = ts.Time, te.Time
	// The window columns are selected as plain columns and the fallback
	// is done here: modernc.org/sqlite parses a TIMESTAMP only for a
	// column declared as one, so a COALESCE in the select list would
	// come back as text (#231).
	s.WindowStart, s.WindowEnd, s.windowUnset = s.TimeStart, s.TimeEnd, true
	if ws.Valid && we.Valid {
		s.WindowStart, s.WindowEnd, s.windowUnset = ws.Time.UTC(), we.Time.UTC(), false
	}
	return s, nil
}

// Segment lifecycle states recorded in segments.state. The values here
// mirror PRD §10.2's enumeration.
const (
	StateActive     = "active"
	StateSealed     = "sealed"
	StateArchived   = "archived"
	StateRehydrated = "rehydrated"
	StateLost       = "lost"
)

// InsertSegment writes a new segments row. State defaults to
// StateActive when empty; CreatedAt defaults to time.Now().UTC() when
// zero; a zero window defaults to the row's time bounds.
func (c *Catalog) InsertSegment(ctx context.Context, s Segment) error {
	if s.State == "" {
		s.State = StateActive
	}
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	if s.WindowStart.IsZero() || s.WindowEnd.IsZero() {
		s.WindowStart, s.WindowEnd = s.TimeStart, s.TimeEnd
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO segments(
        id, state, time_start, time_end, row_count, size_bytes, size_compressed,
        local_path, s3_url, archive_ref, manifest_sha256, parquet_sha256, source_names,
        created_at, sealed_at, archived_at, rehydrated_at, evict_after, window_start, window_end,
        schema_version, bodies_size, bodies_sha256, bodies_window_bytes
    ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		s.ID, s.State, catalogTime(s.TimeStart), catalogTime(s.TimeEnd), s.RowCount, s.SizeBytes, s.SizeCompressed,
		s.LocalPath, s.S3URL, s.ArchiveRef, s.ManifestSHA256, s.ParquetSHA256, s.SourceNames,
		s.CreatedAt.UTC(), s.SealedAt, s.ArchivedAt, s.RehydratedAt, s.EvictAfter,
		catalogTime(s.WindowStart), catalogTime(s.WindowEnd),
		s.SchemaVersion, s.BodiesSize, s.BodiesSHA256, s.BodiesWindowBytes,
	)
	if err != nil {
		return fmt.Errorf("inserting segment %s: %w", s.ID, err)
	}
	return nil
}

// UpdateSegmentState transitions a segment to newState and optionally
// updates the timestamp column that corresponds to the new state.
func (c *Catalog) UpdateSegmentState(ctx context.Context, id, newState string) error {
	now := time.Now().UTC()
	var col string
	switch newState {
	case StateSealed:
		col = "sealed_at"
	case StateArchived:
		col = "archived_at"
	case StateRehydrated:
		col = "rehydrated_at"
	}
	q := `UPDATE segments SET state = ?`
	args := []any{newState}
	if col != "" {
		q += `, ` + col + ` = ?`
		args = append(args, now)
	}
	q += ` WHERE id = ?`
	args = append(args, id)
	res, err := c.db.ExecContext(ctx, q, args...)
	if err != nil {
		return fmt.Errorf("updating segment %s state: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("segment %s not found", id)
	}
	return nil
}

// SealedSegmentUpdate captures the fields populated when an active
// segment finishes sealing into a Parquet file.
type SealedSegmentUpdate struct {
	RowCount       int64
	SizeBytes      int64
	SizeCompressed int64
	LocalPath      string
	ParquetSHA256  string
	SourceNames    string // JSON-encoded array per §10.2
	TimeStart      time.Time
	TimeEnd        time.Time
	// SchemaVersion is the Parquet's row schema version (#143); 0 and 1
	// leave the row's as it is.
	SchemaVersion int
	// Counts, when set, are the segment's events per minute and level
	// (#130). They are written in the same transaction as the row, and
	// only when they add up to RowCount and ParquetSHA256 is set.
	Counts *SegmentCounts
}

// sealCountsHook, when set by a test, runs in place of the counts
// insert of MarkSegmentSealed and its error is the insert's.
var sealCountsHook func() error

// MarkSegmentSealed updates an active segment row to the sealed state
// with the finalized size, checksum, and timing fields populated, and
// stores u.Counts with it. When only the counts insert fails, the seal
// is written again without them and a warning logged: counts never
// fail a seal (#130). A failed commit is returned as it is, since it
// may have committed.
func (c *Catalog) MarkSegmentSealed(ctx context.Context, id string, u SealedSegmentUpdate) error {
	if u.Counts == nil || u.ParquetSHA256 == "" || u.Counts.Total() != u.RowCount {
		return c.markSegmentSealed(ctx, id, u, false)
	}
	err := c.markSegmentSealed(ctx, id, u, true)
	var ce *countsInsertError
	if errors.As(err, &ce) {
		slog.Default().Warn("sealing segment: storing its per-minute counts failed; sealing it without them",
			"id", id, "err", ce.err)
		return c.markSegmentSealed(ctx, id, u, false)
	}
	return err
}

type countsInsertError struct{ err error }

func (e *countsInsertError) Error() string { return "storing segment counts: " + e.err.Error() }

func (c *Catalog) markSegmentSealed(ctx context.Context, id string, u SealedSegmentUpdate, withCounts bool) error {
	now := time.Now().UTC()
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("marking segment %s sealed: %w", id, err)
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE segments SET
        state = ?,
        time_start = ?,
        time_end = ?,
        row_count = ?,
        size_bytes = ?,
        size_compressed = ?,
        local_path = ?,
        parquet_sha256 = ?,
        source_names = ?,
        sealed_at = ?,
        schema_version = COALESCE(?, schema_version)
    WHERE id = ? AND state = ?`,
		StateSealed, catalogTime(u.TimeStart), catalogTime(u.TimeEnd), u.RowCount, u.SizeBytes,
		sql.NullInt64{Int64: u.SizeCompressed, Valid: u.SizeCompressed > 0},
		sql.NullString{String: u.LocalPath, Valid: u.LocalPath != ""},
		sql.NullString{String: u.ParquetSHA256, Valid: u.ParquetSHA256 != ""},
		sql.NullString{String: u.SourceNames, Valid: u.SourceNames != ""},
		now, sql.NullInt64{Int64: int64(u.SchemaVersion), Valid: u.SchemaVersion > 1}, id, StateActive,
	)
	if err != nil {
		return fmt.Errorf("marking segment %s sealed: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("marking segment %s sealed: %w", id, err)
	}
	if n == 0 {
		return fmt.Errorf("marking segment %s sealed: %w", id, ErrNotActive)
	}
	if withCounts {
		var cerr error
		if sealCountsHook != nil {
			cerr = sealCountsHook()
		} else {
			cerr = insertSealCounts(ctx, tx, id, u)
		}
		if cerr != nil {
			return &countsInsertError{err: cerr}
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("marking segment %s sealed: %w", id, err)
	}
	return nil
}

// ErrNotActive is what MarkSegmentSealed returns when the segment has no
// row or its row is not active: a seal never turns a lost, archived or
// rehydrated row back into sealed, nor registers a row that does not
// exist (#144).
var ErrNotActive = errors.New("no active catalog row")

// DeleteSegment removes a segments row. Used for crash recovery when a
// catalog entry points at a missing file (PRD §7.2).
func (c *Catalog) DeleteSegment(ctx context.Context, id string) error {
	_, err := c.db.ExecContext(ctx, `DELETE FROM segments WHERE id = ?`, id)
	return err
}

// SegmentsInRange returns segments whose [time_start, time_end]
// overlaps [from, to], ordered by time_start descending so callers
// can scan newest-first. Lost segments are excluded — their files are
// gone and no longer queryable.
func (c *Catalog) SegmentsInRange(ctx context.Context, from, to time.Time) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx, `
        SELECT `+segmentColumns+` FROM segments
        WHERE state != ?
          AND time_start <= ?
          AND time_end   >= ?
        ORDER BY time_start DESC`,
		StateLost, catalogTime(to), catalogTime(from),
	)
	if err != nil {
		return nil, fmt.Errorf("listing segments in range: %w", err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// SegmentsForSearch returns the segments SegmentsInRange returns plus
// every active one, each once, ordered by time_start descending. An
// active row keeps its window, but late events stored in it can lie
// outside that window; the executor selects active rows by the event
// times the segment manager tracks for them instead (#210).
func (c *Catalog) SegmentsForSearch(ctx context.Context, from, to time.Time) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx, `
        SELECT `+segmentColumns+` FROM segments
        WHERE state != ? AND time_start <= ? AND time_end >= ?
        UNION
        SELECT `+segmentColumns+` FROM segments
        WHERE state = ?
        ORDER BY time_start DESC`,
		StateLost, catalogTime(to), catalogTime(from), StateActive,
	)
	if err != nil {
		return nil, fmt.Errorf("listing segments for search: %w", err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ListSegmentsByState returns segments in the given state ordered by
// window start ascending, then id, so callers process them oldest
// window first (#231).
func (c *Catalog) ListSegmentsByState(ctx context.Context, state string) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT `+segmentColumns+` FROM segments WHERE state = ? ORDER BY COALESCE(window_start, time_start) ASC, id ASC`, state)
	if err != nil {
		return nil, fmt.Errorf("listing segments in state %s: %w", state, err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ListLocalSegments returns every segment whose local_path points at a
// file on disk, ordered oldest-first by window end, then id. These are
// the rows retention reasons about per PRD §7.8. It evicts under
// max_size in this order, so the window decides, not an event's time
// (#231).
func (c *Catalog) ListLocalSegments(ctx context.Context) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx, `
        SELECT `+segmentColumns+` FROM segments
        WHERE local_path IS NOT NULL AND local_path != ''
          AND state IN (?, ?, ?)
        ORDER BY COALESCE(window_end, time_end) ASC, id ASC`,
		StateSealed, StateArchived, StateRehydrated)
	if err != nil {
		return nil, fmt.Errorf("listing local segments: %w", err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ClearLocalFile transitions a segment to nextState and nulls out
// local_path. Retention uses this when it removes a segment's local
// Parquet (sealed → lost, rehydrated → archived, archived → archived).
func (c *Catalog) ClearLocalFile(ctx context.Context, id, nextState string) error {
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET state = ?, local_path = NULL, evict_after = NULL WHERE id = ?`,
		nextState, id)
	if err != nil {
		return fmt.Errorf("clearing local file for %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("segment %s not found", id)
	}
	return nil
}

// CustomFacetSourceConfig marks rows that originated from the static
// YAML config; CustomFacetSourceUI marks rows that the operator added
// at runtime via the Admin API.
const (
	CustomFacetSourceConfig = "config"
	CustomFacetSourceUI     = "ui"
)

// CustomFacet mirrors a row in the custom_facets table.
type CustomFacet struct {
	Name           string
	Field          string
	DisplayLabel   sql.NullString
	CardinalityCap sql.NullInt64
	ValueType      string
	Source         string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

const customFacetColumns = `name, field, display_label, cardinality_cap, value_type, source, created_at, updated_at`

// ListCustomFacets returns every row in the custom_facets table ordered
// by created_at ascending so the registry preserves insertion order.
func (c *Catalog) ListCustomFacets(ctx context.Context) ([]CustomFacet, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT `+customFacetColumns+` FROM custom_facets ORDER BY created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing custom facets: %w", err)
	}
	defer rows.Close()
	var out []CustomFacet
	for rows.Next() {
		f, err := scanCustomFacet(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// GetCustomFacet returns the row with the given name. Returns
// sql.ErrNoRows when no such facet exists.
func (c *Catalog) GetCustomFacet(ctx context.Context, name string) (CustomFacet, error) {
	row := c.db.QueryRowContext(ctx, `SELECT `+customFacetColumns+` FROM custom_facets WHERE name = ?`, name)
	return scanCustomFacet(row)
}

// InsertCustomFacet writes a new custom_facets row. CreatedAt and
// UpdatedAt default to time.Now().UTC() when zero.
func (c *Catalog) InsertCustomFacet(ctx context.Context, f CustomFacet) error {
	now := time.Now().UTC()
	if f.CreatedAt.IsZero() {
		f.CreatedAt = now
	}
	if f.UpdatedAt.IsZero() {
		f.UpdatedAt = now
	}
	if f.ValueType == "" {
		f.ValueType = "string"
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO custom_facets(
        name, field, display_label, cardinality_cap, value_type, source, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		f.Name, f.Field, f.DisplayLabel, f.CardinalityCap, f.ValueType, f.Source,
		f.CreatedAt.UTC(), f.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("inserting custom facet %s: %w", f.Name, err)
	}
	return nil
}

// CustomFacetUpdate carries patchable fields for a PATCH-style call.
// Nil pointers mean "leave the column unchanged".
type CustomFacetUpdate struct {
	DisplayLabel   *string
	CardinalityCap *int64
}

// UpdateCustomFacet applies u to the row named name. Returns
// sql.ErrNoRows when no such facet exists.
func (c *Catalog) UpdateCustomFacet(ctx context.Context, name string, u CustomFacetUpdate) (CustomFacet, error) {
	now := time.Now().UTC()
	setParts := []string{"updated_at = ?"}
	args := []any{now}
	if u.DisplayLabel != nil {
		setParts = append(setParts, "display_label = ?")
		args = append(args, sql.NullString{String: *u.DisplayLabel, Valid: *u.DisplayLabel != ""})
	}
	if u.CardinalityCap != nil {
		setParts = append(setParts, "cardinality_cap = ?")
		args = append(args, sql.NullInt64{Int64: *u.CardinalityCap, Valid: *u.CardinalityCap > 0})
	}
	args = append(args, name)
	q := `UPDATE custom_facets SET ` + strings.Join(setParts, ", ") + ` WHERE name = ?`
	res, err := c.db.ExecContext(ctx, q, args...)
	if err != nil {
		return CustomFacet{}, fmt.Errorf("updating custom facet %s: %w", name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return CustomFacet{}, err
	}
	if n == 0 {
		return CustomFacet{}, sql.ErrNoRows
	}
	return c.GetCustomFacet(ctx, name)
}

// DeleteCustomFacet removes the row named name. Returns false when no
// such facet exists.
func (c *Catalog) DeleteCustomFacet(ctx context.Context, name string) (bool, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM custom_facets WHERE name = ?`, name)
	if err != nil {
		return false, fmt.Errorf("deleting custom facet %s: %w", name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func scanCustomFacet(r rowScanner) (CustomFacet, error) {
	var f CustomFacet
	if err := r.Scan(&f.Name, &f.Field, &f.DisplayLabel, &f.CardinalityCap, &f.ValueType, &f.Source, &f.CreatedAt, &f.UpdatedAt); err != nil {
		return CustomFacet{}, err
	}
	return f, nil
}

// Job state values recorded in jobs.state.
const (
	JobStatePending   = "pending"
	JobStateRunning   = "running"
	JobStateCompleted = "completed"
	JobStateFailed    = "failed"
)

// Job mirrors a row in the jobs table (PRD §10.2).
type Job struct {
	ID           string
	Type         string
	State        string
	PayloadJSON  string
	ProgressJSON sql.NullString
	ScriptStdout sql.NullString
	ScriptStderr sql.NullString
	StartedAt    sql.NullTime
	FinishedAt   sql.NullTime
	ErrorJSON    sql.NullString
}

const jobColumns = `id, type, state, payload_json, progress_json,
        script_stdout, script_stderr, started_at, finished_at, error_json`

// InsertJob writes a new jobs row. StartedAt defaults to time.Now().UTC()
// when zero and the state is non-pending.
func (c *Catalog) InsertJob(ctx context.Context, j Job) error {
	_, err := c.db.ExecContext(ctx, `INSERT INTO jobs(
        id, type, state, payload_json, progress_json,
        script_stdout, script_stderr, started_at, finished_at, error_json
    ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		j.ID, j.Type, j.State, j.PayloadJSON, j.ProgressJSON,
		j.ScriptStdout, j.ScriptStderr, j.StartedAt, j.FinishedAt, j.ErrorJSON,
	)
	if err != nil {
		return fmt.Errorf("inserting job %s: %w", j.ID, err)
	}
	return nil
}

// GetJob returns the row with id. Returns sql.ErrNoRows when absent.
func (c *Catalog) GetJob(ctx context.Context, id string) (Job, error) {
	row := c.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, id)
	return scanJob(row)
}

// JobUpdate carries patchable fields for in-flight progress updates. Nil
// pointers leave their column unchanged.
type JobUpdate struct {
	State        *string
	ProgressJSON *string
	ScriptStdout *string
	ScriptStderr *string
	StartedAt    *time.Time
	FinishedAt   *time.Time
	ErrorJSON    *string
}

// UpdateJob applies u to the row with id. Returns sql.ErrNoRows when
// absent.
func (c *Catalog) UpdateJob(ctx context.Context, id string, u JobUpdate) error {
	setParts := []string{}
	args := []any{}
	if u.State != nil {
		setParts = append(setParts, "state = ?")
		args = append(args, *u.State)
	}
	if u.ProgressJSON != nil {
		setParts = append(setParts, "progress_json = ?")
		args = append(args, sql.NullString{String: *u.ProgressJSON, Valid: *u.ProgressJSON != ""})
	}
	if u.ScriptStdout != nil {
		setParts = append(setParts, "script_stdout = ?")
		args = append(args, sql.NullString{String: *u.ScriptStdout, Valid: *u.ScriptStdout != ""})
	}
	if u.ScriptStderr != nil {
		setParts = append(setParts, "script_stderr = ?")
		args = append(args, sql.NullString{String: *u.ScriptStderr, Valid: *u.ScriptStderr != ""})
	}
	if u.StartedAt != nil {
		setParts = append(setParts, "started_at = ?")
		args = append(args, u.StartedAt.UTC())
	}
	if u.FinishedAt != nil {
		setParts = append(setParts, "finished_at = ?")
		args = append(args, u.FinishedAt.UTC())
	}
	if u.ErrorJSON != nil {
		setParts = append(setParts, "error_json = ?")
		args = append(args, sql.NullString{String: *u.ErrorJSON, Valid: *u.ErrorJSON != ""})
	}
	if len(setParts) == 0 {
		return nil
	}
	args = append(args, id)
	res, err := c.db.ExecContext(ctx,
		`UPDATE jobs SET `+strings.Join(setParts, ", ")+` WHERE id = ?`, args...)
	if err != nil {
		return fmt.Errorf("updating job %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// DeleteJobsOlderThan removes completed/failed jobs whose finished_at is
// before cutoff. PRD §7.9: GC completed jobs after 7 days.
func (c *Catalog) DeleteJobsOlderThan(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := c.db.ExecContext(ctx,
		`DELETE FROM jobs WHERE state IN (?, ?) AND finished_at IS NOT NULL AND finished_at < ?`,
		JobStateCompleted, JobStateFailed, cutoff.UTC())
	if err != nil {
		return 0, fmt.Errorf("gc jobs: %w", err)
	}
	return res.RowsAffected()
}

func scanJob(r rowScanner) (Job, error) {
	var j Job
	if err := r.Scan(&j.ID, &j.Type, &j.State, &j.PayloadJSON, &j.ProgressJSON,
		&j.ScriptStdout, &j.ScriptStderr, &j.StartedAt, &j.FinishedAt, &j.ErrorJSON); err != nil {
		return Job{}, err
	}
	return j, nil
}

// ArchiveUpdate captures the catalog fields populated when a segment
// finishes archiving.
type ArchiveUpdate struct {
	S3URL          string
	ArchiveRef     string
	ManifestSHA256 string
	ParquetSHA256  string // optional - filled if the seal pass didn't record it
}

// MarkSegmentArchived records the archive outcome and transitions state
// to archived. Local files remain on disk; retention is responsible for
// later cleanup.
func (c *Catalog) MarkSegmentArchived(ctx context.Context, id string, u ArchiveUpdate) error {
	now := time.Now().UTC()
	setParts := []string{"state = ?", "archived_at = ?"}
	args := []any{StateArchived, now}
	if u.S3URL != "" {
		setParts = append(setParts, "s3_url = ?")
		args = append(args, sql.NullString{String: u.S3URL, Valid: true})
	}
	if u.ArchiveRef != "" {
		setParts = append(setParts, "archive_ref = ?")
		args = append(args, sql.NullString{String: u.ArchiveRef, Valid: true})
	}
	if u.ManifestSHA256 != "" {
		setParts = append(setParts, "manifest_sha256 = ?")
		args = append(args, sql.NullString{String: u.ManifestSHA256, Valid: true})
	}
	if u.ParquetSHA256 != "" {
		setParts = append(setParts, "parquet_sha256 = ?")
		args = append(args, sql.NullString{String: u.ParquetSHA256, Valid: true})
	}
	args = append(args, id)
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET `+strings.Join(setParts, ", ")+` WHERE id = ?`, args...)
	if err != nil {
		return fmt.Errorf("marking segment %s archived: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("segment %s not found", id)
	}
	return nil
}

// RehydrateUpdate captures the catalog fields populated when an archived
// segment is fetched back to the local rehydrated directory.
type RehydrateUpdate struct {
	LocalPath      string
	RowCount       int64
	SizeBytes      int64
	SizeCompressed int64
	ParquetSHA256  string
	SourceNames    string     // JSON-encoded array per §10.2
	EvictAfter     *time.Time // nil = persistent (never auto-evict)
	// SchemaVersion is the retrieved manifest's schema_version (#143);
	// it is written only when above 1.
	SchemaVersion int
}

// MarkSegmentRehydrated records the local file location and (optional)
// eviction timestamp for a segment fetched from archive. Sets state to
// rehydrated and updates rehydrated_at. Optional fields are only
// rewritten when non-zero.
func (c *Catalog) MarkSegmentRehydrated(ctx context.Context, id string, u RehydrateUpdate) error {
	now := time.Now().UTC()
	setParts := []string{"state = ?", "rehydrated_at = ?", "local_path = ?", "evict_after = ?"}
	args := []any{StateRehydrated, now,
		sql.NullString{String: u.LocalPath, Valid: u.LocalPath != ""},
		sql.NullTime{Time: derefTime(u.EvictAfter), Valid: u.EvictAfter != nil},
	}
	if u.RowCount > 0 {
		setParts = append(setParts, "row_count = ?")
		args = append(args, u.RowCount)
	}
	if u.SizeBytes > 0 {
		setParts = append(setParts, "size_bytes = ?")
		args = append(args, u.SizeBytes)
	}
	if u.SizeCompressed > 0 {
		setParts = append(setParts, "size_compressed = ?")
		args = append(args, sql.NullInt64{Int64: u.SizeCompressed, Valid: true})
	}
	if u.ParquetSHA256 != "" {
		setParts = append(setParts, "parquet_sha256 = ?")
		args = append(args, sql.NullString{String: u.ParquetSHA256, Valid: true})
	}
	if u.SourceNames != "" {
		setParts = append(setParts, "source_names = ?")
		args = append(args, sql.NullString{String: u.SourceNames, Valid: true})
	}
	if u.SchemaVersion > 1 {
		setParts = append(setParts, "schema_version = ?")
		args = append(args, u.SchemaVersion)
	}
	args = append(args, id)
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET `+strings.Join(setParts, ", ")+` WHERE id = ?`, args...)
	if err != nil {
		return fmt.Errorf("marking segment %s rehydrated: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("segment %s not found", id)
	}
	return nil
}

// SetEvictAfter updates only the evict_after column for a segment.
// Used when a rehydrate request matches a segment that's already local
// and only needs its TTL bumped.
func (c *Catalog) SetEvictAfter(ctx context.Context, id string, evictAfter *time.Time) error {
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET evict_after = ? WHERE id = ?`,
		sql.NullTime{Time: derefTime(evictAfter), Valid: evictAfter != nil}, id)
	if err != nil {
		return fmt.Errorf("setting evict_after for %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("segment %s not found", id)
	}
	return nil
}

// ListRehydratedSegments returns every segment currently in the
// rehydrated state, ordered oldest evict_after first so the eviction
// loop can short-circuit once a still-current row is encountered. Rows
// with evict_after=NULL (persistent) sort last.
func (c *Catalog) ListRehydratedSegments(ctx context.Context) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx, `
        SELECT `+segmentColumns+` FROM segments
        WHERE state = ?
        ORDER BY evict_after IS NULL, evict_after ASC`, StateRehydrated)
	if err != nil {
		return nil, fmt.Errorf("listing rehydrated segments: %w", err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ImportedSegment captures the inputs needed to register a newly
// sideloaded segment that has no prior catalog row.
type ImportedSegment struct {
	ID        string
	TimeStart time.Time
	TimeEnd   time.Time
	// WindowStart and WindowEnd default to the time bounds when zero;
	// callers take them from segments.ImportWindow (#231).
	WindowStart    time.Time
	WindowEnd      time.Time
	RowCount       int64
	SizeBytes      int64
	SizeCompressed int64
	LocalPath      string
	ParquetSHA256  string
	ManifestSHA256 string
	SourceNames    string // JSON-encoded
	EvictAfter     *time.Time
	// SchemaVersion is the manifest's schema_version (#143); 0 and 1
	// are both stored as NULL, which reads as version 1.
	SchemaVersion int
}

// InsertImportedSegment writes a rehydrated-state row for a sideloaded
// segment. Returns the inserted row.
func (c *Catalog) InsertImportedSegment(ctx context.Context, s ImportedSegment) error {
	now := time.Now().UTC()
	if s.WindowStart.IsZero() || s.WindowEnd.IsZero() {
		s.WindowStart, s.WindowEnd = s.TimeStart, s.TimeEnd
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO segments(
        id, state, time_start, time_end, row_count, size_bytes, size_compressed,
        local_path, s3_url, archive_ref, manifest_sha256, parquet_sha256, source_names,
        created_at, sealed_at, archived_at, rehydrated_at, evict_after, window_start, window_end,
        schema_version
    ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		s.ID, StateRehydrated, catalogTime(s.TimeStart), catalogTime(s.TimeEnd), s.RowCount, s.SizeBytes,
		sql.NullInt64{Int64: s.SizeCompressed, Valid: s.SizeCompressed > 0},
		sql.NullString{String: s.LocalPath, Valid: s.LocalPath != ""},
		sql.NullString{}, sql.NullString{},
		sql.NullString{String: s.ManifestSHA256, Valid: s.ManifestSHA256 != ""},
		sql.NullString{String: s.ParquetSHA256, Valid: s.ParquetSHA256 != ""},
		sql.NullString{String: s.SourceNames, Valid: s.SourceNames != ""},
		now, sql.NullTime{}, sql.NullTime{}, sql.NullTime{Time: now, Valid: true},
		sql.NullTime{Time: derefTime(s.EvictAfter), Valid: s.EvictAfter != nil},
		catalogTime(s.WindowStart), catalogTime(s.WindowEnd),
		sql.NullInt64{Int64: int64(s.SchemaVersion), Valid: s.SchemaVersion > 1},
	)
	if err != nil {
		return fmt.Errorf("inserting imported segment %s: %w", s.ID, err)
	}
	return nil
}

// SegmentsOverlapping returns all non-lost segments whose [time_start,
// time_end] interval intersects [from, to]. Mirrors SegmentsInRange but
// the name reads better in the sideload-overlap context.
func (c *Catalog) SegmentsOverlapping(ctx context.Context, from, to time.Time) ([]Segment, error) {
	return c.SegmentsInRange(ctx, from, to)
}

// ListArchivedSegments returns segments whose archive ref or s3 url is
// populated, ordered oldest-first.
func (c *Catalog) ListArchivedSegments(ctx context.Context) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx, `
        SELECT `+segmentColumns+` FROM segments
        WHERE (s3_url IS NOT NULL AND s3_url != '')
           OR (archive_ref IS NOT NULL AND archive_ref != '')
        ORDER BY time_end ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing archived segments: %w", err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// AppliedMigrations returns the versions recorded in the migrations
// table, in ascending order. Useful for diagnostics and tests.
func (c *Catalog) AppliedMigrations(ctx context.Context) ([]int, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT version FROM migrations ORDER BY version ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// ErrMigrationOutOfOrder is returned when a migration's version is not
// strictly greater than every applied version.
var ErrMigrationOutOfOrder = errors.New("migration out of order")

func derefTime(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

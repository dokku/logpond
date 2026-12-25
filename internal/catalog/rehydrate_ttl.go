package catalog

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// #156: race-safe updates of a rehydrated segment's time limit.
//
// Every method here binds evict_after as sql.NullTime in UTC, exactly as
// SetEvictAfter and MarkSegmentRehydrated do, so a value scanned from a
// row compares equal to the stored text. Never format these times by
// hand: a compare-and-set against a hand-formatted value never matches.

func nullTime(t *time.Time) sql.NullTime {
	return sql.NullTime{Time: derefTime(t), Valid: t != nil}
}

// CompareAndSetEvictAfter sets evict_after to after only if the segment
// is still rehydrated with a local path and its evict_after is still
// before (nil matches NULL, a persistent segment). It reports whether
// the row matched; false means it changed or is no longer rehydrated.
func (c *Catalog) CompareAndSetEvictAfter(ctx context.Context, id string, before, after *time.Time) (bool, error) {
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET evict_after = ?
		 WHERE id = ? AND state = ? AND local_path IS NOT NULL AND evict_after IS ?`,
		nullTime(after), id, StateRehydrated, nullTime(before))
	if err != nil {
		return false, fmt.Errorf("updating evict_after for %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// ClaimExpiredRehydrated moves a rehydrated segment to next (archived or
// lost) and clears its local path and evict_after, only if evict_after
// still holds the value the caller read. The caller decides in Go that
// read has passed; nothing is compared as time in SQL. A nil read never
// claims, so a pinned segment can't be claimed by accident.
func (c *Catalog) ClaimExpiredRehydrated(ctx context.Context, id string, read *time.Time, next string) (bool, error) {
	if read == nil {
		return false, nil
	}
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET state = ?, local_path = NULL, evict_after = NULL
		 WHERE id = ? AND state = ? AND evict_after IS ?`,
		next, id, StateRehydrated, nullTime(read))
	if err != nil {
		return false, fmt.Errorf("claiming %s for eviction: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// MarkSegmentRehydratedIfNot is MarkSegmentRehydrated guarded by
// state <> 'rehydrated': it reports false, changing nothing, when the
// segment is already rehydrated (or doesn't exist).
func (c *Catalog) MarkSegmentRehydratedIfNot(ctx context.Context, id string, u RehydrateUpdate) (bool, error) {
	setParts, args := rehydrateSet(u, true)
	args = append(args, id, StateRehydrated)
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET `+strings.Join(setParts, ", ")+` WHERE id = ? AND state <> ?`, args...)
	if err != nil {
		return false, fmt.Errorf("marking segment %s rehydrated: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// RestoreRehydratedFile records a re-downloaded file for a segment that
// is still rehydrated (its file had gone missing). It sets the local
// path and file fields only and leaves state and evict_after alone.
func (c *Catalog) RestoreRehydratedFile(ctx context.Context, id string, u RehydrateUpdate) (bool, error) {
	setParts, args := rehydrateSet(u, false)
	args = append(args, id, StateRehydrated)
	res, err := c.db.ExecContext(ctx,
		`UPDATE segments SET `+strings.Join(setParts, ", ")+` WHERE id = ? AND state = ?`, args...)
	if err != nil {
		return false, fmt.Errorf("restoring file of segment %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// rehydrateSet builds the SET list for a RehydrateUpdate. withState adds
// state, rehydrated_at and evict_after; without it only the file fields
// are written.
func rehydrateSet(u RehydrateUpdate, withState bool) ([]string, []any) {
	setParts := []string{"local_path = ?"}
	args := []any{sql.NullString{String: u.LocalPath, Valid: u.LocalPath != ""}}
	if withState {
		setParts = append(setParts, "state = ?", "rehydrated_at = ?", "evict_after = ?")
		args = append(args, StateRehydrated, time.Now().UTC(), nullTime(u.EvictAfter))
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
	return setParts, args
}

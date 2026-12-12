package catalog

import (
	"context"
	"fmt"
	"time"
)

// #231: a segment's lifecycle (retention, archive keys, the Segments
// list) follows its window, the time range its id names, while search
// follows its events' earliest and latest times, which a seal writes to
// time_start and time_end. The window is stored on its own.

// segmentWindowMigration adds the window columns. They are nullable: a
// row from before this migration is filled by BackfillSegmentWindows at
// startup, and until then reads its time bounds as its window.
func segmentWindowMigration() Migration {
	return Migration{
		Version: 9,
		Stmts: []string{
			`ALTER TABLE segments ADD COLUMN window_start TIMESTAMP`,
			`ALTER TABLE segments ADD COLUMN window_end TIMESTAMP`,
		},
	}
}

// WindowFunc returns the window segment id names, or false when the id
// does not name one (an imported segment from another tool).
type WindowFunc func(id string) (start, end time.Time, ok bool)

// BackfillSegmentWindows fills the window of every row that has none:
// from derive when the id names a window, else the row's time bounds.
// It touches only rows with no window, so it is cheap to run at every
// start, and fills rows an older Logpond inserted after a downgrade.
// It returns the number of rows filled.
func (c *Catalog) BackfillSegmentWindows(ctx context.Context, derive WindowFunc) (int, error) {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("backfilling segment windows: %w", err)
	}
	defer tx.Rollback()

	// The pool has one connection, held by tx: every statement uses tx,
	// and the ids are read and closed before the updates start.
	rows, err := tx.QueryContext(ctx, `SELECT id FROM segments WHERE window_start IS NULL OR window_end IS NULL`)
	if err != nil {
		return 0, fmt.Errorf("listing segments without a window: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	for _, id := range ids {
		start, end, ok := derive(id)
		if !ok {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE segments SET window_start = ?, window_end = ? WHERE id = ?`,
			start.UTC(), end.UTC(), id); err != nil {
			return 0, fmt.Errorf("setting the window of segment %s: %w", id, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE segments SET window_start = time_start, window_end = time_end
        WHERE window_start IS NULL OR window_end IS NULL`); err != nil {
		return 0, fmt.Errorf("setting the remaining windows: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("backfilling segment windows: %w", err)
	}
	return len(ids), nil
}

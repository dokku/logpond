package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// #321 changed what free text in a saved query matches. The first start
// after the upgrade logs each saved query whose results may differ, then
// writes this one-row marker so later starts don't log them again.

// freeTextCheckMigration adds the marker table.
func freeTextCheckMigration() Migration {
	return Migration{
		Version: 11,
		Stmts: []string{
			`CREATE TABLE free_text_check (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    checked_at TIMESTAMP NOT NULL
)`,
		},
	}
}

// FreeTextChecked reports whether the saved queries were checked for
// #321's free-text change.
func (c *Catalog) FreeTextChecked(ctx context.Context) (bool, error) {
	var at time.Time
	err := c.db.QueryRowContext(ctx, `SELECT checked_at FROM free_text_check WHERE id = 1`).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading the free-text check: %w", err)
	}
	return true, nil
}

// MarkFreeTextChecked records that the saved queries were checked.
func (c *Catalog) MarkFreeTextChecked(ctx context.Context, now time.Time) error {
	if _, err := c.db.ExecContext(ctx, `INSERT OR IGNORE INTO free_text_check(id, checked_at) VALUES (1, ?)`, now.UTC()); err != nil {
		return fmt.Errorf("recording the free-text check: %w", err)
	}
	return nil
}

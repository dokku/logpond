package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// One-time startup checks. A change to what stored queries mean is
// logged at the first start after the upgrade, and a row here keeps
// later starts from logging it again. The table is keyed by the check's
// name, so a later check needs no migration of its own. (#321's check
// came first and keeps its own table, free_text_check.)

// StartupCheckBodySplit is #143's check: saved queries whose free-text
// terms hold a `"` or a `\`.
const StartupCheckBodySplit = "body_split_free_text"

// startupChecksMigration adds the table.
func startupChecksMigration() Migration {
	return Migration{
		Version: 16,
		Stmts: []string{
			`CREATE TABLE startup_checks (
    name    TEXT PRIMARY KEY,
    done_at TIMESTAMP NOT NULL
)`,
		},
	}
}

// StartupCheckDone reports whether the one-time check name has run.
func (c *Catalog) StartupCheckDone(ctx context.Context, name string) (bool, error) {
	var at time.Time
	err := c.db.QueryRowContext(ctx, `SELECT done_at FROM startup_checks WHERE name = ?`, name).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading startup check %s: %w", name, err)
	}
	return true, nil
}

// MarkStartupCheckDone records that the one-time check name has run.
func (c *Catalog) MarkStartupCheckDone(ctx context.Context, name string, now time.Time) error {
	if _, err := c.db.ExecContext(ctx, `INSERT OR IGNORE INTO startup_checks(name, done_at) VALUES (?, ?)`, name, now.UTC()); err != nil {
		return fmt.Errorf("recording startup check %s: %w", name, err)
	}
	return nil
}

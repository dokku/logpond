package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// #158: retention policy values set from the Admin page or the API.
// Only those values live here; a value set in config is never written
// to the catalog. retention.Manager merges both (config wins).

// Fields of the retention policy a row can hold.
const (
	RetentionFieldMaxAge              = "max_age"
	RetentionFieldMaxSize             = "max_size"
	RetentionFieldArchiveBeforeDelete = "archive_before_delete"
)

// retentionSettingsMigration creates the retention_settings table: at
// most one row per field. value is NULL once the value was removed;
// rows are never deleted, so who last changed the policy, and when,
// survives a removal and a reset.
func retentionSettingsMigration() Migration {
	return Migration{
		Version: 13,
		Stmts: []string{
			`CREATE TABLE retention_settings (
    field      TEXT PRIMARY KEY CHECK (field IN ('max_age', 'max_size', 'archive_before_delete')),
    value      TEXT,
    updated_at TIMESTAMP NOT NULL,
    updated_by TEXT NOT NULL DEFAULT ''
)`,
		},
	}
}

// RetentionSetting mirrors a row in the retention_settings table.
type RetentionSetting struct {
	Field string
	// Value is the stored value in the config's syntax ("14d", "20GB",
	// "true"); not Valid means no value is stored.
	Value     sql.NullString
	UpdatedAt time.Time
	// UpdatedBy is the actor's name when the row last changed, for
	// display; the audit log is the record.
	UpdatedBy string
}

// ListRetentionSettings returns every row, by field.
func (c *Catalog) ListRetentionSettings(ctx context.Context) ([]RetentionSetting, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT field, value, updated_at, updated_by FROM retention_settings ORDER BY field ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing retention settings: %w", err)
	}
	defer rows.Close()
	out := []RetentionSetting{}
	for rows.Next() {
		var r RetentionSetting
		if err := rows.Scan(&r.Field, &r.Value, &r.UpdatedAt, &r.UpdatedBy); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// SetRetentionSettings stores the given values in one transaction. A
// setting whose Value is not Valid removes that field's value. Only
// fields whose value changes are written, so a save that changes
// nothing leaves updated_at and updated_by alone. It returns the fields
// written. A zero UpdatedAt means now.
func (c *Catalog) SetRetentionSettings(ctx context.Context, settings []RetentionSetting) ([]string, error) {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("storing retention settings: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var written []string
	for _, s := range settings {
		var cur sql.NullString
		err := tx.QueryRowContext(ctx, `SELECT value FROM retention_settings WHERE field = ?`, s.Field).Scan(&cur)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if !s.Value.Valid {
				continue
			}
		case err != nil:
			return nil, fmt.Errorf("storing retention setting %s: %w", s.Field, err)
		case cur == s.Value:
			continue
		}
		at := s.UpdatedAt
		if at.IsZero() {
			at = time.Now()
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO retention_settings(field, value, updated_at, updated_by) VALUES (?, ?, ?, ?)
ON CONFLICT(field) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at, updated_by = excluded.updated_by`,
			s.Field, s.Value, at.UTC(), s.UpdatedBy); err != nil {
			return nil, fmt.Errorf("storing retention setting %s: %w", s.Field, err)
		}
		written = append(written, s.Field)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("storing retention settings: %w", err)
	}
	return written, nil
}

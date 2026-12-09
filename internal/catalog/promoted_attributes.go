package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// #154: promoted attributes managed from the UI and API. Only those
// rows live here; config-file promotions are never written to the
// catalog. promote.Registry merges both lists (config wins).

// promotedAttributesMigration creates the promoted_attributes table.
// The key is COLLATE NOCASE so attributes.Region and attributes.region
// can't both be stored: case-only differences are one field.
func promotedAttributesMigration() Migration {
	return Migration{
		Version: 6,
		Stmts: []string{
			`CREATE TABLE promoted_attributes (
    field      TEXT NOT NULL PRIMARY KEY COLLATE NOCASE,
    type       TEXT NOT NULL CHECK (type IN ('string', 'number', 'bool')),
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)`,
		},
	}
}

// ErrPromotedAttributeExists is returned by InsertPromotedAttribute when
// the field (compared ignoring case) is already stored.
var ErrPromotedAttributeExists = errors.New("promoted attribute exists")

// PromotedAttribute mirrors a row in the promoted_attributes table.
type PromotedAttribute struct {
	Field     string
	Type      string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// ListPromotedAttributes returns every row ordered by created_at, then
// field.
func (c *Catalog) ListPromotedAttributes(ctx context.Context) ([]PromotedAttribute, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT field, type, created_at, updated_at FROM promoted_attributes ORDER BY created_at ASC, field ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing promoted attributes: %w", err)
	}
	defer rows.Close()
	out := []PromotedAttribute{}
	for rows.Next() {
		var p PromotedAttribute
		if err := rows.Scan(&p.Field, &p.Type, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// GetPromotedAttribute returns the row for field, matched ignoring
// case, and false when there is none.
func (c *Catalog) GetPromotedAttribute(ctx context.Context, field string) (PromotedAttribute, bool, error) {
	var p PromotedAttribute
	err := c.db.QueryRowContext(ctx, `SELECT field, type, created_at, updated_at FROM promoted_attributes WHERE field = ?`, field).
		Scan(&p.Field, &p.Type, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return PromotedAttribute{}, false, nil
	}
	if err != nil {
		return PromotedAttribute{}, false, fmt.Errorf("loading promoted attribute %s: %w", field, err)
	}
	return p, true, nil
}

// InsertPromotedAttribute writes a new row. Zero timestamps default to
// now. Returns ErrPromotedAttributeExists on a key clash.
func (c *Catalog) InsertPromotedAttribute(ctx context.Context, p PromotedAttribute) error {
	now := time.Now().UTC()
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now
	}
	if p.UpdatedAt.IsZero() {
		p.UpdatedAt = p.CreatedAt
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO promoted_attributes(field, type, created_at, updated_at) VALUES (?, ?, ?, ?)`,
		p.Field, p.Type, p.CreatedAt.UTC(), p.UpdatedAt.UTC())
	if err != nil {
		if strings.Contains(err.Error(), "promoted_attributes.field") {
			return ErrPromotedAttributeExists
		}
		return fmt.Errorf("inserting promoted attribute %s: %w", p.Field, err)
	}
	return nil
}

// UpdatePromotedAttributeType sets the type and updated_at of the row
// for field (ignoring case). Returns sql.ErrNoRows when there is none.
func (c *Catalog) UpdatePromotedAttributeType(ctx context.Context, field, typ string, updatedAt time.Time) error {
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	res, err := c.db.ExecContext(ctx, `UPDATE promoted_attributes SET type = ?, updated_at = ? WHERE field = ?`, typ, updatedAt.UTC(), field)
	if err != nil {
		return fmt.Errorf("updating promoted attribute %s: %w", field, err)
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

// DeletePromotedAttribute removes the row for field (ignoring case).
// Returns false when there is none.
func (c *Catalog) DeletePromotedAttribute(ctx context.Context, field string) (bool, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM promoted_attributes WHERE field = ?`, field)
	if err != nil {
		return false, fmt.Errorf("deleting promoted attribute %s: %w", field, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

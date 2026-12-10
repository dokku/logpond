package catalog

import (
	"context"
	"fmt"
	"time"
)

// #155: caps for the built-in facets set from the UI or API. Only those
// values live here; a cap set in config is never written to the
// catalog. facets.Registry merges both (config wins).

// builtinFacetCapsMigration creates the builtin_facet_caps table: one
// row per built-in facet with a UI cap. The set of names is checked by
// the facets registry, so a new built-in needs no migration.
func builtinFacetCapsMigration() Migration {
	return Migration{
		Version: 8,
		Stmts: []string{
			`CREATE TABLE builtin_facet_caps (
    name       TEXT PRIMARY KEY,
    cap        INTEGER NOT NULL CHECK (cap > 0),
    updated_at TIMESTAMP NOT NULL
)`,
		},
	}
}

// BuiltinFacetCap mirrors a row in the builtin_facet_caps table.
type BuiltinFacetCap struct {
	Name      string
	Cap       int
	UpdatedAt time.Time
}

// ListBuiltinFacetCaps returns every stored built-in cap, by name.
func (c *Catalog) ListBuiltinFacetCaps(ctx context.Context) ([]BuiltinFacetCap, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT name, cap, updated_at FROM builtin_facet_caps ORDER BY name ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing built-in facet caps: %w", err)
	}
	defer rows.Close()
	out := []BuiltinFacetCap{}
	for rows.Next() {
		var b BuiltinFacetCap
		if err := rows.Scan(&b.Name, &b.Cap, &b.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// SetBuiltinFacetCap stores cap for the built-in facet name, replacing
// any earlier value. A zero updatedAt means now.
func (c *Catalog) SetBuiltinFacetCap(ctx context.Context, name string, cap int, updatedAt time.Time) error {
	if updatedAt.IsZero() {
		updatedAt = time.Now()
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO builtin_facet_caps(name, cap, updated_at) VALUES (?, ?, ?)
ON CONFLICT(name) DO UPDATE SET cap = excluded.cap, updated_at = excluded.updated_at`,
		name, cap, updatedAt.UTC())
	if err != nil {
		return fmt.Errorf("storing built-in facet cap %s: %w", name, err)
	}
	return nil
}

// DeleteBuiltinFacetCap removes the stored cap for name. It returns
// false when there was none.
func (c *Catalog) DeleteBuiltinFacetCap(ctx context.Context, name string) (bool, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM builtin_facet_caps WHERE name = ?`, name)
	if err != nil {
		return false, fmt.Errorf("deleting built-in facet cap %s: %w", name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

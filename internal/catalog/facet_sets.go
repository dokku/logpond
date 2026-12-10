package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// #79: saved facet sets. A set is a named sidebar layout: which facets
// are shown, in what order, and which start expanded (PRD §7.4.4).

// facetSetsMigration creates the facet_sets table. facets_json holds the
// ordered list of entries, each {"name": ..., "expanded": ...}, as the
// JSON text the API validated.
func facetSetsMigration() Migration {
	return Migration{
		Version: 3,
		Stmts: []string{
			`CREATE TABLE facet_sets (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL UNIQUE,
    facets_json TEXT NOT NULL,
    created_at  TIMESTAMP NOT NULL,
    updated_at  TIMESTAMP NOT NULL
)`,
		},
	}
}

// ErrFacetSetNameTaken is returned when another facet set already uses
// the name (409 on collision, PRD §13.28).
var ErrFacetSetNameTaken = errors.New("facet set name taken")

// ErrFacetSetNotFound is returned by UpdateFacetSet when no set has
// the id.
var ErrFacetSetNotFound = errors.New("facet set not found")

// FacetSet mirrors a row in the facet_sets table.
type FacetSet struct {
	ID         string
	Name       string
	FacetsJSON string
	CreatedAt  time.Time
	UpdatedAt  time.Time
	// CreatedBy is the creating user's id (#157); empty when unknown.
	CreatedBy string
}

// ListFacetSets returns every facet set ordered by name, ignoring case.
func (c *Catalog) ListFacetSets(ctx context.Context) ([]FacetSet, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT id, name, facets_json, created_at, updated_at, COALESCE(created_by, '') FROM facet_sets ORDER BY name COLLATE NOCASE ASC, name ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing facet sets: %w", err)
	}
	defer rows.Close()
	out := []FacetSet{}
	for rows.Next() {
		var s FacetSet
		if err := rows.Scan(&s.ID, &s.Name, &s.FacetsJSON, &s.CreatedAt, &s.UpdatedAt, &s.CreatedBy); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// GetFacetSet returns the set with the given id, and false when there
// is none.
func (c *Catalog) GetFacetSet(ctx context.Context, id string) (FacetSet, bool, error) {
	var s FacetSet
	err := c.db.QueryRowContext(ctx, `SELECT id, name, facets_json, created_at, updated_at, COALESCE(created_by, '') FROM facet_sets WHERE id = ?`, id).
		Scan(&s.ID, &s.Name, &s.FacetsJSON, &s.CreatedAt, &s.UpdatedAt, &s.CreatedBy)
	if errors.Is(err, sql.ErrNoRows) {
		return FacetSet{}, false, nil
	}
	if err != nil {
		return FacetSet{}, false, fmt.Errorf("loading facet set %s: %w", id, err)
	}
	return s, true, nil
}

// InsertFacetSet writes a new row. Zero timestamps default to now.
func (c *Catalog) InsertFacetSet(ctx context.Context, s FacetSet) error {
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = s.CreatedAt
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO facet_sets(id, name, facets_json, created_at, updated_at, created_by) VALUES (?, ?, ?, ?, ?, ?)`,
		s.ID, s.Name, s.FacetsJSON, s.CreatedAt.UTC(), s.UpdatedAt.UTC(), nullString(s.CreatedBy))
	if err != nil {
		if isFacetSetNameConflict(err) {
			return ErrFacetSetNameTaken
		}
		return fmt.Errorf("inserting facet set %s: %w", s.Name, err)
	}
	return nil
}

// UpdateFacetSet replaces the name, facets and updated_at of the row
// with s.ID. Returns ErrFacetSetNotFound or ErrFacetSetNameTaken.
func (c *Catalog) UpdateFacetSet(ctx context.Context, s FacetSet) error {
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = time.Now().UTC()
	}
	res, err := c.db.ExecContext(ctx, `UPDATE facet_sets SET name = ?, facets_json = ?, updated_at = ? WHERE id = ?`,
		s.Name, s.FacetsJSON, s.UpdatedAt.UTC(), s.ID)
	if err != nil {
		if isFacetSetNameConflict(err) {
			return ErrFacetSetNameTaken
		}
		return fmt.Errorf("updating facet set %s: %w", s.ID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrFacetSetNotFound
	}
	return nil
}

// DeleteFacetSet removes the row with the given id. Returns false when
// no such set exists.
func (c *Catalog) DeleteFacetSet(ctx context.Context, id string) (bool, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM facet_sets WHERE id = ?`, id)
	if err != nil {
		return false, fmt.Errorf("deleting facet set %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func isFacetSetNameConflict(err error) bool {
	return strings.Contains(err.Error(), "facet_sets.name")
}

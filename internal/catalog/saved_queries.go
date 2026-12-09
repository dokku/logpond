package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrSavedQueryNameTaken is returned by InsertSavedQuery when another
// saved query already uses the name (PRD §13.13, 409 on collision).
var ErrSavedQueryNameTaken = errors.New("saved query name taken")

// SavedQuery mirrors a row in the saved_queries table. QueryJSON is the
// stored query object, kept as the JSON text the API received.
type SavedQuery struct {
	ID        string
	Name      string
	QueryJSON string
	CreatedAt time.Time
	// CreatedBy is the creating user's id (#157); empty when unknown
	// (made before v7 or with auth off).
	CreatedBy string
}

// ListSavedQueries returns every saved query ordered by name, ignoring
// case, so a picker lists them alphabetically.
func (c *Catalog) ListSavedQueries(ctx context.Context) ([]SavedQuery, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT id, name, query_json, created_at, COALESCE(created_by, '') FROM saved_queries ORDER BY name COLLATE NOCASE ASC, name ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing saved queries: %w", err)
	}
	defer rows.Close()
	out := []SavedQuery{}
	for rows.Next() {
		var q SavedQuery
		if err := rows.Scan(&q.ID, &q.Name, &q.QueryJSON, &q.CreatedAt, &q.CreatedBy); err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

// InsertSavedQuery writes a new saved_queries row. CreatedAt defaults
// to time.Now().UTC() when zero. Returns ErrSavedQueryNameTaken when
// the name is already in use.
func (c *Catalog) InsertSavedQuery(ctx context.Context, q SavedQuery) error {
	if q.CreatedAt.IsZero() {
		q.CreatedAt = time.Now().UTC()
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO saved_queries(id, name, query_json, created_at, created_by) VALUES (?, ?, ?, ?, ?)`,
		q.ID, q.Name, q.QueryJSON, q.CreatedAt.UTC(), nullString(q.CreatedBy))
	if err != nil {
		if strings.Contains(err.Error(), "saved_queries.name") {
			return ErrSavedQueryNameTaken
		}
		return fmt.Errorf("inserting saved query %s: %w", q.Name, err)
	}
	return nil
}

// DeleteSavedQuery removes the row with the given id. Returns false
// when no such saved query exists.
func (c *Catalog) DeleteSavedQuery(ctx context.Context, id string) (bool, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM saved_queries WHERE id = ?`, id)
	if err != nil {
		return false, fmt.Errorf("deleting saved query %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

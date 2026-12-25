package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// #159: extraction rules set from the Sources tab and the API. Each row
// is one saved version of a source's whole UI rule set; the highest
// revision is the one in effect. The registry (internal/extraction)
// keeps a bounded number of rows per source.

// ErrExtractStale: the source's current revision isn't the one the
// writer expected, so someone else saved first.
var ErrExtractStale = errors.New("extraction rules changed since they were read")

func sourceExtractMigration() Migration {
	return Migration{
		Version: 14,
		Stmts: []string{
			`CREATE TABLE source_extract_versions (
    source        TEXT NOT NULL,
    revision      INTEGER NOT NULL,
    fields_json   TEXT NOT NULL,
    action        TEXT NOT NULL,
    restored_from INTEGER,
    created_at    TIMESTAMP NOT NULL,
    created_by    TEXT,
    PRIMARY KEY (source, revision)
)`,
		},
	}
}

// SourceExtractVersion mirrors a source_extract_versions row, with the
// saver's name joined from users ("deleted user" when the account is
// gone, "" when there was none).
type SourceExtractVersion struct {
	Source        string
	Revision      int
	FieldsJSON    string
	Action        string // save, restore, reset
	RestoredFrom  int    // 0 when not a restore
	CreatedAt     time.Time
	CreatedBy     string
	CreatedByName string
}

// ListSourceExtractVersions returns every kept version, by source and
// then newest first.
func (c *Catalog) ListSourceExtractVersions(ctx context.Context) ([]SourceExtractVersion, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT v.source, v.revision, v.fields_json, v.action, COALESCE(v.restored_from, 0),
v.created_at, COALESCE(v.created_by, ''),
CASE WHEN v.created_by IS NULL THEN '' ELSE COALESCE(u.username, 'deleted user') END
FROM source_extract_versions v LEFT JOIN users u ON u.id = v.created_by
ORDER BY v.source, v.revision DESC`)
	if err != nil {
		return nil, fmt.Errorf("listing source extraction versions: %w", err)
	}
	defer rows.Close()
	out := []SourceExtractVersion{}
	for rows.Next() {
		var v SourceExtractVersion
		if err := rows.Scan(&v.Source, &v.Revision, &v.FieldsJSON, &v.Action, &v.RestoredFrom, &v.CreatedAt, &v.CreatedBy, &v.CreatedByName); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// AppendSourceExtractVersion stores v as revision expect+1 of its
// source and drops the rows older than the newest keep. The revision
// check and the insert share one transaction; when the source's current
// revision isn't expect it returns ErrExtractStale and writes nothing.
// v.Revision is ignored. It returns the stored row.
func (c *Catalog) AppendSourceExtractVersion(ctx context.Context, v SourceExtractVersion, expect, keep int) (SourceExtractVersion, error) {
	v.Revision = expect + 1
	v.CreatedAt = ts(v.CreatedAt)
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		var cur int
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM source_extract_versions WHERE source = ?`, v.Source).Scan(&cur); err != nil {
			return err
		}
		if cur != expect {
			return ErrExtractStale
		}
		var restored, by any
		if v.RestoredFrom > 0 {
			restored = v.RestoredFrom
		}
		if v.CreatedBy != "" {
			by = v.CreatedBy
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO source_extract_versions (source, revision, fields_json, action, restored_from, created_at, created_by)
VALUES (?, ?, ?, ?, ?, ?, ?)`, v.Source, v.Revision, v.FieldsJSON, v.Action, restored, v.CreatedAt, by); err != nil {
			if isUniqueErr(err, "source_extract_versions") {
				return ErrExtractStale
			}
			return err
		}
		if keep > 0 {
			if _, err := tx.ExecContext(ctx, `DELETE FROM source_extract_versions WHERE source = ? AND revision <= ?`, v.Source, v.Revision-keep); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrExtractStale) {
			return SourceExtractVersion{}, ErrExtractStale
		}
		return SourceExtractVersion{}, fmt.Errorf("storing source extraction version: %w", err)
	}
	return v, nil
}

// DeleteSourceExtract removes every version of a source and returns how
// many rows went.
func (c *Catalog) DeleteSourceExtract(ctx context.Context, source string) (int, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM source_extract_versions WHERE source = ?`, source)
	if err != nil {
		return 0, fmt.Errorf("deleting source extraction versions: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

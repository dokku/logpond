package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// #160: ingest tokens managed from the Sources tab and the API, the
// per-source "Require a token" switch, and the last use of config and
// env tokens. Tokens are stored as sha256 hashes; the secret is never
// written. Config-file and env tokens are never stored here, only their
// last use, keyed by an 8-hex fingerprint.

// MaxActiveIngestTokens caps a source's active (not revoked) UI tokens.
const MaxActiveIngestTokens = 50

// ErrIngestTokenNotFound: no token with that id.
var ErrIngestTokenNotFound = errors.New("ingest token not found")

func ingestTokensMigration() Migration {
	return Migration{
		Version: 12,
		Stmts: []string{
			`CREATE TABLE ingest_tokens (
    id           TEXT PRIMARY KEY,
    source       TEXT NOT NULL,
    label        TEXT NOT NULL,
    token_hash   TEXT NOT NULL UNIQUE,
    prefix       TEXT NOT NULL,
    created_at   TIMESTAMP NOT NULL,
    created_by   TEXT,
    last_used_at TIMESTAMP,
    revoked_at   TIMESTAMP,
    revoked_by   TEXT
)`,
			`CREATE UNIQUE INDEX ingest_tokens_active_label ON ingest_tokens(source, label) WHERE revoked_at IS NULL`,
			`CREATE TABLE ingest_source_settings (
    source        TEXT PRIMARY KEY,
    require_token INTEGER NOT NULL DEFAULT 0,
    updated_at    TIMESTAMP NOT NULL,
    updated_by    TEXT
)`,
			`CREATE TABLE ingest_token_usage (
    source       TEXT NOT NULL,
    fingerprint  TEXT NOT NULL,
    last_used_at TIMESTAMP NOT NULL,
    PRIMARY KEY (source, fingerprint)
)`,
		},
	}
}

// IngestToken mirrors an ingest_tokens row, with the creator's and the
// revoker's names joined from users ("deleted user" when the account is
// gone, "" when there was none).
type IngestToken struct {
	ID            string
	Source        string
	Label         string
	TokenHash     string
	Prefix        string
	CreatedAt     time.Time
	CreatedBy     string
	CreatedByName string
	LastUsedAt    sql.NullTime
	RevokedAt     sql.NullTime
	RevokedBy     string
	RevokedByName string
}

// Active reports whether the token is not revoked.
func (t IngestToken) Active() bool { return !t.RevokedAt.Valid }

// ts is the stored form of every time this file writes: whole seconds in
// UTC. modernc stores TIMESTAMP as text, so comparisons and max() are
// only right when every value has the same shape.
func ts(t time.Time) time.Time { return time.Unix(t.Unix(), 0).UTC() }

const ingestTokenColumns = `t.id, t.source, t.label, t.token_hash, t.prefix, t.created_at, COALESCE(t.created_by, ''),
CASE WHEN t.created_by IS NULL THEN '' ELSE COALESCE(cu.username, 'deleted user') END,
t.last_used_at, t.revoked_at, COALESCE(t.revoked_by, ''),
CASE WHEN t.revoked_by IS NULL THEN '' ELSE COALESCE(ru.username, 'deleted user') END`

const ingestTokenFrom = ` FROM ingest_tokens t LEFT JOIN users cu ON cu.id = t.created_by LEFT JOIN users ru ON ru.id = t.revoked_by`

func scanIngestToken(t *IngestToken) []any {
	return []any{&t.ID, &t.Source, &t.Label, &t.TokenHash, &t.Prefix, &t.CreatedAt, &t.CreatedBy, &t.CreatedByName,
		&t.LastUsedAt, &t.RevokedAt, &t.RevokedBy, &t.RevokedByName}
}

// ListIngestTokens returns every ingest token, revoked ones included,
// oldest first.
func (c *Catalog) ListIngestTokens(ctx context.Context) ([]IngestToken, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT `+ingestTokenColumns+ingestTokenFrom+` ORDER BY t.created_at, t.id`)
	if err != nil {
		return nil, fmt.Errorf("listing ingest tokens: %w", err)
	}
	defer rows.Close()
	out := []IngestToken{}
	for rows.Next() {
		var t IngestToken
		if err := rows.Scan(scanIngestToken(&t)...); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// GetIngestToken returns one token, or ErrIngestTokenNotFound.
func (c *Catalog) GetIngestToken(ctx context.Context, id string) (IngestToken, error) {
	var t IngestToken
	err := c.db.QueryRowContext(ctx, `SELECT `+ingestTokenColumns+ingestTokenFrom+` WHERE t.id = ?`, id).Scan(scanIngestToken(&t)...)
	if errors.Is(err, sql.ErrNoRows) {
		return IngestToken{}, ErrIngestTokenNotFound
	}
	return t, err
}

func countActiveIngestTokens(ctx context.Context, tx *sql.Tx, source string) (int, error) {
	var n int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM ingest_tokens WHERE source = ? AND revoked_at IS NULL`, source).Scan(&n)
	return n, err
}

func labelConflict(err error) bool {
	return isUniqueErr(err, "ingest_tokens.source") || isUniqueErr(err, "ingest_tokens.label")
}

// CreateIngestToken inserts a token. The active count and the insert
// share one transaction, so concurrent creates can't pass maxActive.
// Returns ErrTokenLimit or ErrTokenConflict (the label is taken by an
// active token of the source).
func (c *Catalog) CreateIngestToken(ctx context.Context, t IngestToken, maxActive int) error {
	return c.withTx(ctx, func(tx *sql.Tx) error {
		n, err := countActiveIngestTokens(ctx, tx, t.Source)
		if err != nil {
			return err
		}
		if n >= maxActive {
			return ErrTokenLimit
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO ingest_tokens(id, source, label, token_hash, prefix, created_at, created_by)
VALUES (?, ?, ?, ?, ?, ?, ?)`, t.ID, t.Source, t.Label, t.TokenHash, t.Prefix, ts(t.CreatedAt), nullString(t.CreatedBy))
		if labelConflict(err) {
			return ErrTokenConflict
		}
		if err != nil {
			return fmt.Errorf("creating ingest token: %w", err)
		}
		return nil
	})
}

func affected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrIngestTokenNotFound
	}
	return nil
}

// RenameIngestToken sets an active token's label. Returns
// ErrIngestTokenNotFound when no active token has the id.
func (c *Catalog) RenameIngestToken(ctx context.Context, id, label string) error {
	res, err := c.db.ExecContext(ctx, `UPDATE ingest_tokens SET label = ? WHERE id = ? AND revoked_at IS NULL`, label, id)
	if labelConflict(err) {
		return ErrTokenConflict
	}
	return affected(res, err)
}

// RevokeIngestToken marks an active token revoked.
func (c *Catalog) RevokeIngestToken(ctx context.Context, id string, at time.Time, by string) error {
	res, err := c.db.ExecContext(ctx, `UPDATE ingest_tokens SET revoked_at = ?, revoked_by = ? WHERE id = ? AND revoked_at IS NULL`,
		ts(at), nullString(by), id)
	return affected(res, err)
}

// RestoreIngestToken makes a revoked token active again, checking the
// source's active count in the same transaction.
func (c *Catalog) RestoreIngestToken(ctx context.Context, id string, maxActive int) error {
	return c.withTx(ctx, func(tx *sql.Tx) error {
		var source string
		err := tx.QueryRowContext(ctx, `SELECT source FROM ingest_tokens WHERE id = ? AND revoked_at IS NOT NULL`, id).Scan(&source)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrIngestTokenNotFound
		}
		if err != nil {
			return err
		}
		n, err := countActiveIngestTokens(ctx, tx, source)
		if err != nil {
			return err
		}
		if n >= maxActive {
			return ErrTokenLimit
		}
		_, err = tx.ExecContext(ctx, `UPDATE ingest_tokens SET revoked_at = NULL, revoked_by = NULL WHERE id = ?`, id)
		if labelConflict(err) {
			return ErrTokenConflict
		}
		return err
	})
}

// DeleteIngestToken removes a token for good.
func (c *Catalog) DeleteIngestToken(ctx context.Context, id string) error {
	res, err := c.db.ExecContext(ctx, `DELETE FROM ingest_tokens WHERE id = ?`, id)
	return affected(res, err)
}

// PurgeRevokedIngestTokens deletes the tokens revoked before `before`
// and returns them.
func (c *Catalog) PurgeRevokedIngestTokens(ctx context.Context, before time.Time) ([]IngestToken, error) {
	var out []IngestToken
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT `+ingestTokenColumns+ingestTokenFrom+` WHERE t.revoked_at IS NOT NULL AND t.revoked_at < ?`, ts(before))
		if err != nil {
			return err
		}
		for rows.Next() {
			var t IngestToken
			if err := rows.Scan(scanIngestToken(&t)...); err != nil {
				rows.Close()
				return err
			}
			out = append(out, t)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, t := range out {
			if _, err := tx.ExecContext(ctx, `DELETE FROM ingest_tokens WHERE id = ?`, t.ID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("purging revoked ingest tokens: %w", err)
	}
	return out, nil
}

// ListIngestSourceSettings returns require_token by source.
func (c *Catalog) ListIngestSourceSettings(ctx context.Context) (map[string]bool, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT source, require_token FROM ingest_source_settings`)
	if err != nil {
		return nil, fmt.Errorf("listing ingest source settings: %w", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var s string
		var on bool
		if err := rows.Scan(&s, &on); err != nil {
			return nil, err
		}
		out[s] = on
	}
	return out, rows.Err()
}

// SetIngestSourceRequire stores a source's "Require a token" switch.
func (c *Catalog) SetIngestSourceRequire(ctx context.Context, source string, on bool, at time.Time, by string) error {
	_, err := c.db.ExecContext(ctx, `INSERT INTO ingest_source_settings(source, require_token, updated_at, updated_by) VALUES (?, ?, ?, ?)
ON CONFLICT(source) DO UPDATE SET require_token = excluded.require_token, updated_at = excluded.updated_at, updated_by = excluded.updated_by`,
		source, on, ts(at), nullString(by))
	if err != nil {
		return fmt.Errorf("storing require_token for %s: %w", source, err)
	}
	return nil
}

// IngestTokenTouch is one UI token's last use.
type IngestTokenTouch struct {
	ID string
	At time.Time
}

// IngestUsageTouch is one config or env token's last use.
type IngestUsageTouch struct {
	Source, Fingerprint string
	At                  time.Time
}

// TouchIngestTokens writes UI tokens' last use in one transaction,
// never moving a stored time backwards.
func (c *Catalog) TouchIngestTokens(ctx context.Context, touches []IngestTokenTouch) error {
	if len(touches) == 0 {
		return nil
	}
	return c.withTx(ctx, func(tx *sql.Tx) error {
		for _, t := range touches {
			at := ts(t.At)
			if _, err := tx.ExecContext(ctx, `UPDATE ingest_tokens SET last_used_at = ? WHERE id = ? AND (last_used_at IS NULL OR last_used_at < ?)`,
				at, t.ID, at); err != nil {
				return err
			}
		}
		return nil
	})
}

// TouchIngestTokenUsage upserts config and env tokens' last use in one
// transaction, keeping the later time.
func (c *Catalog) TouchIngestTokenUsage(ctx context.Context, touches []IngestUsageTouch) error {
	if len(touches) == 0 {
		return nil
	}
	return c.withTx(ctx, func(tx *sql.Tx) error {
		for _, t := range touches {
			if _, err := tx.ExecContext(ctx, `INSERT INTO ingest_token_usage(source, fingerprint, last_used_at) VALUES (?, ?, ?)
ON CONFLICT(source, fingerprint) DO UPDATE SET last_used_at = max(last_used_at, excluded.last_used_at)`,
				t.Source, t.Fingerprint, ts(t.At)); err != nil {
				return err
			}
		}
		return nil
	})
}

// IngestUsage is one ingest_token_usage row.
type IngestUsage struct {
	Source, Fingerprint string
	LastUsedAt          time.Time
}

// ListIngestTokenUsage returns every usage row.
func (c *Catalog) ListIngestTokenUsage(ctx context.Context) ([]IngestUsage, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT source, fingerprint, last_used_at FROM ingest_token_usage`)
	if err != nil {
		return nil, fmt.Errorf("listing ingest token usage: %w", err)
	}
	defer rows.Close()
	var out []IngestUsage
	for rows.Next() {
		var u IngestUsage
		if err := rows.Scan(&u.Source, &u.Fingerprint, &u.LastUsedAt); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// PurgeIngestTokenUsage deletes usage rows last used before `before`
// for which keep returns false (tokens no longer in config).
func (c *Catalog) PurgeIngestTokenUsage(ctx context.Context, keep func(source, fingerprint string) bool, before time.Time) error {
	rows, err := c.ListIngestTokenUsage(ctx)
	if err != nil {
		return err
	}
	cut := ts(before)
	return c.withTx(ctx, func(tx *sql.Tx) error {
		for _, u := range rows {
			if keep(u.Source, u.Fingerprint) || !u.LastUsedAt.Before(cut) {
				continue
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM ingest_token_usage WHERE source = ? AND fingerprint = ?`, u.Source, u.Fingerprint); err != nil {
				return err
			}
		}
		return nil
	})
}

package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// #157: users, sessions, API tokens, the session signing secret and the
// audit log, plus creator columns on user-made content.

func authMigration() Migration {
	return Migration{
		Version: 7,
		Stmts: []string{
			`CREATE TABLE users (
    id                   TEXT PRIMARY KEY,
    username             TEXT NOT NULL UNIQUE COLLATE NOCASE,
    kind                 TEXT NOT NULL,
    source               TEXT NOT NULL,
    role                 TEXT NOT NULL,
    password_hash        TEXT,
    must_change_password INTEGER NOT NULL DEFAULT 0,
    disabled             INTEGER NOT NULL DEFAULT 0,
    proxy_group_admin    INTEGER NOT NULL DEFAULT 0,
    created_at           TIMESTAMP NOT NULL,
    created_by           TEXT,
    created_via          TEXT NOT NULL,
    updated_at           TIMESTAMP NOT NULL,
    password_changed_at  TIMESTAMP,
    last_seen_at         TIMESTAMP
)`,
			`CREATE TABLE sessions (
    id_hash             TEXT PRIMARY KEY,
    user_id             TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at          TIMESTAMP NOT NULL,
    last_seen_at        TIMESTAMP NOT NULL,
    expires_at          TIMESTAMP NOT NULL,
    absolute_expires_at TIMESTAMP NOT NULL
)`,
			`CREATE INDEX idx_sessions_user ON sessions(user_id)`,
			`CREATE INDEX idx_sessions_expires ON sessions(expires_at)`,
			`CREATE TABLE api_tokens (
    id           TEXT PRIMARY KEY,
    user_id      TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name         TEXT NOT NULL,
    token_hash   TEXT NOT NULL UNIQUE,
    prefix       TEXT NOT NULL,
    read_only    INTEGER NOT NULL DEFAULT 0,
    created_at   TIMESTAMP NOT NULL,
    created_by   TEXT,
    last_used_at TIMESTAMP,
    UNIQUE(user_id, name)
)`,
			`CREATE TABLE auth_secrets (
    name       TEXT PRIMARY KEY,
    value      BLOB NOT NULL,
    created_at TIMESTAMP NOT NULL
)`,
			`CREATE TABLE audit_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    at            TIMESTAMP NOT NULL,
    actor_user_id TEXT,
    actor_name    TEXT NOT NULL,
    actor_kind    TEXT NOT NULL,
    auth_method   TEXT NOT NULL,
    token_name    TEXT,
    client_ip     TEXT,
    action        TEXT NOT NULL,
    outcome       TEXT NOT NULL,
    target_type   TEXT,
    target_id     TEXT,
    target_name   TEXT,
    request       TEXT,
    details_json  TEXT,
    status        INTEGER,
    error_code    TEXT,
    repeat_count  INTEGER NOT NULL DEFAULT 1,
    last_at       TIMESTAMP
)`,
			`CREATE INDEX idx_audit_at ON audit_events(at)`,
			`CREATE INDEX idx_audit_actor ON audit_events(actor_user_id, at)`,
			`CREATE INDEX idx_audit_action ON audit_events(action, at)`,
			`CREATE INDEX idx_audit_outcome ON audit_events(outcome, at)`,
			// A plain user id with no FK, so the creator survives user
			// deletion and "deleted user" differs from "unknown".
			`ALTER TABLE saved_queries ADD COLUMN created_by TEXT`,
			`ALTER TABLE saved_query_alerts ADD COLUMN created_by TEXT`,
			`ALTER TABLE facet_sets ADD COLUMN created_by TEXT`,
		},
	}
}

// User kinds, sources, roles and creation paths.
const (
	UserKindPerson  = "person"
	UserKindService = "service"

	UserSourceBuiltin = "builtin"
	UserSourceProxy   = "proxy"
	UserSourceService = "service"

	RoleViewer = "viewer"
	RoleAdmin  = "admin"

	CreatedViaAdmin     = "admin"
	CreatedViaBootstrap = "bootstrap"
	CreatedViaProxy     = "proxy"
)

// Per-user caps.
const (
	MaxSessionsPerUser = 50
	MaxTokensPerUser   = 50
)

var (
	// ErrUserConflict: another user already has the name (any case).
	ErrUserConflict = errors.New("username taken")
	// ErrUserNotFound: no user has the id.
	ErrUserNotFound = errors.New("user not found")
	// ErrLastAdmin: the change would leave no enabled person admin.
	ErrLastAdmin = errors.New("last enabled admin")
	// ErrTokenConflict: the owner already has a token with the name.
	ErrTokenConflict = errors.New("token name taken")
	// ErrTokenLimit: the owner already has MaxTokensPerUser tokens.
	ErrTokenLimit = errors.New("token limit reached")
	// ErrServiceAccountName: the name belongs to a service account.
	ErrServiceAccountName = errors.New("name belongs to a service account")
)

// User mirrors a users row, plus token aggregates from ListUsers.
type User struct {
	ID                 string
	Username           string
	Kind               string
	Source             string
	Role               string
	PasswordHash       string
	MustChangePassword bool
	Disabled           bool
	ProxyGroupAdmin    bool
	CreatedAt          time.Time
	CreatedBy          string
	CreatedVia         string
	UpdatedAt          time.Time
	PasswordChangedAt  sql.NullTime
	LastSeenAt         sql.NullTime

	TokenCount       int
	TokensLastUsedAt sql.NullTime
}

const userColumns = `u.id, u.username, u.kind, u.source, u.role, COALESCE(u.password_hash, ''), u.must_change_password,
        u.disabled, u.proxy_group_admin, u.created_at, COALESCE(u.created_by, ''), u.created_via, u.updated_at,
        u.password_changed_at, u.last_seen_at`

func scanUserInto(u *User) []any {
	return []any{&u.ID, &u.Username, &u.Kind, &u.Source, &u.Role, &u.PasswordHash, &u.MustChangePassword,
		&u.Disabled, &u.ProxyGroupAdmin, &u.CreatedAt, &u.CreatedBy, &u.CreatedVia, &u.UpdatedAt,
		&u.PasswordChangedAt, &u.LastSeenAt}
}

func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func isUniqueErr(err error, col string) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE") && strings.Contains(err.Error(), col)
}

// CreateUser inserts a user. Zero timestamps default to now.
func (c *Catalog) CreateUser(ctx context.Context, u User) error {
	now := time.Now().UTC()
	if u.CreatedAt.IsZero() {
		u.CreatedAt = now
	}
	if u.UpdatedAt.IsZero() {
		u.UpdatedAt = u.CreatedAt
	}
	var pwAt any
	if u.PasswordHash != "" {
		pwAt = u.CreatedAt.UTC()
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO users(id, username, kind, source, role, password_hash,
    must_change_password, disabled, created_at, created_by, created_via, updated_at, password_changed_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		u.ID, u.Username, u.Kind, u.Source, u.Role, nullString(u.PasswordHash), u.MustChangePassword, u.Disabled,
		u.CreatedAt.UTC(), nullString(u.CreatedBy), u.CreatedVia, u.UpdatedAt.UTC(), pwAt)
	if isUniqueErr(err, "users.username") {
		return ErrUserConflict
	}
	if err != nil {
		return fmt.Errorf("creating user %s: %w", u.Username, err)
	}
	return nil
}

// GetUser returns the user with the id, or ErrUserNotFound.
func (c *Catalog) GetUser(ctx context.Context, id string) (User, error) {
	return c.getUser(ctx, c.db, `u.id = ?`, id)
}

// GetUserByName returns the user with the name (any case), or
// ErrUserNotFound.
func (c *Catalog) GetUserByName(ctx context.Context, name string) (User, error) {
	return c.getUser(ctx, c.db, `u.username = ?`, name)
}

type queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (c *Catalog) getUser(ctx context.Context, q queryer, where string, arg any) (User, error) {
	var u User
	err := q.QueryRowContext(ctx, `SELECT `+userColumns+` FROM users u WHERE `+where, arg).Scan(scanUserInto(&u)...)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, ErrUserNotFound
	}
	if err != nil {
		return User{}, fmt.Errorf("loading user: %w", err)
	}
	return u, nil
}

// ListUsers returns every user ordered by name, with token counts and
// the latest token use.
func (c *Catalog) ListUsers(ctx context.Context) ([]User, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT `+userColumns+`,
    (SELECT COUNT(*) FROM api_tokens t WHERE t.user_id = u.id),
    (SELECT MAX(t.last_used_at) FROM api_tokens t WHERE t.user_id = u.id)
FROM users u ORDER BY u.username COLLATE NOCASE ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing users: %w", err)
	}
	defer rows.Close()
	out := []User{}
	for rows.Next() {
		var u User
		var lastUsed sql.NullString
		dest := append(scanUserInto(&u), &u.TokenCount, &lastUsed)
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		u.TokensLastUsedAt = parseNullTime(lastUsed)
		out = append(out, u)
	}
	return out, rows.Err()
}

// parseNullTime parses a timestamp that came back as text (an aggregate
// such as MAX loses the column's declared type).
func parseNullTime(s sql.NullString) sql.NullTime {
	if !s.Valid || s.String == "" {
		return sql.NullTime{}
	}
	for _, layout := range []string{"2006-01-02 15:04:05.999999999-07:00", "2006-01-02 15:04:05.999999999 -0700 MST", time.RFC3339Nano, "2006-01-02T15:04:05.999999999-07:00", "2006-01-02 15:04:05"} {
		if t, err := time.Parse(layout, s.String); err == nil {
			return sql.NullTime{Time: t.UTC(), Valid: true}
		}
	}
	return sql.NullTime{}
}

// countEnabledAdmins counts enabled person admins; service accounts
// don't count, since they can't sign in.
func countEnabledAdmins(ctx context.Context, q queryer, excludeID string) (int, error) {
	var n int
	err := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE kind = 'person' AND role = 'admin' AND disabled = 0 AND id != ?`, excludeID).Scan(&n)
	return n, err
}

// CountEnabledAdmins returns the number of enabled person admins.
func (c *Catalog) CountEnabledAdmins(ctx context.Context) (int, error) {
	return countEnabledAdmins(ctx, c.db, "")
}

// withTx runs fn in a transaction.
func (c *Catalog) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// wouldLoseLastAdmin reports whether removing u's enabled person admin
// status leaves no enabled person admin.
func wouldLoseLastAdmin(ctx context.Context, tx *sql.Tx, u User) (bool, error) {
	if u.Kind != UserKindPerson || u.Role != RoleAdmin || u.Disabled {
		return false, nil
	}
	n, err := countEnabledAdmins(ctx, tx, u.ID)
	return n == 0, err
}

// UpdateUserRole sets a user's stored role. Returns ErrLastAdmin when it
// would demote the last enabled person admin.
func (c *Catalog) UpdateUserRole(ctx context.Context, id, role string) (User, error) {
	var out User
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		u, err := c.getUser(ctx, tx, `u.id = ?`, id)
		if err != nil {
			return err
		}
		if role != RoleAdmin {
			if lose, err := wouldLoseLastAdmin(ctx, tx, u); err != nil {
				return err
			} else if lose {
				return ErrLastAdmin
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE users SET role = ?, updated_at = ? WHERE id = ?`, role, time.Now().UTC(), id); err != nil {
			return err
		}
		u.Role = role
		out = u
		return nil
	})
	return out, err
}

// SetUserDisabled disables or enables a user. Disabling deletes the
// user's sessions in the same transaction and returns their hashes, so
// the caller can cancel live streams. Returns ErrLastAdmin when it would
// disable the last enabled person admin.
func (c *Catalog) SetUserDisabled(ctx context.Context, id string, disabled bool) (User, []string, error) {
	var out User
	var hashes []string
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		u, err := c.getUser(ctx, tx, `u.id = ?`, id)
		if err != nil {
			return err
		}
		if disabled {
			if lose, err := wouldLoseLastAdmin(ctx, tx, u); err != nil {
				return err
			} else if lose {
				return ErrLastAdmin
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE users SET disabled = ?, updated_at = ? WHERE id = ?`, disabled, time.Now().UTC(), id); err != nil {
			return err
		}
		if disabled {
			if hashes, err = deleteSessionsTx(ctx, tx, id, ""); err != nil {
				return err
			}
		}
		u.Disabled = disabled
		out = u
		return nil
	})
	return out, hashes, err
}

// SetUserPassword stores a new password hash and must-change flag, and
// deletes the user's sessions except keepHash (empty deletes all). It
// returns the deleted session hashes.
func (c *Catalog) SetUserPassword(ctx context.Context, id, hash string, mustChange bool, keepHash string) ([]string, error) {
	var hashes []string
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UTC()
		res, err := tx.ExecContext(ctx, `UPDATE users SET password_hash = ?, must_change_password = ?, password_changed_at = ?, updated_at = ? WHERE id = ?`,
			hash, mustChange, now, now, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrUserNotFound
		}
		hashes, err = deleteSessionsTx(ctx, tx, id, keepHash)
		return err
	})
	return hashes, err
}

// DeleteUser removes a user; sessions and tokens go by cascade. It
// returns the deleted session hashes and token ids, so the caller can
// cancel live streams. Returns ErrLastAdmin for the last enabled person
// admin.
func (c *Catalog) DeleteUser(ctx context.Context, id string) (User, []string, []string, error) {
	var out User
	var hashes, tokenIDs []string
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		u, err := c.getUser(ctx, tx, `u.id = ?`, id)
		if err != nil {
			return err
		}
		if lose, err := wouldLoseLastAdmin(ctx, tx, u); err != nil {
			return err
		} else if lose {
			return ErrLastAdmin
		}
		if hashes, err = deleteSessionsTx(ctx, tx, id, ""); err != nil {
			return err
		}
		if tokenIDs, err = deleteTokensTx(ctx, tx, id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM users WHERE id = ?`, id); err != nil {
			return err
		}
		out = u
		return nil
	})
	return out, hashes, tokenIDs, err
}

// UsernamesByID maps each id that still resolves to its username.
func (c *Catalog) UsernamesByID(ctx context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	uniq := map[string]bool{}
	var args []any
	for _, id := range ids {
		if id == "" || uniq[id] {
			continue
		}
		uniq[id] = true
		args = append(args, id)
	}
	if len(args) == 0 {
		return out, nil
	}
	rows, err := c.db.QueryContext(ctx, `SELECT id, username FROM users WHERE id IN (?`+strings.Repeat(",?", len(args)-1)+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("resolving usernames: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		out[id] = name
	}
	return out, rows.Err()
}

// CreatedCounts is what a user made, for the delete dialog.
type CreatedCounts struct {
	SavedQueries, Alerts, FacetSets int
}

// CountCreatedBy counts the saved queries, alerts and facet sets a user
// created.
func (c *Catalog) CountCreatedBy(ctx context.Context, userID string) (CreatedCounts, error) {
	var out CreatedCounts
	err := c.db.QueryRowContext(ctx, `SELECT
    (SELECT COUNT(*) FROM saved_queries WHERE created_by = ?),
    (SELECT COUNT(*) FROM saved_query_alerts WHERE created_by = ?),
    (SELECT COUNT(*) FROM facet_sets WHERE created_by = ?)`, userID, userID, userID).
		Scan(&out.SavedQueries, &out.Alerts, &out.FacetSets)
	return out, err
}

// TouchUserSeen records a user's last activity and, when groupAdmin is
// non-nil, their last seen admin-group membership.
func (c *Catalog) TouchUserSeen(ctx context.Context, id string, at time.Time, groupAdmin *bool) error {
	var err error
	if groupAdmin != nil {
		_, err = c.db.ExecContext(ctx, `UPDATE users SET last_seen_at = ?, proxy_group_admin = ? WHERE id = ?`, at.UTC(), *groupAdmin, id)
	} else {
		_, err = c.db.ExecContext(ctx, `UPDATE users SET last_seen_at = ? WHERE id = ?`, at.UTC(), id)
	}
	return err
}

// EnsureProxyUser returns the user with the name, creating a proxy
// viewer when there is none. created reports whether it was created.
func (c *Catalog) EnsureProxyUser(ctx context.Context, id, name string) (User, bool, error) {
	u, err := c.GetUserByName(ctx, name)
	if err == nil {
		return u, false, nil
	}
	if !errors.Is(err, ErrUserNotFound) {
		return User{}, false, err
	}
	nu := User{ID: id, Username: name, Kind: UserKindPerson, Source: UserSourceProxy, Role: RoleViewer, CreatedVia: CreatedViaProxy}
	err = c.CreateUser(ctx, nu)
	if errors.Is(err, ErrUserConflict) {
		// Lost a race with another request creating the same name.
		u, err := c.GetUserByName(ctx, name)
		return u, false, err
	}
	if err != nil {
		return User{}, false, err
	}
	u, err = c.GetUser(ctx, id)
	return u, err == nil, err
}

// BootstrapResult says what BootstrapAdmin did.
type BootstrapResult struct {
	Created       bool
	Recovered     bool
	Converted     bool // a proxy user became a built-in person
	RevokedTokens int
	User          User
}

// BootstrapAdmin creates name as a built-in admin with the password
// hash and must-change set, or promotes, enables and resets the
// existing built-in or proxy person with that name. A recovered
// disabled account's tokens are revoked. Returns ErrServiceAccountName
// when the name is a service account.
func (c *Catalog) BootstrapAdmin(ctx context.Context, newID, name, hash string) (BootstrapResult, error) {
	var res BootstrapResult
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UTC()
		u, err := c.getUser(ctx, tx, `u.username = ?`, name)
		if errors.Is(err, ErrUserNotFound) {
			_, err := tx.ExecContext(ctx, `INSERT INTO users(id, username, kind, source, role, password_hash,
    must_change_password, disabled, created_at, created_via, updated_at, password_changed_at)
VALUES (?, ?, 'person', 'builtin', 'admin', ?, 1, 0, ?, 'bootstrap', ?, ?)`, newID, name, hash, now, now, now)
			if err != nil {
				return err
			}
			res.Created = true
			res.User, err = c.getUser(ctx, tx, `u.id = ?`, newID)
			return err
		}
		if err != nil {
			return err
		}
		if u.Kind == UserKindService {
			return ErrServiceAccountName
		}
		if u.Disabled {
			ids, err := deleteTokensTx(ctx, tx, u.ID)
			if err != nil {
				return err
			}
			res.RevokedTokens = len(ids)
		}
		res.Converted = u.Source == UserSourceProxy
		if _, err := tx.ExecContext(ctx, `UPDATE users SET source = 'builtin', role = 'admin', disabled = 0,
    password_hash = ?, must_change_password = 1, password_changed_at = ?, updated_at = ? WHERE id = ?`, hash, now, now, u.ID); err != nil {
			return err
		}
		if _, err := deleteSessionsTx(ctx, tx, u.ID, ""); err != nil {
			return err
		}
		res.Recovered = true
		res.User, err = c.getUser(ctx, tx, `u.id = ?`, u.ID)
		return err
	})
	return res, err
}

// Session mirrors a sessions row.
type Session struct {
	IDHash            string
	UserID            string
	CreatedAt         time.Time
	LastSeenAt        time.Time
	ExpiresAt         time.Time
	AbsoluteExpiresAt time.Time
}

// CreateSession inserts a session. When the user already has
// MaxSessionsPerUser sessions, the oldest are deleted in the same
// transaction; their hashes are returned so the caller can cancel their
// streams.
func (c *Catalog) CreateSession(ctx context.Context, s Session) ([]string, error) {
	var evicted []string
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO sessions(id_hash, user_id, created_at, last_seen_at, expires_at, absolute_expires_at)
VALUES (?, ?, ?, ?, ?, ?)`, s.IDHash, s.UserID, s.CreatedAt.UTC(), s.LastSeenAt.UTC(), s.ExpiresAt.UTC(), s.AbsoluteExpiresAt.UTC()); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT id_hash FROM sessions WHERE user_id = ? ORDER BY created_at DESC, id_hash LIMIT -1 OFFSET ?`, s.UserID, MaxSessionsPerUser)
		if err != nil {
			return err
		}
		for rows.Next() {
			var h string
			if err := rows.Scan(&h); err != nil {
				rows.Close()
				return err
			}
			evicted = append(evicted, h)
		}
		rows.Close()
		for _, h := range evicted {
			if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE id_hash = ?`, h); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("creating session: %w", err)
	}
	return evicted, nil
}

// LookupSession returns a session and its user, or ErrUserNotFound when
// there is no such session.
func (c *Catalog) LookupSession(ctx context.Context, idHash string) (Session, User, error) {
	var s Session
	var u User
	dest := append([]any{&s.IDHash, &s.UserID, &s.CreatedAt, &s.LastSeenAt, &s.ExpiresAt, &s.AbsoluteExpiresAt}, scanUserInto(&u)...)
	err := c.db.QueryRowContext(ctx, `SELECT s.id_hash, s.user_id, s.created_at, s.last_seen_at, s.expires_at, s.absolute_expires_at, `+userColumns+`
FROM sessions s JOIN users u ON u.id = s.user_id WHERE s.id_hash = ?`, idHash).Scan(dest...)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, User{}, ErrUserNotFound
	}
	if err != nil {
		return Session{}, User{}, fmt.Errorf("looking up session: %w", err)
	}
	return s, u, nil
}

// SessionExists reports whether a session is still present and not past
// its expiry, for the live-tail re-check.
func (c *Catalog) SessionExists(ctx context.Context, idHash string, now time.Time) (bool, error) {
	var n int
	err := c.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE id_hash = ? AND expires_at > ?`, idHash, now.UTC()).Scan(&n)
	return n > 0, err
}

// TouchSession slides a session's expiry, and the user's last_seen_at.
func (c *Catalog) TouchSession(ctx context.Context, idHash, userID string, lastSeen, expires time.Time) error {
	if _, err := c.db.ExecContext(ctx, `UPDATE sessions SET last_seen_at = ?, expires_at = ? WHERE id_hash = ?`, lastSeen.UTC(), expires.UTC(), idHash); err != nil {
		return err
	}
	_, err := c.db.ExecContext(ctx, `UPDATE users SET last_seen_at = ? WHERE id = ?`, lastSeen.UTC(), userID)
	return err
}

// DeleteSession removes one session.
func (c *Catalog) DeleteSession(ctx context.Context, idHash string) error {
	_, err := c.db.ExecContext(ctx, `DELETE FROM sessions WHERE id_hash = ?`, idHash)
	return err
}

// DeleteUserSessions removes a user's sessions except exceptHash and
// returns the deleted hashes.
func (c *Catalog) DeleteUserSessions(ctx context.Context, userID, exceptHash string) ([]string, error) {
	var out []string
	err := c.withTx(ctx, func(tx *sql.Tx) error {
		var err error
		out, err = deleteSessionsTx(ctx, tx, userID, exceptHash)
		return err
	})
	return out, err
}

func deleteSessionsTx(ctx context.Context, tx *sql.Tx, userID, exceptHash string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id_hash FROM sessions WHERE user_id = ? AND id_hash != ?`, userID, exceptHash)
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, h)
	}
	rows.Close()
	if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE user_id = ? AND id_hash != ?`, userID, exceptHash); err != nil {
		return nil, err
	}
	return out, nil
}

func deleteTokensTx(ctx context.Context, tx *sql.Tx, userID string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id FROM api_tokens WHERE user_id = ?`, userID)
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, id)
	}
	rows.Close()
	if _, err := tx.ExecContext(ctx, `DELETE FROM api_tokens WHERE user_id = ?`, userID); err != nil {
		return nil, err
	}
	return out, nil
}

// DeleteExpiredSessions removes sessions past their expiry.
func (c *Catalog) DeleteExpiredSessions(ctx context.Context, now time.Time) (int64, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM sessions WHERE expires_at <= ?`, now.UTC())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// APIToken mirrors an api_tokens row.
type APIToken struct {
	ID         string
	UserID     string
	Name       string
	TokenHash  string
	Prefix     string
	ReadOnly   bool
	CreatedAt  time.Time
	CreatedBy  string
	LastUsedAt sql.NullTime
}

// CreateAPIToken inserts a token. The count and the insert share one
// transaction, so concurrent creates can't pass MaxTokensPerUser.
func (c *Catalog) CreateAPIToken(ctx context.Context, t APIToken) error {
	if t.CreatedAt.IsZero() {
		t.CreatedAt = time.Now().UTC()
	}
	return c.withTx(ctx, func(tx *sql.Tx) error {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM api_tokens WHERE user_id = ?`, t.UserID).Scan(&n); err != nil {
			return err
		}
		if n >= MaxTokensPerUser {
			return ErrTokenLimit
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO api_tokens(id, user_id, name, token_hash, prefix, read_only, created_at, created_by)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, t.ID, t.UserID, t.Name, t.TokenHash, t.Prefix, t.ReadOnly, t.CreatedAt.UTC(), nullString(t.CreatedBy))
		if isUniqueErr(err, "api_tokens.user_id") || isUniqueErr(err, "api_tokens.name") {
			return ErrTokenConflict
		}
		return err
	})
}

const tokenColumns = `t.id, t.user_id, t.name, t.token_hash, t.prefix, t.read_only, t.created_at, COALESCE(t.created_by, ''), t.last_used_at`

func scanTokenInto(t *APIToken) []any {
	return []any{&t.ID, &t.UserID, &t.Name, &t.TokenHash, &t.Prefix, &t.ReadOnly, &t.CreatedAt, &t.CreatedBy, &t.LastUsedAt}
}

// ListAPITokens returns a user's tokens, newest first.
func (c *Catalog) ListAPITokens(ctx context.Context, userID string) ([]APIToken, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT `+tokenColumns+` FROM api_tokens t WHERE t.user_id = ? ORDER BY t.created_at DESC, t.name`, userID)
	if err != nil {
		return nil, fmt.Errorf("listing tokens: %w", err)
	}
	defer rows.Close()
	out := []APIToken{}
	for rows.Next() {
		var t APIToken
		if err := rows.Scan(scanTokenInto(&t)...); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// GetAPIToken returns one of a user's tokens, or ErrUserNotFound.
func (c *Catalog) GetAPIToken(ctx context.Context, userID, id string) (APIToken, error) {
	var t APIToken
	err := c.db.QueryRowContext(ctx, `SELECT `+tokenColumns+` FROM api_tokens t WHERE t.user_id = ? AND t.id = ?`, userID, id).Scan(scanTokenInto(&t)...)
	if errors.Is(err, sql.ErrNoRows) {
		return APIToken{}, ErrUserNotFound
	}
	return t, err
}

// LookupAPIToken returns a token by hash with its user, or
// ErrUserNotFound.
func (c *Catalog) LookupAPIToken(ctx context.Context, hash string) (APIToken, User, error) {
	var t APIToken
	var u User
	dest := append(scanTokenInto(&t), scanUserInto(&u)...)
	err := c.db.QueryRowContext(ctx, `SELECT `+tokenColumns+`, `+userColumns+`
FROM api_tokens t JOIN users u ON u.id = t.user_id WHERE t.token_hash = ?`, hash).Scan(dest...)
	if errors.Is(err, sql.ErrNoRows) {
		return APIToken{}, User{}, ErrUserNotFound
	}
	if err != nil {
		return APIToken{}, User{}, fmt.Errorf("looking up token: %w", err)
	}
	return t, u, nil
}

// TouchAPIToken records a token's last use and its owner's.
func (c *Catalog) TouchAPIToken(ctx context.Context, id, userID string, at time.Time) error {
	if _, err := c.db.ExecContext(ctx, `UPDATE api_tokens SET last_used_at = ? WHERE id = ?`, at.UTC(), id); err != nil {
		return err
	}
	_, err := c.db.ExecContext(ctx, `UPDATE users SET last_seen_at = ? WHERE id = ?`, at.UTC(), userID)
	return err
}

// DeleteAPIToken removes one of a user's tokens. Returns false when the
// user has no such token.
func (c *Catalog) DeleteAPIToken(ctx context.Context, userID, id string) (bool, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM api_tokens WHERE user_id = ? AND id = ?`, userID, id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// SessionSecret returns the stored session HMAC key, creating it with
// gen on first use.
func (c *Catalog) SessionSecret(ctx context.Context, gen func() ([]byte, error)) ([]byte, error) {
	var v []byte
	err := c.db.QueryRowContext(ctx, `SELECT value FROM auth_secrets WHERE name = 'session_hmac'`).Scan(&v)
	if err == nil {
		return v, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	v, err = gen()
	if err != nil {
		return nil, err
	}
	if _, err := c.db.ExecContext(ctx, `INSERT OR IGNORE INTO auth_secrets(name, value, created_at) VALUES ('session_hmac', ?, ?)`, v, time.Now().UTC()); err != nil {
		return nil, err
	}
	err = c.db.QueryRowContext(ctx, `SELECT value FROM auth_secrets WHERE name = 'session_hmac'`).Scan(&v)
	return v, err
}

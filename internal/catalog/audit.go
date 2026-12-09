package catalog

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"time"
)

// #157: audit log storage. Rows are only ever inserted and removed by
// the age-based purge; there is no update or other delete.

// AuditEvent mirrors an audit_events row.
type AuditEvent struct {
	ID          int64
	At          time.Time
	ActorUserID string
	ActorName   string
	ActorKind   string
	AuthMethod  string
	TokenName   string
	ClientIP    string
	Action      string
	Outcome     string
	TargetType  string
	TargetID    string
	TargetName  string
	Request     string
	DetailsJSON string
	Status      int
	ErrorCode   string
	RepeatCount int
	LastAt      sql.NullTime
}

const auditColumns = `id, at, COALESCE(actor_user_id, ''), actor_name, actor_kind, auth_method, COALESCE(token_name, ''),
        COALESCE(client_ip, ''), action, outcome, COALESCE(target_type, ''), COALESCE(target_id, ''), COALESCE(target_name, ''),
        COALESCE(request, ''), COALESCE(details_json, ''), COALESCE(status, 0), COALESCE(error_code, ''), repeat_count, last_at`

func scanAudit(r rowScanner) (AuditEvent, error) {
	var e AuditEvent
	err := r.Scan(&e.ID, &e.At, &e.ActorUserID, &e.ActorName, &e.ActorKind, &e.AuthMethod, &e.TokenName,
		&e.ClientIP, &e.Action, &e.Outcome, &e.TargetType, &e.TargetID, &e.TargetName,
		&e.Request, &e.DetailsJSON, &e.Status, &e.ErrorCode, &e.RepeatCount, &e.LastAt)
	return e, err
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func insertAudit(ctx context.Context, x execer, e AuditEvent) error {
	if e.RepeatCount < 1 {
		e.RepeatCount = 1
	}
	var status any
	if e.Status != 0 {
		status = e.Status
	}
	_, err := x.ExecContext(ctx, `INSERT INTO audit_events(at, actor_user_id, actor_name, actor_kind, auth_method, token_name,
    client_ip, action, outcome, target_type, target_id, target_name, request, details_json, status, error_code, repeat_count, last_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.At.UTC(), nullString(e.ActorUserID), e.ActorName, e.ActorKind, e.AuthMethod, nullString(e.TokenName),
		nullString(e.ClientIP), e.Action, e.Outcome, nullString(e.TargetType), nullString(e.TargetID), nullString(e.TargetName),
		nullString(e.Request), nullString(e.DetailsJSON), status, nullString(e.ErrorCode), e.RepeatCount, nullTimeUTC(e.LastAt))
	return err
}

// InsertAuditEvent writes one event.
func (c *Catalog) InsertAuditEvent(ctx context.Context, e AuditEvent) error {
	if err := insertAudit(ctx, c.db, e); err != nil {
		return fmt.Errorf("inserting audit event: %w", err)
	}
	return nil
}

// InsertAuditEvents writes a batch in one transaction.
func (c *Catalog) InsertAuditEvents(ctx context.Context, es []AuditEvent) error {
	if len(es) == 0 {
		return nil
	}
	return c.withTx(ctx, func(tx *sql.Tx) error {
		for _, e := range es {
			if err := insertAudit(ctx, tx, e); err != nil {
				return fmt.Errorf("inserting audit event: %w", err)
			}
		}
		return nil
	})
}

// AuditFilter is a compiled audit query: a WHERE fragment with its bound
// arguments, plus the time range.
type AuditFilter struct {
	Where    string // may be empty
	Args     []any
	From, To time.Time
}

func (f AuditFilter) clause() (string, []any) {
	w := `at >= ? AND at < ?`
	args := []any{f.From.UTC(), f.To.UTC()}
	if f.Where != "" {
		w += ` AND (` + f.Where + `)`
		args = append(args, f.Args...)
	}
	return w, args
}

// ListAuditEvents returns up to limit events matching f, newest first,
// with id below before when before > 0.
func (c *Catalog) ListAuditEvents(ctx context.Context, f AuditFilter, before int64, limit int) ([]AuditEvent, error) {
	w, args := f.clause()
	if before > 0 {
		w += ` AND id < ?`
		args = append(args, before)
	}
	args = append(args, limit)
	rows, err := c.db.QueryContext(ctx, `SELECT `+auditColumns+` FROM audit_events WHERE `+w+` ORDER BY id DESC LIMIT ?`, args...)
	if err != nil {
		return nil, fmt.Errorf("listing audit events: %w", err)
	}
	defer rows.Close()
	out := []AuditEvent{}
	for rows.Next() {
		e, err := scanAudit(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// CountAuditEvents counts events matching f.
func (c *Catalog) CountAuditEvents(ctx context.Context, f AuditFilter) (int64, error) {
	w, args := f.clause()
	var n int64
	err := c.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM audit_events WHERE `+w, args...).Scan(&n)
	return n, err
}

// AuditFacetValue is one value of a sidebar facet with its count.
type AuditFacetValue struct {
	Value string
	Count int64
}

// AuditFacet counts events matching f grouped by one column (actor_name,
// action or outcome), top limit values plus the number of other values.
func (c *Catalog) AuditFacet(ctx context.Context, f AuditFilter, column string, limit int) ([]AuditFacetValue, int64, error) {
	switch column {
	case "actor_name", "action", "outcome":
	default:
		return nil, 0, fmt.Errorf("audit facet: unknown column %q", column)
	}
	w, args := f.clause()
	rows, err := c.db.QueryContext(ctx, `SELECT `+column+`, COUNT(*) AS n FROM audit_events WHERE `+w+` GROUP BY `+column+` ORDER BY n DESC, `+column+` ASC`, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("audit facet %s: %w", column, err)
	}
	defer rows.Close()
	var out []AuditFacetValue
	var more int64
	for rows.Next() {
		var v AuditFacetValue
		if err := rows.Scan(&v.Value, &v.Count); err != nil {
			return nil, 0, err
		}
		if len(out) < limit {
			out = append(out, v)
		} else {
			more++
		}
	}
	return out, more, rows.Err()
}

// GetAuditEvent returns one event, or sql.ErrNoRows.
func (c *Catalog) GetAuditEvent(ctx context.Context, id int64) (AuditEvent, error) {
	return scanAudit(c.db.QueryRowContext(ctx, `SELECT `+auditColumns+` FROM audit_events WHERE id = ?`, id))
}

// DeleteAuditEventsBefore removes events older than cutoff in batches of
// batch rows, one transaction each, so the write lock is never held
// long. It returns the number of rows removed.
func (c *Catalog) DeleteAuditEventsBefore(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	var total int64
	for {
		res, err := c.db.ExecContext(ctx, `DELETE FROM audit_events WHERE id IN (SELECT id FROM audit_events WHERE at < ? ORDER BY id LIMIT ?)`, cutoff.UTC(), batch)
		if err != nil {
			return total, fmt.Errorf("purging audit events: %w", err)
		}
		n, _ := res.RowsAffected()
		total += n
		if n < int64(batch) {
			return total, nil
		}
		if err := ctx.Err(); err != nil {
			return total, err
		}
	}
}

// OpenReader opens a read-only handle on an existing catalog file, for
// audit reads that should not queue behind the single write connection.
// Open must have run the migrations first.
func OpenReader(ctx context.Context, path string) (*Catalog, error) {
	q := url.Values{}
	q.Add("mode", "ro")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "query_only(1)")
	db, err := sql.Open("sqlite", "file:"+path+"?"+q.Encode())
	if err != nil {
		return nil, fmt.Errorf("opening catalog reader %s: %w", path, err)
	}
	db.SetMaxOpenConns(2)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("pinging catalog reader: %w", err)
	}
	return &Catalog{db: db}, nil
}

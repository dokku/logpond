package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Alert states (PRD §7.13). An alert is "ok" until a check finds its
// rule true, then "triggered" until a check finds it false again.
const (
	AlertStateOK        = "ok"
	AlertStateTriggered = "triggered"
)

// AlertRule is the part of a saved query's alert that the API sets.
type AlertRule struct {
	SavedQueryID string
	Enabled      bool
	Comparator   string // above|below
	Threshold    int64
	Window       string // a duration such as "5m"
	Delivery     string // webhook|script
	Target       string // webhook URL or script path
	// CreatedBy is the creating user's id (#157). It is written only
	// when the alert is first created; an edit keeps the original.
	CreatedBy string
}

// SavedQueryAlert mirrors a saved_query_alerts row joined with its
// saved query's name and query.
type SavedQueryAlert struct {
	AlertRule
	Name      string
	QueryJSON string

	State             string
	NotifiedState     string
	TriggeredAt       sql.NullTime
	LastCheckedAt     sql.NullTime
	LastCount         sql.NullInt64
	LastCountExact    bool
	LastError         string
	LastNotifiedAt    sql.NullTime
	LastDeliveryError string
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// AlertCheck is the outcome of one evaluator check.
type AlertCheck struct {
	CheckedAt   time.Time
	Count       int64
	Exact       bool
	Err         string // non-empty when the check failed; state is left alone
	State       string
	TriggeredAt sql.NullTime
}

const alertColumns = `a.saved_query_id, a.enabled, a.comparator, a.threshold, a.time_window, a.delivery, a.target,
        q.name, q.query_json, a.state, a.notified_state, a.triggered_at, a.last_checked_at, a.last_count,
        a.last_count_exact, a.last_error, a.last_notified_at, a.last_delivery_error, a.created_at, a.updated_at,
        COALESCE(a.created_by, '')`

func scanAlert(r rowScanner) (SavedQueryAlert, error) {
	var a SavedQueryAlert
	var exact sql.NullBool
	var lastErr, deliveryErr sql.NullString
	err := r.Scan(&a.SavedQueryID, &a.Enabled, &a.Comparator, &a.Threshold, &a.Window, &a.Delivery, &a.Target,
		&a.Name, &a.QueryJSON, &a.State, &a.NotifiedState, &a.TriggeredAt, &a.LastCheckedAt, &a.LastCount,
		&exact, &lastErr, &a.LastNotifiedAt, &deliveryErr, &a.CreatedAt, &a.UpdatedAt, &a.CreatedBy)
	a.LastCountExact = exact.Bool
	a.LastError = lastErr.String
	a.LastDeliveryError = deliveryErr.String
	return a, err
}

// GetSavedQuery returns the saved query with the given id, or
// sql.ErrNoRows.
func (c *Catalog) GetSavedQuery(ctx context.Context, id string) (SavedQuery, error) {
	var q SavedQuery
	err := c.db.QueryRowContext(ctx, `SELECT id, name, query_json, created_at, COALESCE(created_by, '') FROM saved_queries WHERE id = ?`, id).
		Scan(&q.ID, &q.Name, &q.QueryJSON, &q.CreatedAt, &q.CreatedBy)
	return q, err
}

// UpsertAlert creates or replaces the rule of a saved query's alert.
// A new alert starts "ok". Replacing a rule keeps the state, so the
// next check judges the new rule against it; disabling an alert resets
// it to "ok" without a notification. Returns sql.ErrNoRows when the
// saved query does not exist.
func (c *Catalog) UpsertAlert(ctx context.Context, r AlertRule, now time.Time) error {
	now = now.UTC()
	res, err := c.db.ExecContext(ctx, `INSERT INTO saved_query_alerts(
    saved_query_id, enabled, comparator, threshold, time_window, delivery, target, created_at, updated_at, created_by)
SELECT id, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM saved_queries WHERE id = ?
ON CONFLICT(saved_query_id) DO UPDATE SET
    enabled = excluded.enabled,
    comparator = excluded.comparator,
    threshold = excluded.threshold,
    time_window = excluded.time_window,
    delivery = excluded.delivery,
    target = excluded.target,
    updated_at = excluded.updated_at,
    state = CASE WHEN excluded.enabled THEN state ELSE 'ok' END,
    notified_state = CASE WHEN excluded.enabled THEN notified_state ELSE 'ok' END,
    triggered_at = CASE WHEN excluded.enabled THEN triggered_at ELSE NULL END`,
		r.Enabled, r.Comparator, r.Threshold, r.Window, r.Delivery, r.Target, now, now, nullString(r.CreatedBy), r.SavedQueryID)
	if err != nil {
		return fmt.Errorf("saving alert for %s: %w", r.SavedQueryID, err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// GetAlert returns the alert of a saved query, or sql.ErrNoRows.
func (c *Catalog) GetAlert(ctx context.Context, savedQueryID string) (SavedQueryAlert, error) {
	row := c.db.QueryRowContext(ctx, `SELECT `+alertColumns+` FROM saved_query_alerts a
JOIN saved_queries q ON q.id = a.saved_query_id WHERE a.saved_query_id = ?`, savedQueryID)
	return scanAlert(row)
}

// ListAlerts returns every alert ordered by its saved query's name,
// ignoring case. With enabledOnly, disabled alerts are left out.
func (c *Catalog) ListAlerts(ctx context.Context, enabledOnly bool) ([]SavedQueryAlert, error) {
	where := ""
	if enabledOnly {
		where = " WHERE a.enabled = 1"
	}
	rows, err := c.db.QueryContext(ctx, `SELECT `+alertColumns+` FROM saved_query_alerts a
JOIN saved_queries q ON q.id = a.saved_query_id`+where+` ORDER BY q.name COLLATE NOCASE ASC, q.name ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing alerts: %w", err)
	}
	defer rows.Close()
	out := []SavedQueryAlert{}
	for rows.Next() {
		a, err := scanAlert(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// DeleteAlert removes a saved query's alert. Returns false when it had
// none.
func (c *Catalog) DeleteAlert(ctx context.Context, savedQueryID string) (bool, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM saved_query_alerts WHERE saved_query_id = ?`, savedQueryID)
	if err != nil {
		return false, fmt.Errorf("deleting alert %s: %w", savedQueryID, err)
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// RecordAlertCheck stores a check's outcome. A failed check (Err set)
// records the error and the time only. Only enabled alerts are
// updated, so a check that finishes after the alert was disabled does
// not bring its state back.
func (c *Catalog) RecordAlertCheck(ctx context.Context, savedQueryID string, chk AlertCheck) error {
	var err error
	if chk.Err != "" {
		_, err = c.db.ExecContext(ctx, `UPDATE saved_query_alerts SET last_checked_at = ?, last_error = ?
WHERE saved_query_id = ? AND enabled = 1`, chk.CheckedAt.UTC(), chk.Err, savedQueryID)
	} else {
		_, err = c.db.ExecContext(ctx, `UPDATE saved_query_alerts SET last_checked_at = ?, last_count = ?,
    last_count_exact = ?, last_error = NULL, state = ?, triggered_at = ?
WHERE saved_query_id = ? AND enabled = 1`,
			chk.CheckedAt.UTC(), chk.Count, chk.Exact, chk.State, nullTimeUTC(chk.TriggeredAt), savedQueryID)
	}
	if err != nil {
		return fmt.Errorf("recording alert check %s: %w", savedQueryID, err)
	}
	return nil
}

// RecordAlertNotification stores a delivery attempt for a state
// change. On success notified_state becomes the state that was sent;
// on failure only the error is kept, so the next check tries again.
func (c *Catalog) RecordAlertNotification(ctx context.Context, savedQueryID, state string, at time.Time, deliveryErr error) error {
	var err error
	if deliveryErr == nil {
		_, err = c.db.ExecContext(ctx, `UPDATE saved_query_alerts SET notified_state = ?, last_notified_at = ?,
    last_delivery_error = NULL WHERE saved_query_id = ?`, state, at.UTC(), savedQueryID)
	} else {
		_, err = c.db.ExecContext(ctx, `UPDATE saved_query_alerts SET last_delivery_error = ? WHERE saved_query_id = ?`,
			deliveryErr.Error(), savedQueryID)
	}
	if err != nil {
		return fmt.Errorf("recording alert notification %s: %w", savedQueryID, err)
	}
	return nil
}

// IsNoRows reports whether err is sql.ErrNoRows.
func IsNoRows(err error) bool { return errors.Is(err, sql.ErrNoRows) }

func nullTimeUTC(t sql.NullTime) any {
	if !t.Valid {
		return nil
	}
	return t.Time.UTC()
}

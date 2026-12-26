package segments

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// CountActive runs sqlText, a statement returning one count, against
// the active segment with id, with insertion order off for that
// statement (duckdb's CountUnordered), so a LIMIT in it runs on every
// thread the segment has (#241). It answers as QueryActive does:
// (0, false, nil) for a segment not open as active, an error wrapping
// ErrSegmentUnavailable, ErrSegmentReopening or duckdb.ErrBroken for
// one that cannot be read now. A sealing or retired segment is read
// through its reader (#209), as QueryActive reads it.
func (m *Manager) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	var n int64
	open, err := m.readActive(ctx, id,
		func(c *duckdb.Connection) (err error) {
			n, err = c.CountUnordered(ctx, sqlText, args...)
			return err
		},
		func(ctx context.Context, r *duckdb.Reader, _ func() func()) (err error) {
			n, err = r.CountUnordered(ctx, sqlText, args...)
			return err
		})
	if err != nil || !open {
		return 0, open, err
	}
	return n, true, nil
}

// QueryActiveUnordered runs sqlText against the active segment with id
// with insertion order off for that statement (duckdb's
// QueryUnordered), so a LIMIT in it runs on every thread the segment
// has, and hands its rows to scan (#240). scan may run more than once
// and must replace what an earlier run produced; its output stands only
// on a nil error. It answers as CountActive does: (false, nil) for a
// segment not open as active, an error wrapping ErrSegmentUnavailable,
// ErrSegmentReopening or duckdb.ErrBroken for one that cannot be read
// now.
func (m *Manager) QueryActiveUnordered(ctx context.Context, id string, scan func(*sql.Rows) error, sqlText string, args ...any) (bool, error) {
	return m.readActive(ctx, id,
		func(c *duckdb.Connection) error { return c.QueryUnordered(ctx, scan, sqlText, args...) },
		func(ctx context.Context, r *duckdb.Reader, _ func() func()) error {
			return r.QueryUnordered(ctx, scan, sqlText, args...)
		})
}

// activeForRead is the active segment a read of id runs on. With a nil
// segment, open and err are the read's answer: not open, or open but
// unavailable (opening, or reopening after a full disk) or broken (a
// reopen pending for another reason).
func (m *Manager) activeForRead(id string) (seg *activeSegment, open bool, err error) {
	m.mu.Lock()
	seg, ok := m.active[id]
	pending, reopening := m.reopenPending[id]
	var pendingErr error
	if reopening {
		pendingErr = pending.reopenErr
	}
	openPending := m.openPending[id]
	var unopened error
	if u := m.unopened[id]; u != nil {
		unopened = u.err
	}
	m.mu.Unlock()
	if unopened != nil {
		return nil, true, errUnavailable(id, unopened)
	}
	if openPending || (reopening && diskspace.IsFull(pendingErr)) {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, ErrSegmentUnavailable)
	}
	if reopening {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, duckdb.ErrBroken)
	}
	if !ok {
		return nil, false, nil
	}
	if broken, rerr := seg.conn.ReopenState(); broken && isUnavailable(rerr) {
		return nil, true, errUnavailable(id, rerr)
	}
	return seg, true, nil
}

// readError is the error a failed read of seg returns: unavailable when
// the read failed because a reopen failed on a full disk, broken when
// it failed for another reason, else the read's own error.
func readError(seg *activeSegment, id string, err error) error {
	if broken, rerr := seg.conn.ReopenState(); broken {
		if isUnavailable(rerr) {
			return errUnavailable(id, rerr)
		}
		return fmt.Errorf("querying active segment %s: %w", id, duckdb.ErrBroken)
	}
	return fmt.Errorf("querying active segment %s: %w", id, err)
}

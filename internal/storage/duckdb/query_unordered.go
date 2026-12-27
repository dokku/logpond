package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync/atomic"
	"time"
)

// queryReadHook, when set, runs on the pinned connection's goroutine
// after insertion order is off and before the statement starts.
var queryReadHook func()

// queryScanHook, when set, runs on the pinned connection's goroutine
// after scan has read a try's rows and before insertion order is reset.
// Tests use it to start a reopen across the try.
var queryScanHook func()

// QueryUnordered runs query with insertion order off for that statement
// only, as CountUnordered does (#241), and hands its rows to scan before
// the setting is reset (#240). A LIMIT in the statement then runs on
// every thread, which with insertion order on would read on one.
//
// scan may run more than once in one call: a try that a failed
// checkpoint tears, or a reopen crosses, is read again, so each run of
// scan must replace what an earlier run produced, never add to it. The
// caller uses scan's output only once QueryUnordered returns nil. scan
// must only read rows: it must not run statements on this Connection or
// wait for anything a reopen holds, since the pinned connection is a
// held read that a reopen waits for. The rows are closed when scan
// returns.
//
// The connection is pinned, set, reset and closed under
// CountUnordered's rules: a statement is not started on a context that
// has ended, the reset runs even after it has, and a connection whose
// SET or reset fails is closed rather than pooled.
func (c *Connection) QueryUnordered(ctx context.Context, scan func(*sql.Rows) error, query string, args ...any) error {
	if c.path == "" {
		return c.queryPinned(ctx, c.DB(), 0, scan, query, args...)
	}
	return c.readRetrying(ctx, func(ctx context.Context, db *sql.DB, gen uint64) (func(), error) {
		return nil, c.queryPinned(ctx, db, gen, scan, query, args...)
	})
}

// queryPinned is one try of QueryUnordered on db. It always closes the
// connection it pins before it returns.
func (c *Connection) queryPinned(ctx context.Context, db *sql.DB, gen uint64, scan func(*sql.Rows) error, query string, args ...any) (err error) {
	if c.frozenHold.Load() {
		return ErrFrozenRead
	}
	caller := ctx
	ctx, cancel, stop, watched := c.stmtContext(ctx)
	defer func() {
		stop()
		cancel()
		err = frozenReadErr(caller, watched, err)
	}()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	// Inside the read gate from its first statement to its reset, scan
	// included (#297), entered only once the connection is held.
	leave, err := c.enterRead(ctx, cancel)
	if err != nil {
		_ = conn.Close()
		return err
	}
	defer leave()
	done := &atomic.Bool{}
	defer done.Store(true)
	if c.path != "" {
		c.held.add(heldRead{done: done, query: query, started: time.Now(), gen: gen})
	}
	bad := false
	defer func() {
		if bad {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = conn.Close()
	}()
	if _, err := conn.ExecContext(ctx, unorderedSQL); err != nil {
		bad = true
		return err
	}
	if queryReadHook != nil {
		queryReadHook()
	}
	// The driver only notices a context that ends while DuckDB is
	// executing, so a statement is not started on one that already has.
	qerr := ctx.Err()
	if qerr == nil {
		var rows *sql.Rows
		rows, qerr = conn.QueryContext(ctx, query, args...)
		if qerr == nil {
			func() {
				// Also after a panic: closing the connection waits for it.
				defer rows.Close()
				qerr = scan(rows)
			}()
			if cerr := rows.Close(); qerr == nil {
				qerr = cerr
			}
			if qerr == nil {
				qerr = rows.Err()
			}
		}
	}
	if queryScanHook != nil {
		queryScanHook()
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resetUnorderedTimeout)
	defer cancel()
	rerr := rctx.Err()
	if rerr == nil {
		_, rerr = conn.ExecContext(rctx, resetUnorderedSQL)
	}
	if rerr != nil {
		bad = true
	}
	// The hook CountUnordered's reset reports to: SetResetHook covers both.
	if countResetHook != nil {
		countResetHook(rerr)
	}
	return qerr
}

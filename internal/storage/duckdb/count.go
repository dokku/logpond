package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// readAttempt is one try of a read on db, the pool of instance
// generation gen. It returns how to throw its result away, which
// readRetrying calls when the try is torn or failed and is retried or
// given up on; a nil discard has nothing to throw away. Whatever the
// try pinned (a connection) it must release before it returns: a retry
// can wait for a reopen, and the reopen waits for every connection of
// the old instance.
type readAttempt func(ctx context.Context, db *sql.DB, gen uint64) (discard func(), err error)

// errLongRead ends a read that lost two long tries to reopens.
var errLongRead = fmt.Errorf("%w: a long read was stopped twice", ErrReopening)

// readRetrying runs attempt under Query's rules (see Query): beside a
// background checkpoint that failed, or on an instance invalidated,
// closed or reopened under it, the result is discarded and the read
// tried again, at most maxReadAttempts times for its own failures and
// maxReopenRetries times across reopens, once after a long try, waiting
// at most maxReopenWait for reopens in progress. It returns the last attempt's error; on a
// nil error the attempt's result stands.
func (c *Connection) readRetrying(ctx context.Context, attempt readAttempt) error {
	var reads, reopens, long int
	budget := maxReopenWait
	life := &readLife{}
	ctx = context.WithValue(ctx, readLifeKey{}, life)
	for {
		// A frozen connection runs no read (#209), and its caller goes
		// to the segment's reader at once, not after a reopen.
		if c.frozenHold.Load() {
			return ErrFrozenRead
		}
		first, gen := c.rt.start()
		life.entered, life.stopped = time.Time{}, false
		discard, err := attempt(ctx, c.DB(), gen)
		ran := time.Duration(0)
		if !life.entered.IsZero() {
			ran = time.Since(life.entered)
		}
		throw := func() {
			if discard != nil {
				discard()
			}
		}
		if errors.Is(err, ErrFrozenRead) {
			// Neither retried nor counted as one of the read's attempts.
			throw()
			return err
		}
		torn, regen, werr := c.rt.end(ctx, first, gen)
		if werr != nil {
			throw()
			return werr
		}
		// A read that starts while a reopen waits for the old instance, or
		// replays the WALs, finds the closed handle: it waits for the
		// reopen and reads again, as one beside it does.
		retry := torn || (err != nil && (IsInvalidated(err) || regen || isClosedDB(err) || c.reopening()))
		if !retry {
			return err
		}
		throw()
		if err == nil {
			err = errTornRead
		}
		// A reopen ran across this attempt, or one is in progress that the
		// next attempt waits for; otherwise the retry is one of the read's
		// own attempts. Both bounds are checked before any wait.
		reopen := regen || c.reopenedSince(gen)
		if reopen {
			if reopens >= maxReopenRetries {
				return errTornRead
			}
			if ran >= reopenReadWait || life.stopped {
				if long++; long > 1 {
					return errLongRead
				}
			}
		} else {
			reads++
			if reads >= maxReadAttempts {
				return err
			}
		}
		waited, werr := c.waitReopen(ctx, &budget)
		if werr != nil {
			return werr
		}
		if waited && !reopen {
			reopen = true
			reads--
		}
		if reopen {
			reopens++
		}
		c.readRetries.Add(1)
	}
}

// The statements CountUnordered turns insertion order off and back on
// with, for one connection only. Variables so tests can make them fail.
var (
	unorderedSQL      = "SET SESSION preserve_insertion_order=false"
	resetUnorderedSQL = "RESET SESSION preserve_insertion_order"
)

// resetUnorderedTimeout bounds the reset, which runs even when the
// count's context has ended.
const resetUnorderedTimeout = 5 * time.Second

// countReadHook, when set, runs on the pinned connection's goroutine
// after insertion order is off and before the count is read. Tests use
// it to look at other connections, or start a reopen, mid-count.
var countReadHook func()

// countResetHook, when set, receives the reset's error after each
// CountUnordered and each QueryUnordered, which share it; tests use it
// to tell a reset connection from a discarded one.
var countResetHook func(error)

// CountUnordered runs query, which returns one integer (a count), with
// insertion order off for that statement only (#241). With it on, as
// the instance keeps it, DuckDB runs a LIMIT in insertion order: above
// 10,000 rows on one thread whatever the thread count, and at 10,000 or
// less with more threads as a batch limit that reads every row. With it
// off a LIMIT runs on every thread and stops once it has its rows.
//
// The setting is made per connection (SET SESSION) on a pool
// connection CountUnordered pins, and reset before the connection goes
// back to the pool, so other readers keep insertion order. If turning
// it off or back on fails, the connection's state is unknown and it is
// closed rather than returned to the pool. A plain SET would change it
// for the whole instance, the writer's INSERT ... SELECT included.
//
// A file-backed connection reads again under Query's rules (see Query).
// The pinned connection is closed within each try, before any wait for
// a reopen, and is listed among the held reads while it is pinned, so
// a reopen that waits for it names the count.
func (c *Connection) CountUnordered(ctx context.Context, query string, args ...any) (int64, error) {
	var n int64
	if c.path == "" {
		var err error
		n, err = c.countPinned(ctx, c.DB(), 0, query, args...)
		return n, err
	}
	err := c.readRetrying(ctx, func(ctx context.Context, db *sql.DB, gen uint64) (func(), error) {
		got, err := c.countPinned(ctx, db, gen, query, args...)
		n = got
		return func() { n = 0 }, err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// countPinned is one try of CountUnordered on db. It always closes the
// connection it pins before it returns.
func (c *Connection) countPinned(ctx context.Context, db *sql.DB, gen uint64, query string, args ...any) (n int64, err error) {
	if c.frozenHold.Load() {
		return 0, ErrFrozenRead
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
		return 0, err
	}
	// Inside the read gate from its first statement to its reset (#297),
	// entered only once the connection is held.
	leave, err := c.enterRead(ctx, cancel)
	if err != nil {
		_ = conn.Close()
		return 0, err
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
			// A driver.ErrBadConn from Raw makes database/sql close the
			// connection instead of pooling it; Close then has nothing
			// left to do.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = conn.Close()
	}()
	if _, err := conn.ExecContext(ctx, unorderedSQL); err != nil {
		bad = true
		return 0, err
	}
	if countReadHook != nil {
		countReadHook()
	}
	// The driver only notices a context that ends while DuckDB is
	// executing, so a statement is not started on one that already has.
	qerr := ctx.Err()
	if qerr == nil {
		qerr = conn.QueryRowContext(ctx, query, args...).Scan(&n)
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
	if countResetHook != nil {
		countResetHook(rerr)
	}
	if qerr != nil {
		return 0, qerr
	}
	return n, nil
}

package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	duckdbdriver "github.com/marcboeker/go-duckdb/v2"
)

// connector is go-duckdb's, with two of its faults kept off the
// instances Logpond opens and closes while reads run (#443).
//
// Its Connect uses the database handle that its Close frees, and
// database/sql calls the two at the same time: a read that opens a
// connection has only passed the pool's closed check when a reopen or a
// seal closes the pool. DuckDB then reads freed memory, which can crash
// the process. Here Close waits for the connects in progress, and later
// ones find the database closed.
//
// And it drops a connection whose init fails without closing it. The
// instance then lives for good, with the files it had attached open, the
// memory they took and a pool that counts no connection for drain to
// wait for, while the files are opened again in another instance.
//
// It also counts the open connections itself. A database/sql pool counts
// one it means to open for a read that waits, as when another read's
// connection broke, and never takes that back when the pool is closed
// before its opener starts: whoever waits for the pool's count to reach
// zero waits for good.
type connector struct {
	*duckdbdriver.Connector
	mu     sync.RWMutex
	closed bool
	open   atomic.Int64
}

// conn is a connection its connector counts until DuckDB has closed it,
// and with the last one the instance.
type conn struct {
	*duckdbdriver.Conn
	from *connector
}

func (c *conn) Close() error {
	defer c.from.open.Add(-1)
	return c.Conn.Close()
}

// driverConn is the driver's connection in dc, which sql.Conn.Raw gives:
// an appender takes no other.
func driverConn(dc any) driver.Conn {
	if c, ok := dc.(*conn); ok {
		return c.Conn
	}
	return nil // which NewAppender refuses
}

// poolDriver leads from a pool to its connector.
type poolDriver struct {
	driver.Driver
	c *connector
}

func (c *connector) Driver() driver.Driver { return poolDriver{c.Connector.Driver(), c} }

// openConns is how many connections of db, a closed pool that openDB or
// OpenReader made, are still open. None is opened after the Close.
func openConns(db *sql.DB) int {
	if d, ok := db.Driver().(poolDriver); ok {
		return int(d.c.open.Load())
	}
	return db.Stats().OpenConnections
}

// errConnectorClosed reads like database/sql's own for a closed pool,
// which isClosedDB goes by.
var errConnectorClosed = errors.New("sql: database is closed")

// newConnector is a connector to a new instance (instanceDSN) that runs
// init on every connection.
func newConnector(init func(driver.ExecerContext) error) (*connector, error) {
	c, err := duckdbdriver.NewConnector(instanceDSN, func(execer driver.ExecerContext) error {
		err := init(execer)
		if err != nil {
			if conn, ok := execer.(driver.Conn); ok {
				_ = conn.Close()
			}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return &connector{Connector: c}, nil
}

// connectHook, when set by a test, runs inside Connect.
var connectHook func()

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return nil, errConnectorClosed
	}
	if connectHook != nil {
		connectHook()
	}
	dc, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	inner, ok := dc.(*duckdbdriver.Conn)
	if !ok {
		_ = dc.Close()
		return nil, fmt.Errorf("connecting to duckdb gave a %T", dc)
	}
	c.open.Add(1)
	return &conn{Conn: inner, from: c}, nil
}

func (c *connector) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return c.Connector.Close()
}

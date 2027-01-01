package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	duckdbdriver "github.com/duckdb/duckdb-go/v2"
)

// connector is the driver's, with a fault of its own kept off the
// instances Logpond opens and closes while reads run (#443).
//
// Its Connect uses the database handle that its Close frees, and
// database/sql calls the two at the same time: a read that opens a
// connection has only passed the pool's closed check when a reopen or a
// seal closes the pool. DuckDB then reads freed memory, which can crash
// the process. Here Close waits for the connects in progress, and later
// ones find the database closed.
//
// It counts the open connections itself. A database/sql pool counts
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

// DriverConn is driverConn for a connection of this package that another
// package's test helper appends through (internal/schema2test).
func DriverConn(dc any) driver.Conn { return driverConn(dc) }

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
// init on every connection. The driver closes one whose init fails, which
// it once did not (#443).
//
// Before init it turns off the reading of GeoParquet metadata, which
// DuckDB 1.5 parses out of every Parquet footer into memory that no
// memory_limit counts (#449), and the prefetching of Parquet files, which
// DuckDB 2.0 does for local ones too: it holds each column chunk a second
// time, compressed, so a read needs up to a third more memory than the
// executor counts for it (#453). The Parquet extension brings both
// settings, so they are not known yet when the driver applies the DSN.
//
// The compression methods are turned off for the reason at instanceDSN.
// DuckDB drops that setting from a DSN. The statement clears its list
// before it fills it, so only an instance's first connection runs it,
// when no checkpoint can be choosing a method.
func newConnector(init func(driver.ExecerContext) error) (*connector, error) {
	var methodsOff atomic.Bool
	c, err := duckdbdriver.NewConnector(instanceDSN, func(ex driver.ExecerContext) error {
		sets := []string{
			"SET GLOBAL enable_geoparquet_conversion=false",
			"SET GLOBAL disable_parquet_prefetching=true",
		}
		if !methodsOff.Load() {
			sets = append(sets, "SET GLOBAL disabled_compression_methods='fsst,dictionary,zstd'")
		}
		for _, set := range sets {
			if _, err := ex.ExecContext(context.Background(), set, nil); err != nil {
				return err
			}
		}
		methodsOff.Store(true)
		return init(ex)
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

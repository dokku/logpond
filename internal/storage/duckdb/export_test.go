package duckdb

import "context"

// SetInTxHook sets the function InsertBatch runs inside its transaction,
// just before it commits.
func SetInTxHook(c *Connection, fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inTx = fn
}

// ReopenForTest closes and reopens the database file, as an invalidating
// error does.
func ReopenForTest(ctx context.Context, c *Connection) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reopenLocked(ctx)
}

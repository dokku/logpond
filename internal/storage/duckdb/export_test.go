package duckdb

import (
	"context"
	"database/sql/driver"
	"time"

	"github.com/dokku/logpond/internal/diskspace"
)

// SetInTxHook sets the function InsertBatch runs inside its transaction,
// just before it commits.
func SetInTxHook(c *Connection, fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inTx = fn
}

// ReopenForTest closes and reopens the database files, as an
// invalidating error does. On a file-backed connection it waits for a
// background operation in progress first, as every reopen does.
func ReopenForTest(ctx context.Context, c *Connection) error {
	if c.path == "" {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.reopenLocked(ctx)
	}
	c.mu.Lock()
	gen := c.ck.gen
	c.mu.Unlock()
	return c.reopen(ctx, gen)
}

// WriteFile returns the catalog name of the file writes go to.
func WriteFile(c *Connection) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return catalogs[c.ck.cur]
}

// SetMaxCapWait shortens how long a write waits at the WAL cap, and
// returns a function that restores it.
func SetMaxCapWait(d time.Duration) func() {
	old := maxCapWait
	maxCapWait = d
	return func() { maxCapWait = old }
}

// WaitIdle waits until no background operation is signalled or
// running, or the timeout passes, and reports whether it got there.
func WaitIdle(c *Connection, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		idle := c.ck.done == nil && !c.ck.stopping
		c.mu.Unlock()
		if idle {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// SetCheckpointTestHooks makes fail run in place of each background
// checkpoint (a nil error runs it as usual), and after run once each
// has returned. Either may be nil.
func SetCheckpointTestHooks(c *Connection, fail func(file string) error, after func(file string)) {
	c.testCheckpoint.Store(&checkpointTestHooks{fail: fail, after: after})
}

// ReadRetries is how many reads Query discarded and ran again.
func ReadRetries(c *Connection) int64 { return c.readRetries.Load() }

// CheckpointerExited reports whether c's checkpointer goroutine is gone.
func CheckpointerExited(c *Connection) bool {
	select {
	case <-c.ck.loopDone:
		return true
	default:
		return false
	}
}

// SetHeldReadWarnAfter shortens how long a reopen or Close waits for
// reads on the old instance before it reports them, and returns a
// function that restores it.
func SetHeldReadWarnAfter(d time.Duration) func() {
	old := heldReadWarnAfter
	heldReadWarnAfter = d
	return func() { heldReadWarnAfter = old }
}

// LoopTurns is how many turns c's checkpointer loop has made.
func LoopTurns(c *Connection) int64 { return c.loopTurns.Load() }

// SetBrokenForTest marks c broken, as a reopen that failed to attach
// leaves it, without closing its handles; the test must not write or
// read meanwhile. Clearing it runs what a successful attach runs next.
func SetBrokenForTest(c *Connection, broken bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.broken = broken
	c.noteStateLocked()
	if !broken {
		c.afterAttachLocked()
	}
}

// MaxIdleConnsForTest is the idle connections the pool keeps.
func MaxIdleConnsForTest(c *Connection) int {
	if c.path == "" {
		return maxConns - 1
	}
	return maxConns
}

// ConnectorRuns is how many connections the pool's connector has set up.
func ConnectorRuns(c *Connection) int64 { return c.set.connectorRuns.Load() }

// SetSealStepHook sets the function ExportParquet runs at its sort and
// after its COPY step, and returns a function that removes it.
func SetSealStepHook(fn func(step string) error) func() {
	sealStepHook = fn
	return func() { sealStepHook = nil }
}

// SetReplayTestHooks sets statements the connector runs just before it
// attaches a file-backed connection's files, and a function it runs
// right after each ATTACH with the connector's own connection, and
// returns a function that removes both.
func SetReplayTestHooks(before []string, after func(q driver.QueryerContext)) func() {
	replayTestHooks.before, replayTestHooks.after = before, after
	return func() { replayTestHooks.before, replayTestHooks.after = nil, nil }
}

// SetFreeSpaceForTest replaces how an open measures free space before it
// replays the WALs, and returns a function that restores it.
func SetFreeSpaceForTest(fn func(path string) (diskspace.Usage, error)) func() {
	old := freeSpace
	freeSpace = fn
	return func() { freeSpace = old }
}

// SetCountReadHook makes CountUnordered run fn on its pinned
// connection's goroutine once insertion order is off, before it reads
// the count, and returns a function that removes it.
func SetCountReadHook(fn func()) func() {
	old := countReadHook
	countReadHook = fn
	return func() { countReadHook = old }
}

// SetResetHook makes CountUnordered pass fn the error of each reset
// of insertion order, and returns a function that removes it.
func SetResetHook(fn func(error)) func() {
	old := countResetHook
	countResetHook = fn
	return func() { countResetHook = old }
}

// SetUnorderedSQL replaces the statements CountUnordered turns
// insertion order off and back on with ("" keeps one), and returns a
// function that restores them.
func SetUnorderedSQL(off, reset string) func() {
	oldOff, oldReset := unorderedSQL, resetUnorderedSQL
	if off != "" {
		unorderedSQL = off
	}
	if reset != "" {
		resetUnorderedSQL = reset
	}
	return func() { unorderedSQL, resetUnorderedSQL = oldOff, oldReset }
}

// HeldReads describes the reads and counts still holding any
// generation's instance.
func HeldReads(c *Connection) []string { return c.held.describe(^uint64(0)) }

// SetSealStatsHook sets the function ExportParquet hands its plan to,
// and returns a function that removes it.
func SetSealStatsHook(fn func(SealStats)) func() {
	sealStatsHook = fn
	return func() { sealStatsHook = nil }
}

// SetSealBoundsForTest makes ExportParquet slice the rows at bounds,
// and returns a function that restores its own choice.
func SetSealBoundsForTest(bounds []time.Time) func() {
	sealBoundsHook = func() []time.Time { return bounds }
	return func() { sealBoundsHook = nil }
}

// SetSealSliceBytesForTest sets the event text a seal slice holds, and
// returns a function that restores it.
func SetSealSliceBytesForTest(n int64) func() {
	old := sealSliceBytes
	sealSliceBytes = n
	return func() { sealSliceBytes = old }
}

// SetWriteFileForTest makes writes go to file ("a" or "b"). Use it on a
// connection whose checkpoint threshold no WAL reaches, so the
// checkpointer never switches files on its own.
func SetWriteFileForTest(c *Connection, file string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if file == CatalogB {
		c.ck.cur = 1
	} else {
		c.ck.cur = 0
	}
}

// SetSealRowsHook sets the function ExportParquet passes the rows it
// wrote to the parts ("parts") and copied ("copy") through before it
// checks them, and returns a function that removes it.
func SetSealRowsHook(fn func(step string, n int64) int64) func() {
	sealRowsHook = fn
	return func() { sealRowsHook = nil }
}

// SetSealPartHook sets the function ExportParquet hands each part's path
// to, and returns a function that removes it.
func SetSealPartHook(fn func(path string)) func() {
	sealPartHook = fn
	return func() { sealPartHook = nil }
}

// CheckRowGroupOrderForTest is checkRowGroupOrder on c's connection.
func CheckRowGroupOrderForTest(ctx context.Context, c *Connection, path string) error {
	return checkRowGroupOrder(ctx, c.Conn(), path)
}

// SealRowGroupRowsForTest is sealRowGroupRows.
func SealRowGroupRowsForTest(rowBytes int64) int64 { return sealRowGroupRows(rowBytes) }

// SealCopyRowGroupRowsForTest is sealCopyRowGroupRows.
func SealCopyRowGroupRowsForTest(rowBytes int64) int64 { return sealCopyRowGroupRows(rowBytes) }

// SetEvictHook makes ReleaseMemory run fn while the instance is at the
// 1MB eviction limit, and returns a function that removes it.
func SetEvictHook(fn func()) func() {
	old := evictHook
	evictHook = fn
	return func() { evictHook = old }
}

// SetQueryAttemptHook makes Query run fn inside the read gate, before
// its statement starts, and returns a function that removes it.
func SetQueryAttemptHook(fn func()) func() {
	old := queryAttemptHook
	queryAttemptHook = fn
	return func() { queryAttemptHook = old }
}

// SetReleaseReadWait sets how long a release waits for running reads,
// and returns a function that restores it.
func SetReleaseReadWait(d time.Duration) func() {
	old := releaseReadWait
	releaseReadWait = d
	return func() { releaseReadWait = old }
}

// SetCapSetHook makes a release's cap without eviction fail with fn's
// error before its SET, and returns a function that removes it.
func SetCapSetHook(fn func() error) func() {
	old := capSetHook
	capSetHook = fn
	return func() { capSetHook = old }
}

// ErrClosedForTest is what a closed connection returns.
var ErrClosedForTest = errClosed

// GateHeld reports whether a memory release holds c's read gate.
func GateHeld(c *Connection) bool {
	c.reads.mu.Lock()
	defer c.reads.mu.Unlock()
	return c.reads.held != nil
}

// SetSealCopyHook sets the function ExportParquetWith runs just before
// each attempt of its final copy, with the copy's threads; an error it
// returns is the copy's. It returns a function that removes it.
func SetSealCopyHook(fn func(threads int) error) func() {
	sealCopyHook = fn
	return func() { sealCopyHook = nil }
}

// SealSliceBytesFor is sliceBytes for a seal under limit bytes whose
// copy runs on copyThreads, with threaded as
// SealExportOptions.ThreadedSliceBytes.
func SealSliceBytesFor(limit int64, copyThreads int, threaded int64) int64 {
	return sliceBytes(limit, copyThreads, threaded)
}

// SetCheckpointFrozenHook sets the function CheckpointFrozen runs
// before each file's checkpoint (#209), and returns a function that
// removes it.
func SetCheckpointFrozenHook(fn func(cat string) error) func() {
	old := checkpointFrozenHook
	checkpointFrozenHook = fn
	return func() { checkpointFrozenHook = old }
}

// SetQueryReturnedHook sets the hook queryGated runs between a statement
// returning and the end of its freeze watch, and returns its reset.
func SetQueryReturnedHook(f func()) func() {
	queryReturnedHook = f
	return func() { queryReturnedHook = nil }
}

// FrozenHeld reports whether a freeze holds c's reads.
func FrozenHeld(c *Connection) bool { return c.frozenHold.Load() }

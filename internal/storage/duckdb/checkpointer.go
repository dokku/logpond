package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// Background checkpoints (#204).
//
// A DuckDB checkpoint blocks every write transaction to the database it
// checkpoints, and at 2KB events during a seal one took 10-19s, longer
// than the ring buffer holds (#213). So a file-backed Connection holds
// two database files in one instance, and the writer and the
// checkpointer never use the same one: after a commit makes the file
// writes go to (cur) due, writes switch to the other file and the
// checkpointer goroutine checkpoints the old one on its own connection.
//
// The state below is guarded by Connection.mu. An operation is a
// checkpoint or a memory release run by the checkpointer: op names the
// file, and done is non-nil from the moment one is signalled until it
// ends, when it is closed. Nothing ever waits on done, or on stopDone,
// while holding mu, and the checkpointer takes mu only before and after
// its statements, so waiting for one can't deadlock.
//
// The rules that keep one database file from being open in two
// instances: a reopen or Close sets stopping, which starts no new
// operation, waits outside mu for a running one to end, and only then
// closes the instance. database/sql's DB.Close does not wait for a
// statement running on another connection, so without the wait a reopen
// would attach the files while the old instance still checkpoints them.
// It then waits, still outside mu and with stopping set, for every
// connection to the old instance to close (drain), reads included,
// before it attaches the files again.
type checkpointState struct {
	cur     int           // the file writes go to: 0 is A, 1 is B
	op      int           // the file the operation in progress is on
	running bool          // the operation has started (not only been signalled)
	done    chan struct{} // non-nil while an operation is signalled or running
	gen     uint64        // bumped by every reopen
	opSeq   uint64        // the id of the last operation that started running

	stopping bool          // a reopen or Close waits for the checkpointer
	stopDone chan struct{} // closed when that reopen or Close ends

	retryAt  [2]time.Time     // a failed or skipped file's next checkpoint, at the earliest
	skipped  [2]bool          // the file's last checkpoint was skipped (skipLocked)
	backoff  [2]time.Duration // a failed file's current backoff
	lastErr  [2]error         // a file's last checkpoint error, nil after a success
	overCap  [2]bool          // the file's WAL was past the cap at its last write
	lastWarn [2]time.Time     // the last over-cap warning per file

	wake     chan struct{}    // signals the checkpointer; buffered
	reqs     chan *pendingReq // ReleaseMemory and CheckpointIfDue requests
	quit     chan struct{}    // closed by Close
	loopDone chan struct{}    // closed when the checkpointer goroutine exits
}

// checkpointTestHooks are the seams tests use inside a background
// checkpoint.
type checkpointTestHooks struct {
	fail  func(file string) error // an error fails the checkpoint without running it
	after func(file string)       // runs once the checkpoint has returned
	turn  func()                  // runs once the wait for the turn has ended
}

// CheckpointObserver is told about background checkpoints. Kept as an
// interface so this package doesn't import Prometheus.
type CheckpointObserver interface {
	// ObserveCheckpoint reports one checkpoint of file (a catalog name),
	// the WAL size it started from, how long it took and its error.
	ObserveCheckpoint(file string, walBytes int64, d time.Duration, err error)
	// ObserveCheckpointWait reports a write that waited d for a
	// checkpoint because the file it writes to passed the WAL cap.
	ObserveCheckpointWait(d time.Duration)
	// ObserveOverCap reports a write committed to file while its WAL was
	// past the cap. warn is set when the file first crosses the cap and
	// then at most once a minute; lastErr is the last checkpoint error.
	ObserveOverCap(file string, walBytes int64, warn bool, lastErr error)
	// ObserveHeldReads reports a reopen or Close that has waited d, past
	// heldReadWarnAfter, for open connections to the old instance, and
	// the reads Query returned that are still open. It is called once per
	// wait, which goes on until they close.
	ObserveHeldReads(open int, reads []string, d time.Duration)
}

// ReopenObserver is an optional part of a CheckpointObserver: it is told
// when the reopen after a background checkpoint that invalidated the
// database fails to attach the files, with the attach's error, which
// names the file (#233). The connection stays broken until the next
// write reopens it.
type ReopenObserver interface {
	ObserveReopenFailed(err error)
}

// walCapFactor times the checkpoint threshold is the WAL cap: past it a
// write waits, for a bounded time, for the other file's checkpoint to
// end.
const walCapFactor = 4

// maxCapWait bounds how long one write waits for a checkpoint at the
// WAL cap. A variable so tests can shorten it.
var maxCapWait = 30 * time.Second

// mustCheckpointFactor times the checkpoint threshold is the WAL size at
// which a checkpoint no longer waits its turn: below it, one that finds a
// slow read running is skipped and tried again after skippedRetry.
const mustCheckpointFactor = 2

// skippedRetry is a variable so tests can shorten it.
var skippedRetry = time.Second

// The backoff before a failed file's checkpoint is retried.
const (
	minCheckpointBackoff = time.Second
	maxCheckpointBackoff = 30 * time.Second
)

// overCapWarnEvery is how often a file that stays past the cap is
// warned about again.
const overCapWarnEvery = time.Minute

func (c *Connection) startCheckpointer() {
	c.ck.op = -1
	c.ck.wake = make(chan struct{}, 1)
	c.ck.reqs = make(chan *pendingReq)
	c.ck.quit = make(chan struct{})
	c.ck.loopDone = make(chan struct{})
	go c.runCheckpointer()
}

func (c *Connection) runCheckpointer() {
	defer close(c.ck.loopDone)
	retry := time.NewTimer(time.Hour)
	retry.Stop()
	defer retry.Stop()
	for {
		select {
		case <-c.ck.quit:
			return
		case <-c.ck.wake:
			_ = c.runOp(false)
		case <-retry.C:
			c.mu.Lock()
			c.maybeStartLocked()
			c.mu.Unlock()
		case r := <-c.ck.reqs:
			r.result <- c.runRequest(r)
		}
		c.loopTurns.Add(1)
		if d, ok := c.nextRetry(); ok {
			retry.Reset(d)
		} else {
			retry.Stop()
		}
	}
}

// nextRetry is how long until a failed file that is due can be retried.
// Nothing can start on a frozen, broken, stopping or closed connection,
// so it arms no retry for one: re-arming at zero there would spin the
// loop (#144). Thaw and attachLocked wake the loop again.
func (c *Connection) nextRetry() (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen.Load() || c.broken || c.ck.stopping || c.closed {
		return 0, false
	}
	now := time.Now()
	var best time.Duration
	found := false
	for f := 0; f < 2; f++ {
		if (c.ck.lastErr[f] == nil && !c.ck.skipped[f]) || c.walBytes(f) < c.checkpointBytes {
			continue
		}
		d := c.ck.retryAt[f].Sub(now)
		if d < 0 {
			d = 0
		}
		if !found || d < best {
			best, found = d, true
		}
	}
	return best, found
}

// signalLocked starts an operation on file f and wakes the checkpointer.
func (c *Connection) signalLocked(f int) {
	c.ck.op = f
	c.ck.done = make(chan struct{})
	c.ck.running = false
	select {
	case c.ck.wake <- struct{}{}:
	default:
	}
}

// pokeLocked wakes the checkpointer loop without signalling an
// operation, so it starts one that is due or arms the retry timer for a
// file in backoff. Thaw and attachLocked call it, since nextRetry arms
// nothing while the connection is frozen or broken (#144).
func (c *Connection) pokeLocked() {
	if c.path == "" || c.ck.wake == nil {
		return
	}
	select {
	case c.ck.wake <- struct{}{}:
	default:
	}
}

// finishOpLocked ends the operation in progress, waking its waiters.
func (c *Connection) finishOpLocked() {
	if c.ck.running {
		c.rt.opEnded(c.ck.opSeq, false)
	}
	if c.ck.done != nil {
		close(c.ck.done)
		c.ck.done = nil
	}
	c.ck.running = false
	c.ck.op = -1
}

// settleOpLocked drops an operation that was signalled but has not
// started, and returns the done channel of one that is running, for
// Freeze, a reopen and Close to wait on outside mu.
func (c *Connection) settleOpLocked() chan struct{} {
	if c.ck.done == nil {
		return nil
	}
	if c.ck.running {
		return c.ck.done
	}
	c.finishOpLocked()
	return nil
}

// dueLocked reports whether file f's WAL has reached the threshold and
// it is not waiting out a backoff.
func (c *Connection) dueLocked(f int, now time.Time) bool {
	return c.walBytes(f) >= c.checkpointBytes && !now.Before(c.ck.retryAt[f])
}

// maybeStartLocked signals a checkpoint when a file is due and nothing
// else is in progress. When the file writes go to is due, writes switch
// to the other one first.
func (c *Connection) maybeStartLocked() {
	if c.path == "" || c.ck.done != nil || c.ck.stopping || c.closed || c.broken || c.frozen.Load() {
		return
	}
	now := time.Now()
	cur := c.ck.cur
	if c.dueLocked(cur, now) {
		c.ck.cur = 1 - cur
		c.signalLocked(cur)
		return
	}
	if c.dueLocked(1-cur, now) {
		c.signalLocked(1 - cur)
	}
}

// runOp runs the signalled checkpoint, if there is one, on the
// checkpointer's goroutine. A checkpoint that invalidates the database
// reopens it, once per generation.
//
// It first takes its turn at the commit gate (checkpointTurn), before the
// operation counts as running: a read that ends beside a running one
// waits for its result. Without must, a checkpoint that gets no turn is
// skipped.
func (c *Connection) runOp(must bool) error {
	c.mu.Lock()
	if c.ck.done == nil || c.ck.running {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	turn := c.checkpointTurn()
	defer func() {
		if turn != nil {
			c.commits.release(turn)
		}
	}()

	c.mu.Lock()
	if c.ck.done == nil || c.ck.running {
		c.mu.Unlock()
		return nil
	}
	if c.frozen.Load() || c.ck.stopping || c.closed || c.broken {
		c.finishOpLocked()
		c.mu.Unlock()
		return nil
	}
	// Anything may have ended and signalled operations during the turn's
	// wait, so which file it is, and how far its WAL is, is read here.
	f := c.ck.op
	must = must || c.walBytes(f) >= mustCheckpointFactor*c.checkpointBytes
	if !must && turn == nil && !c.set.single() {
		c.skipLocked(f)
		c.mu.Unlock()
		return nil
	}
	id := c.startOpLocked()
	gen, conn := c.ck.gen, c.ckptConn
	wal := c.walBytes(f)
	c.mu.Unlock()

	raise, err := c.checkpointThreads(conn, turn)
	var d time.Duration
	if err == nil {
		d, err = c.checkpointFile(conn, f)
	}
	raise()

	c.mu.Lock()
	c.recordLocked(f, gen, err)
	stopDone := c.endOpLocked(id, gen, err)
	c.mu.Unlock()
	c.observeCheckpoint(f, wal, d, err)
	if stopDone != nil {
		if _, rerr := c.finishReopen(context.Background(), stopDone); rerr != nil {
			if obs, ok := c.opts.Observer.(ReopenObserver); ok {
				obs.ObserveReopenFailed(rerr)
			}
			err = errors.Join(err, rerr)
		}
	}
	return err
}

// checkpointTurn waits until no read runs on the segment, as a commit
// does, and returns with the gate closed, so that the threads can be
// lowered at once (lowerThreads). It returns nil when it gets no such
// turn: a slow read runs, or a freeze, a reopen or a close opened the
// gate. An instance on one thread needs none.
//
// It waits without mu, so a reopen or a freeze can come and go meanwhile
// and drop an operation that was signalled: the caller looks at the
// state again, and signals its operation only then.
func (c *Connection) checkpointTurn() *commitHold {
	if th := c.testCheckpoint.Load(); th != nil && th.turn != nil {
		defer th.turn()
	}
	if c.set.single() || c.commits.slow() {
		return nil
	}
	left := commitReadWait
	h, err := c.holdCommits(context.Background(), &left)
	if err != nil {
		return nil
	}
	if !c.commits.quiet(h) {
		c.commits.release(h)
		return nil
	}
	return h
}

// skipLocked ends the operation signalled for file f without running it
// and has it tried again soon.
func (c *Connection) skipLocked(f int) {
	c.ck.skipped[f] = true
	c.ck.retryAt[f] = time.Now().Add(skippedRetry)
	c.finishOpLocked()
	c.maybeStartLocked()
}

// startOpLocked marks the signalled operation as running and returns
// its id.
func (c *Connection) startOpLocked() uint64 {
	c.ck.running = true
	c.ck.opSeq++
	c.rt.opStarted(c.ck.opSeq, c.ck.done)
	return c.ck.opSeq
}

// endOpLocked ends operation id. When it failed it records the id, for
// reads that ran beside it (Query). When its error invalidated the
// database it starts the reopen in the same critical section: stopping is set
// before mu is released, so Freeze, writes and reads never find the
// dead instance idle (#204). It returns the reopen's stopDone for
// finishReopen, or nil when there is nothing to reopen here.
func (c *Connection) endOpLocked(id, gen uint64, err error) chan struct{} {
	c.rt.opEnded(id, err != nil)
	c.finishOpLocked()
	if !IsInvalidated(err) {
		c.maybeStartLocked()
		return nil
	}
	// A reopen or Close already in progress handles the dead instance,
	// and one that already ran has a new generation.
	if c.closed || c.ck.stopping || c.ck.gen != gen {
		return nil
	}
	return c.beginStopLocked()
}

// beginStopLocked sets stopping for a reopen and returns the channel
// closed when it ends.
func (c *Connection) beginStopLocked() chan struct{} {
	c.ck.stopping = true
	c.commits.open()
	c.noteStateLocked()
	stopDone := make(chan struct{})
	c.ck.stopDone = stopDone
	return stopDone
}

// finishReopen reopens the database once no operation runs, ending the
// stop begun by beginStopLocked. It closes the handles under mu, waits
// outside mu for every connection to the old instance to close (drain),
// stopping the statements that run on, and only then opens the files
// again, so two instances never have them open at once (#204). It
// returns the rows each file then has (Connection.rows), read before
// another write can add to them.
func (c *Connection) finishReopen(ctx context.Context, stopDone chan struct{}) ([2]int64, error) {
	c.mu.Lock()
	old, gen := c.detachLocked()
	c.mu.Unlock()
	c.drain(old, gen, true)
	// No instance has the spill folder open now: whatever the old one
	// spilled is garbage, and on a nearly full disk it is space (#144).
	_ = os.RemoveAll(SpillDir(c.path))
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.attachLocked(ctx)
	c.ck.stopping = false
	c.noteStateLocked()
	close(stopDone)
	c.maybeStartLocked()
	return c.rows, err
}

// reopenFromLocked starts a reopen on a connection that is not already
// stopping, called with mu held: stopping is set before mu is released,
// so Freeze, writes and reads never find the dead instance idle. It
// waits outside mu for an operation in progress, then reopens, and
// returns without mu.
func (c *Connection) reopenFromLocked(ctx context.Context) ([2]int64, error) {
	stopDone := c.beginStopLocked()
	wait := c.settleOpLocked()
	c.mu.Unlock()
	if wait != nil {
		<-wait
	}
	return c.finishReopen(ctx, stopDone)
}

// checkpointFile checkpoints file f on conn, the checkpointer's own
// connection. The statement is never cancelled: a cancelled checkpoint
// runs to the end anyway and only reports "Interrupted" (#204).
func (c *Connection) checkpointFile(conn *sql.Conn, f int) (time.Duration, error) {
	if hook := c.opts.BeforeCheckpoint; hook != nil {
		hook(catalogs[f])
	}
	start := time.Now()
	var err error
	th := c.testCheckpoint.Load()
	if th != nil && th.fail != nil {
		err = th.fail(catalogs[f])
	}
	if err == nil {
		err = c.setBackgroundMerges(context.Background(), conn, f)
	}
	if err == nil {
		_, err = conn.ExecContext(context.Background(), "CHECKPOINT "+quoteIdent(catalogs[f]))
	}
	if th != nil && th.after != nil {
		th.after(catalogs[f])
	}
	d := time.Since(start)
	if err != nil {
		c.noteCheckpointMemory(err)
		return d, fmt.Errorf("checkpointing %s: %w", catalogs[f], err)
	}
	c.memoryFailedAt.Store(0)
	return d, nil
}

// checkpointThreads readies the instance for a checkpoint with what
// checkpointTurn returned. With a turn that is one thread, for the reads
// beside the checkpoint too, and the gate opens again. Without one the
// checkpoint runs on every thread. The caller calls raise once its
// checkpoints have returned, before any reopen.
func (c *Connection) checkpointThreads(conn *sql.Conn, turn *commitHold) (raise func(), err error) {
	if turn == nil {
		if !c.set.single() {
			slog.Default().Warn("checkpointing on every thread beside a slow search", "path", c.path)
		}
		return func() {}, nil
	}
	exec := connExec(conn)
	err = c.set.lowerThreads(context.Background(), exec)
	c.commits.release(turn)
	if err != nil {
		return func() {}, fmt.Errorf("setting one thread for a checkpoint: %w", err)
	}
	return func() { c.raiseThreads(exec) }, nil
}

// raiseThreads gives the instance its threads back after a checkpoint,
// also a failed one. An instance the checkpoint invalidated is reopened
// with them.
func (c *Connection) raiseThreads(exec execer) {
	err := c.set.raiseThreads(context.Background(), exec)
	for range 20 {
		if err == nil || IsInvalidated(err) || isClosedDB(err) {
			return
		}
		// The statement can run out of memory like any other.
		time.Sleep(10 * time.Millisecond)
		c.set.mu.Lock()
		err = c.set.applyThreadsLocked(context.Background(), exec)
		c.set.mu.Unlock()
	}
	if err != nil {
		slog.Default().Warn("restoring the threads after a checkpoint", "path", c.path, "error", err)
	}
}

// recordLocked keeps a checkpoint's result for the backoff and the
// over-cap warnings, unless the database was reopened meanwhile.
func (c *Connection) recordLocked(f int, gen uint64, err error) {
	if c.ck.gen != gen {
		return
	}
	c.ck.skipped[f] = false
	if err == nil {
		c.ck.lastErr[f] = nil
		c.ck.backoff[f] = 0
		c.ck.retryAt[f] = time.Time{}
		return
	}
	c.ck.lastErr[f] = err
	switch {
	case c.ck.backoff[f] == 0:
		c.ck.backoff[f] = minCheckpointBackoff
	case c.ck.backoff[f] < maxCheckpointBackoff:
		c.ck.backoff[f] *= 2
		if c.ck.backoff[f] > maxCheckpointBackoff {
			c.ck.backoff[f] = maxCheckpointBackoff
		}
	}
	c.ck.retryAt[f] = time.Now().Add(c.ck.backoff[f])
}

func (c *Connection) observeCheckpoint(f int, wal int64, d time.Duration, err error) {
	if c.opts.Observer != nil {
		c.opts.Observer.ObserveCheckpoint(catalogs[f], wal, d, err)
	}
}

// insertFile is InsertBatch on a file-backed connection: the batch is
// committed to the file writes go to, and a checkpoint that becomes due
// is signalled to the checkpointer. The writer never waits for a
// checkpoint except at the WAL cap, and then only while one of the other
// file is in progress, for at most maxCapWait in all; past that, or
// while checkpoints are failing, it writes past the cap (#204). Every
// wait ends by checking the connection's state again from the top.
func (c *Connection) insertFile(ctx context.Context, events []ingest.Event) error {
	var waited time.Duration
	// The commit's turn at the gate (commitGate). It is taken without mu,
	// before the transaction begins, and given up before any other wait:
	// reads behind the gate hold connections that a reopen waits for.
	var turn *commitHold
	left := commitReadWait
	pass := func() {
		if turn != nil {
			c.commits.release(turn)
			turn = nil
		}
	}
	defer pass()
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return errClosed
		}
		if c.frozen.Load() {
			c.mu.Unlock()
			return ErrFrozen
		}
		if c.ck.stopping {
			ch := c.ck.stopDone
			c.mu.Unlock()
			pass()
			if err := c.waitStop(ctx, ch); err != nil {
				return err
			}
			continue
		}
		if c.broken {
			pass()
		}
		if err := c.ensureOpenLocked(ctx); err != nil {
			c.mu.Unlock()
			return err
		}
		f := c.ck.cur
		capBytes := walCapFactor * c.checkpointBytes
		wal := c.walBytes(f)
		if wal >= capBytes && c.ck.done != nil && c.ck.op != f && waited < maxCapWait {
			ch := c.ck.done
			c.mu.Unlock()
			pass()
			start := time.Now()
			t := time.NewTimer(maxCapWait - waited)
			select {
			case <-ch:
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			}
			t.Stop()
			waited += time.Since(start)
			continue
		}
		if !c.commits.holds(turn) {
			c.mu.Unlock()
			pass()
			var err error
			if turn, err = c.holdCommits(ctx, &left); err != nil {
				return err
			}
			continue
		}
		if waited > 0 && c.opts.Observer != nil {
			// One write that waited, however many times it woke.
			d := waited
			defer c.opts.Observer.ObserveCheckpointWait(d)
		}
		over := wal >= capBytes
		if err := c.insertLocked(ctx, events, catalogs[f]); err != nil {
			if needsReopenAfterWrite(err) {
				// Under mu since this write started, so no reopen ran or
				// is in progress: start one before releasing mu.
				return c.settleFailedStore(ctx, events, f, err)
			}
			c.mu.Unlock()
			return err
		}
		if c.rows[f] >= 0 {
			c.rows[f] += int64(len(events))
		}
		var warn bool
		var lastErr error
		if over {
			now := time.Now()
			if !c.ck.overCap[f] || now.Sub(c.ck.lastWarn[f]) >= overCapWarnEvery {
				warn = true
				c.ck.lastWarn[f] = now
			}
			lastErr = c.ck.lastErr[f]
			if lastErr == nil {
				lastErr = c.ck.lastErr[1-f]
			}
		}
		c.ck.overCap[f] = over
		c.maybeStartLocked()
		c.mu.Unlock()
		if over && c.opts.Observer != nil {
			c.opts.Observer.ObserveOverCap(catalogs[f], wal, warn, lastErr)
		}
		return nil
	}
}

// settleFailedStore reopens the database after a store of events in file
// f that failed with err, and returns what InsertBatch does: nil when a
// failed COMMIT had stored them after all (commitError). The replay
// decides that, and the count is exact: a commit is stored whole or not
// at all, and no other write gets in between, since stopping is set
// before mu, held here, is released.
func (c *Connection) settleFailedStore(ctx context.Context, events []ingest.Event, f int, err error) error {
	var ce *commitError
	commit := errors.As(err, &ce)
	if commit {
		// As the commit itself, so the outcome does not stay unknown.
		ctx = context.WithoutCancel(ctx)
	}
	before := c.rows[f]
	rows, rerr := c.reopenFromLocked(ctx)
	if rerr != nil {
		return errors.Join(err, rerr)
	}
	if !commit || before < 0 || rows[f] != before+int64(len(events)) {
		return err
	}
	c.markStored(events, catalogs[f])
	slog.Default().Warn("DuckDB reported a failure for events that it had stored; they are not stored again",
		"path", c.path, "count", len(events), "err", err)
	return nil
}

// waitStop waits for a reopen or Close to end, or for Close to start.
func (c *Connection) waitStop(ctx context.Context, ch chan struct{}) error {
	select {
	case <-ch:
		return nil
	case <-c.ck.quit:
		return errClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// reopen closes the database and opens its files again, unless the
// generation gen has already been reopened. It first sets stopping and
// waits, outside mu, for an operation in progress, so the old instance
// never runs next to the new one (#204).
func (c *Connection) reopen(ctx context.Context, gen uint64) error {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return errClosed
		}
		if c.ck.gen != gen {
			c.mu.Unlock()
			return nil
		}
		if c.ck.stopping {
			ch := c.ck.stopDone
			c.mu.Unlock()
			if err := c.waitStop(context.Background(), ch); err != nil {
				return err
			}
			continue
		}
		break
	}
	_, err := c.reopenFromLocked(ctx)
	return err
}

// closeFile is Close on a file-backed connection: it stops the
// checkpointer, waits for an operation in progress, closes the
// database, waits outside mu for every connection to the instance to
// close (drain), so the files can be removed once it returns, and then
// wakes everything waiting on the connection, which finds it closed.
func (c *Connection) closeFile() error {
	for {
		c.mu.Lock()
		if c.closed {
			// Another Close may still be draining.
			ch := c.ck.stopDone
			c.mu.Unlock()
			<-ch
			return nil
		}
		if c.ck.stopping {
			ch := c.ck.stopDone
			c.mu.Unlock()
			<-ch
			continue
		}
		break
	}
	c.ck.stopping = true
	c.commits.open()
	c.noteStateLocked()
	stopDone := make(chan struct{})
	c.ck.stopDone = stopDone
	wait := c.settleOpLocked()
	close(c.ck.quit)
	c.mu.Unlock()
	if wait != nil {
		<-wait
	}
	<-c.ck.loopDone
	// Nothing replaces the connection while stopping is set. The SET
	// waits for reads as the drain below does, so it runs without mu.
	c.mu.Lock()
	conn, fold := c.conn, c.conn != nil && !c.broken && !c.closeDry
	c.mu.Unlock()
	if fold {
		// The close's checkpoint runs on one thread too, or not at all.
		fold = c.set.lowerThreads(context.Background(), connExec(conn)) == nil &&
			c.setMerges(context.Background(), conn, 0, 1) == nil
	}
	c.mu.Lock()
	c.closed = true
	c.noteStateLocked()
	c.releaseFrozenLocked()
	if fold {
		// When this fails, the rows stay in the WALs.
		_, _ = c.conn.ExecContext(context.Background(), "PRAGMA enable_checkpoint_on_shutdown")
	}
	db, err := c.closeHandlesLocked()
	gen := c.ck.gen
	c.mu.Unlock()
	c.drain(db, gen, false)
	close(stopDone)
	return err
}

// Requests the checkpointer runs for other callers.
type reqKind int

const (
	reqCheckpoint reqKind = iota
	reqRelease
	reqCheckpointAll
)

// CheckpointAll checkpoints both files now, whether due or not, on the
// checkpointer. Tests use it to put every row in its file. Checkpointing
// the file writes go to fails while a write transaction is open on it,
// so it is meant for a connection that takes no writes meanwhile.
func (c *Connection) CheckpointAll(ctx context.Context) error {
	if c.path == "" {
		return nil
	}
	_, err := c.request(ctx, opRequest{kind: reqCheckpointAll})
	return err
}

type opRequest struct {
	kind  reqKind
	limit string // reqRelease's memory limit
}

type pendingReq struct {
	opRequest
	result chan reqResult
}

type reqResult struct {
	ran bool
	err error
}

// request runs r on the checkpointer and waits for its result.
func (c *Connection) request(ctx context.Context, r opRequest) (bool, error) {
	if c.frozen.Load() {
		if r.kind == reqRelease {
			return false, ErrFrozen
		}
		return false, nil
	}
	p := &pendingReq{opRequest: r, result: make(chan reqResult, 1)}
	select {
	case c.ck.reqs <- p:
	case <-c.ck.quit:
		return false, errClosed
	case <-ctx.Done():
		return false, ctx.Err()
	}
	select {
	case res := <-p.result:
		return res.ran, res.err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// claimLocked takes mu with no operation signalled, running any that a
// writer signalled first. It returns with mu held.
func (c *Connection) claimLocked() {
	for {
		c.mu.Lock()
		if c.ck.done == nil {
			return
		}
		c.mu.Unlock()
		_ = c.runOp(false)
	}
}

// requestStateLocked is the error a request returns on a connection
// that is closing, reopening or frozen, nil when it can run.
func (c *Connection) requestStateLocked(r *pendingReq) (bool, error) {
	if c.closed || c.ck.stopping {
		return true, errClosed
	}
	if c.frozen.Load() {
		if r.kind == reqRelease {
			return true, ErrFrozen
		}
		return true, nil
	}
	return false, nil
}

func (c *Connection) runRequest(r *pendingReq) reqResult {
	c.claimLocked()
	if stop, err := c.requestStateLocked(r); stop {
		c.mu.Unlock()
		return reqResult{err: err}
	}
	if err := c.ensureOpenLocked(context.Background()); err != nil {
		c.mu.Unlock()
		return reqResult{err: err}
	}
	if r.kind == reqCheckpointAll {
		c.mu.Unlock()
		var errs []error
		for f := 0; f < 2; f++ {
			c.claimLocked()
			if stop, err := c.requestStateLocked(r); stop {
				c.mu.Unlock()
				return reqResult{ran: f > 0, err: err}
			}
			c.signalLocked(f)
			c.mu.Unlock()
			if err := c.runOp(true); err != nil {
				errs = append(errs, err)
			}
		}
		return reqResult{ran: true, err: errors.Join(errs...)}
	}
	if r.kind == reqCheckpoint {
		cur := c.ck.cur
		switch {
		case c.walBytes(cur) >= c.checkpointBytes:
			c.ck.cur = 1 - cur
			c.signalLocked(cur)
		case c.walBytes(1-cur) >= c.checkpointBytes:
			c.signalLocked(1 - cur)
		default:
			c.mu.Unlock()
			return reqResult{}
		}
		c.mu.Unlock()
		return reqResult{ran: true, err: c.runOp(true)}
	}
	return c.runRelease(r)
}

// runRelease is ReleaseMemory on the checkpointer, called with mu held
// and no operation running. It checkpoints the file writes do not
// go to, switches writes to it and checkpoints the other, then, under
// mu and only if the connection is still not frozen, evicts the cached
// blocks and sets the limit. The release is one operation from start to
// end, so no other checkpoint starts beside it.
func (c *Connection) runRelease(r *pendingReq) reqResult {
	c.mu.Unlock()
	// One turn, before the operation counts as running (see runOp), for
	// both checkpoints. The release is not tried again, so it also runs
	// without one.
	turn := c.checkpointTurn()
	c.mu.Lock()
	stop, err := c.requestStateLocked(r)
	if !stop {
		// A reopen during the wait may have failed.
		err = c.ensureOpenLocked(context.Background())
	}
	if stop || err != nil {
		c.mu.Unlock()
		if turn != nil {
			c.commits.release(turn)
		}
		return reqResult{ran: true, err: err}
	}
	// A write may have signalled a checkpoint during the wait. That is
	// always of the file writes do not go to, so the release takes it over.
	f := 1 - c.ck.cur
	if c.ck.done == nil {
		c.signalLocked(f)
	}
	id := c.startOpLocked()
	gen, conn := c.ck.gen, c.ckptConn
	c.mu.Unlock()
	raise, terr := c.checkpointThreads(conn, turn)
	for step := 0; step < 2; step++ {
		file := f
		wal := c.walBytes(file)
		var d time.Duration
		err := terr
		if err == nil {
			d, err = c.checkpointFile(conn, file)
		}
		if err != nil || step == 1 {
			raise()
		}
		c.mu.Lock()
		c.recordLocked(file, gen, err)
		if err != nil {
			stopDone := c.endOpLocked(id, gen, err)
			c.mu.Unlock()
			c.observeCheckpoint(file, wal, d, err)
			if stopDone != nil {
				if _, rerr := c.finishReopen(context.Background(), stopDone); rerr != nil {
					err = errors.Join(err, rerr)
				}
			}
			return reqResult{ran: true, err: err}
		}
		if step == 0 {
			// A Freeze, reopen or Close that came in during the first
			// checkpoint would otherwise wait for a second one too.
			if stop, err := c.requestStateLocked(r); stop {
				raise()
				c.finishOpLocked()
				c.maybeStartLocked()
				c.mu.Unlock()
				c.observeCheckpoint(file, wal, d, nil)
				return reqResult{ran: true, err: err}
			}
			// Writes go to the file just checkpointed while the other one
			// is checkpointed.
			old := c.ck.cur
			c.ck.cur = file
			c.ck.op = old
			f = old
		}
		c.mu.Unlock()
		c.observeCheckpoint(file, wal, d, nil)
	}
	// The eviction's 1MB limit applies to the whole instance, so no read
	// may run beside it (#297): wait for the running ones, keeping new
	// ones out, before taking mu. Every way out of the wait, a Close
	// included, goes on to the check under mu, which ends the operation
	// that Close, Freeze and reopens wait for.
	werr := c.reads.hold(context.Background(), releaseReadWait, c.ck.quit)
	defer c.reads.release()
	// Freeze, a reopen or Close may have come in while the checkpoints
	// ran or reads finished; the eviction runs only on a connection that
	// takes writes.
	c.mu.Lock()
	defer c.mu.Unlock()
	if stop, err := c.requestStateLocked(r); stop {
		c.finishOpLocked()
		return reqResult{ran: true, err: err}
	}
	if werr != nil && !errors.Is(werr, errReadsRunning) {
		// Only quit ends the wait otherwise, and Close then sets
		// stopping under mu before it closes quit.
		c.finishOpLocked()
		return reqResult{ran: true, err: werr}
	}
	err = c.evictOrCapLocked(context.Background(), r.limit, werr)
	c.finishOpLocked()
	c.maybeStartLocked()
	return reqResult{ran: true, err: err}
}

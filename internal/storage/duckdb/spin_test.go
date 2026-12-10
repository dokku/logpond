package duckdb_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #144: a connection whose failed checkpoint is due again must not spin
// the checkpointer while it is frozen or broken; nothing may start then,
// so the retry timer must not be armed. Once the connection is thawed or
// attached again, the failed file is retried.

// failingDue opens a two-file connection whose checkpoints fail, writes
// past the threshold, waits for the first failure, then lets the backoff
// pass, so the file is due and its retry time has come.
func failingDue(t *testing.T) (*duckdb.Connection, *atomic.Bool, *ckptRecorder) {
	t.Helper()
	c, _, rec := openTwoFile(t, nil, nil)
	var fail atomic.Bool
	fail.Store(true)
	duckdb.SetCheckpointTestHooks(c, func(string) error {
		if fail.Load() {
			return errors.New("injected checkpoint failure")
		}
		return nil
	}, nil)
	mustInsert(t, c, batchOverThreshold("one"))
	deadline := time.Now().Add(5 * time.Second)
	for rec.snapshot().failed == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rec.snapshot().failed == 0 {
		t.Fatal("the injected checkpoint never failed")
	}
	return c, &fail, rec
}

// turnsOver counts the checkpointer's loop turns over d, after the
// first backoff (1s) has passed.
func turnsOver(c *duckdb.Connection, d time.Duration) int64 {
	time.Sleep(1500 * time.Millisecond)
	before := duckdb.LoopTurns(c)
	time.Sleep(d)
	return duckdb.LoopTurns(c) - before
}

func TestCheckpointer_FrozenFailedDueDoesNotSpin(t *testing.T) {
	c, fail, rec := failingDue(t)
	if err := c.Freeze(context.Background()); err != nil {
		t.Fatalf("freeze: %v", err)
	}
	if n := turnsOver(c, time.Second); n > 5 {
		t.Fatalf("checkpointer turned %d times in 1s on a frozen connection", n)
	}
	fail.Store(false)
	okBefore := rec.snapshot().ok
	c.Thaw()
	deadline := time.Now().Add(5 * time.Second)
	for rec.snapshot().ok == okBefore && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rec.snapshot().ok == okBefore {
		t.Fatal("the failed file was not checkpointed after Thaw")
	}
}

func TestCheckpointer_BrokenFailedDueDoesNotSpin(t *testing.T) {
	c, fail, rec := failingDue(t)
	duckdb.SetBrokenForTest(c, true)
	if n := turnsOver(c, time.Second); n > 5 {
		t.Fatalf("checkpointer turned %d times in 1s on a broken connection", n)
	}
	fail.Store(false)
	okBefore := rec.snapshot().ok
	duckdb.SetBrokenForTest(c, false)
	deadline := time.Now().Add(5 * time.Second)
	for rec.snapshot().ok == okBefore && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rec.snapshot().ok == okBefore {
		t.Fatal("the failed file was not checkpointed after the attach")
	}
}

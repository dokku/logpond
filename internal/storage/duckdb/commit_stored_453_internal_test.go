package duckdb

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

var errReply = errors.New("Out of Memory Error: failed to allocate data of size 2.0 KiB")

func splitEvents(n int) []ingest.Event {
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: time.Date(2026, 5, 12, 14, 0, 0, i*1000, time.UTC), Source: "default",
			Message: "hello", Rest: `{"k-1":1,"message":}`, MessageAt: 19}
	}
	return evs
}

// failReply makes the next COMMIT report a failure after it has stored
// its batch, as DuckDB 2.0 does when there is no memory for its result.
func failReply(t *testing.T, c *Connection, also func()) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commitReply = func(err error) error {
		c.commitReply = nil
		if err != nil {
			t.Errorf("the commit itself failed: %v", err)
		}
		if also != nil {
			also()
		}
		return errReply
	}
}

func wantRows(t *testing.T, c *Connection, when string, want int) {
	t.Helper()
	if n, err := c.RowCount(context.Background()); err != nil || n != int64(want) {
		t.Fatalf("%s: %d rows, %v, want %d", when, n, err, want)
	}
}

// A batch that DuckDB stored although its COMMIT returned an error is
// reported as stored, so nobody stores it again (#453).
func TestInsertBatch_StoredDespiteCommitError(t *testing.T) {
	never := int64(1) << 40
	release := make(chan struct{})
	// File b's own table is already past a cap of a few bytes.
	defer SetMaxCapWait(time.Millisecond)()
	for _, tc := range []struct {
		name   string
		n      int
		file   int
		legacy bool
		opts   OpenOptions
		ready  func(c *Connection)
		reply  func(cancel func())
	}{
		{name: "file a", n: 7, opts: OpenOptions{CheckpointBytes: never}},
		{name: "file b", n: 7, file: 1, opts: OpenOptions{CheckpointBytes: never}},
		{name: "more than a row group", n: 5000, opts: OpenOptions{CheckpointBytes: never, RowGroupSize: 2048}},
		{name: "file from before #143", n: 7, legacy: true, opts: OpenOptions{CheckpointBytes: never}},
		{name: "cancelled meanwhile", n: 7, opts: OpenOptions{CheckpointBytes: never}, reply: func(cancel func()) { cancel() }},
		{name: "reopen folds the WAL", n: 7, opts: OpenOptions{CheckpointBytes: never,
			RaiseReplay: func() ReplayGrant { return ReplayGrant{Ceiling: 512 << 20} }},
			ready: func(c *Connection) { c.memoryFailedAt.Store(128 << 20) }},
		// The first batch makes file a due, so the second goes to file b
		// while a is checkpointed.
		{name: "beside a checkpoint", n: 7, file: 1, opts: OpenOptions{CheckpointBytes: 1, MaxThreads: 1, EventSize: 1024,
			BeforeCheckpoint: func(string) { <-release }},
			reply: func(func()) { close(release) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			path := filepath.Join(t.TempDir(), "s.duckdb")
			if tc.legacy {
				raw, err := Open(ctx, "", "")
				if err != nil {
					t.Fatal(err)
				}
				for _, s := range []string{"ATTACH " + quoteString(path) + " AS x",
					strings.Replace(LegacySchemaSQL, "EXISTS events", "EXISTS x.events", 1), "DETACH x"} {
					if _, err := raw.Conn().ExecContext(ctx, s); err != nil {
						t.Fatal(err)
					}
				}
				_ = raw.Close()
			}
			tc.opts.MemoryLimit = "128MB"
			c, err := OpenWith(ctx, path, tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if tc.opts.CheckpointBytes == never {
				c.mu.Lock()
				c.ck.cur = tc.file
				c.mu.Unlock()
			}
			if err := c.InsertBatch(ctx, splitEvents(3)); err != nil {
				t.Fatal(err)
			}
			if tc.ready != nil {
				tc.ready(c)
			}
			c.mu.Lock()
			if c.ck.cur != tc.file {
				t.Errorf("writes go to file %d, want %d", c.ck.cur, tc.file)
			}
			gen := c.ck.gen
			c.mu.Unlock()
			failReply(t, c, func() {
				if beside := c.ck.done != nil; beside != (tc.opts.BeforeCheckpoint != nil) {
					t.Errorf("a checkpoint is in progress: %v", beside)
				}
				if tc.reply != nil {
					tc.reply(cancel)
				}
			})
			evs := splitEvents(tc.n)
			if err := c.InsertBatch(ctx, evs); err != nil {
				t.Fatalf("the batch is stored, and its store gave %v", err)
			}
			c.mu.Lock()
			if c.ck.gen == gen {
				t.Error("the database was not reopened")
			}
			c.mu.Unlock()
			if evs[0].IsSplit() == tc.legacy {
				t.Errorf("the stored event is split %v", evs[0].IsSplit())
			}
			wantRows(t, c, "after the error", 3+tc.n)
			if folded := c.walBytes(0) == 0; tc.ready != nil && !folded {
				t.Error("the reopen did not fold the WAL")
			}
			if err := c.InsertBatch(context.Background(), splitEvents(2)); err != nil {
				t.Fatal(err)
			}
			wantRows(t, c, "after one more batch", 5+tc.n)
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if c, err = OpenWith(context.Background(), path, tc.opts); err != nil {
				t.Fatal(err)
			}
			wantRows(t, c, "opened again", 5+tc.n)
		})
	}
}

// A COMMIT that failed and stored nothing is still an error.
func TestInsertBatch_CommitErrorNotStored(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, filepath.Join(t.TempDir(), "s.duckdb"), "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if err := c.InsertBatch(ctx, splitEvents(3)); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	c.inTx = func() {
		c.inTx = nil
		if _, err := c.conn.ExecContext(ctx, "ROLLBACK"); err != nil {
			t.Error(err)
		}
	}
	c.mu.Unlock()
	var ce *commitError
	if err := c.InsertBatch(ctx, splitEvents(7)); !errors.As(err, &ce) {
		t.Fatalf("a commit that stored nothing gave %v", err)
	}
	wantRows(t, c, "after the error", 3)
	if err := c.InsertBatch(ctx, splitEvents(7)); err != nil {
		t.Fatal(err)
	}
	wantRows(t, c, "after the retry", 10)
}

// While the reopen fails nobody knows whether the batch is stored. It is
// an error then, so that no event is lost, and the files are counted
// again at the next open.
func TestInsertBatch_CommitErrorReopenFails(t *testing.T) {
	ctx := context.Background()
	fail := errors.New("no such luck")
	var attach error
	c, err := OpenWith(ctx, filepath.Join(t.TempDir(), "s.duckdb"), OpenOptions{MemoryLimit: "128MB",
		BeforeAttach: func() error { return attach }})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	attach = fail
	failReply(t, c, nil)
	err = c.InsertBatch(ctx, splitEvents(7))
	if !errors.Is(err, errReply) || !errors.Is(err, fail) {
		t.Fatalf("got %v, want the commit's error and the reopen's", err)
	}
	attach = nil
	if err := c.InsertBatch(ctx, splitEvents(7)); err != nil {
		t.Fatal(err)
	}
	wantRows(t, c, "stored twice", 14)
	failReply(t, c, nil)
	if err := c.InsertBatch(ctx, splitEvents(5)); err != nil {
		t.Fatalf("the batch is stored, and its store gave %v", err)
	}
	wantRows(t, c, "the next one once", 19)
}

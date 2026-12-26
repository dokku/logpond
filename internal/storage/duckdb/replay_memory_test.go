package duckdb_test

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #236: opening a segment replays its files' WALs, which must run under
// the segment's memory limit, spilling what does not fit, rather than
// under DuckDB's default of 80% of RAM.

const (
	// replayRows rows of about 1KB leave a WAL several times
	// replayLimit.
	replayRows  = 50_000
	replayLimit = "16MB"
	// replayMaxUsage is the most DuckDB may hold in memory right after
	// an ATTACH at replayLimit (16MB is 15.2MiB), with slack.
	replayMaxUsage = 24 << 20
	// replayMinWAL keeps the fixture's WAL large enough that a replay
	// at DuckDB's default limit, which holds about the WAL in memory,
	// cannot pass the check by accident.
	replayMinWAL = 40 << 20
)

// noCheckpoints keeps Logpond's own checkpointer from ever checkpointing.
const noCheckpoints = int64(1) << 50

// writeWAL writes replayRows events to c's file A with no checkpoint,
// so they stay in its WAL.
func writeWAL(t *testing.T, c *duckdb.Connection) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < replayRows; i += 2000 {
		stmt := fmt.Sprintf(`INSERT INTO a.events ("timestamp", service, level, message, host, source, attributes, rest) SELECT TIMESTAMP '2026-05-12 14:00:00' + to_microseconds(range + %d),
			'web', 'info', 'GET / ' || range, 'host', 'default', '{}', repeat('x', 900) || (range + %d)
			FROM range(2000)`, i, i)
		if _, err := c.Conn().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
}

// replayFixture leaves a closed segment file whose rows are all in its
// WAL, and returns its path.
func replayFixture(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{CheckpointBytes: noCheckpoints})
	if err != nil {
		t.Fatal(err)
	}
	writeWAL(t, c)
	if _, err := c.Conn().ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown"); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	requireWAL(t, path)
	return path
}

// requireWAL fails unless path's WAL holds at least replayMinWAL.
func requireWAL(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path + ".wal")
	if err != nil {
		t.Fatalf("the WAL: %v", err)
	}
	if st.Size() < replayMinWAL {
		t.Fatalf("the WAL is %d bytes, want at least %d for the check to mean anything", st.Size(), replayMinWAL)
	}
	return st.Size()
}

// replayUsage records what DuckDB holds in memory right after each
// ATTACH, until the returned function is called.
type replayUsage struct {
	mu   sync.Mutex
	seen []int64
}

func (u *replayUsage) hook(t *testing.T) func() {
	return duckdb.SetReplayTestHooks(nil, func(q driver.QueryerContext) {
		rows, err := q.QueryContext(context.Background(), "SELECT sum(memory_usage_bytes)::BIGINT FROM duckdb_memory()", nil)
		if err != nil {
			t.Errorf("reading duckdb_memory(): %v", err)
			return
		}
		defer rows.Close()
		vals := make([]driver.Value, 1)
		if err := rows.Next(vals); err != nil && !errors.Is(err, io.EOF) {
			t.Errorf("reading duckdb_memory(): %v", err)
			return
		}
		n, _ := vals[0].(int64)
		u.mu.Lock()
		u.seen = append(u.seen, n)
		u.mu.Unlock()
	})
}

func (u *replayUsage) check(t *testing.T, what string) {
	t.Helper()
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.seen) != 2 {
		t.Fatalf("%s: the hook ran after %d ATTACHes, want 2", what, len(u.seen))
	}
	for i, n := range u.seen {
		if n > replayMaxUsage {
			t.Errorf("%s: DuckDB held %d bytes after ATTACH %d, over %d at a %s limit", what, n, i, replayMaxUsage, replayLimit)
		}
	}
	u.seen = nil
}

func requireRows(t *testing.T, c *duckdb.Connection) {
	t.Helper()
	n, err := c.RowCount(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n != replayRows {
		t.Fatalf("got %d rows back, want %d", n, replayRows)
	}
}

// TestOpen_ReplaysWALWithinMemoryLimit opens a file whose rows are all in
// its WAL at a limit a third of the WAL: the replay spills rather than
// holding the WAL in memory.
func TestOpen_ReplaysWALWithinMemoryLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 50MB WAL")
	}
	path := replayFixture(t)
	var u replayUsage
	defer u.hook(t)()
	c, err := duckdb.OpenWith(context.Background(), path, duckdb.OpenOptions{MemoryLimit: replayLimit, CheckpointBytes: noCheckpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	u.check(t, "open")
	requireRows(t, c)
}

// TestReopen_ReplaysWALWithinLoweredLimit lowers a segment's limit, as a
// closed window's is lowered, then reopens it, as a failed checkpoint
// does: the replay runs under the lowered limit.
func TestReopen_ReplaysWALWithinLoweredLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 50MB WAL")
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "1GB", CheckpointBytes: noCheckpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	writeWAL(t, c)
	requireWAL(t, path)
	if err := c.SetMemoryLimit(ctx, replayLimit); err != nil {
		t.Fatal(err)
	}
	// A reopen after an invalidating error closes an instance that
	// cannot checkpoint; this one could, and would empty the WAL.
	if _, err := c.Conn().ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown"); err != nil {
		t.Fatal(err)
	}
	var u replayUsage
	defer u.hook(t)()
	if err := duckdb.ReopenForTest(ctx, c); err != nil {
		t.Fatal(err)
	}
	u.check(t, "reopen")
	requireRows(t, c)
}

// replayAbortRepro is how many times TestOpen_ReplayCannotSpillRepro
// runs its replay, each in a child process, since DuckDB sometimes
// aborts the process on it:
//
//	go test ./internal/storage/duckdb -run ReplayCannotSpillRepro -v -wal-replay-abort-repro 20
var replayAbortRepro = flag.Int("wal-replay-abort-repro", 0, "runs of the WAL replay that cannot spill, which DuckDB 1.4.1 sometimes aborts on (0 skips it)")

var abortMessage = regexp.MustCompile(`exception_message":"[^"]*`)

const replayAbortChildEnv = "LOGPOND_REPLAY_ABORT_CHILD"

// TestOpen_ReplayCannotSpillRepro opens a file whose replay does not fit
// the limit with no room to spill (#236). Usually DuckDB 1.4.1 fails the
// ATTACH with a TransactionContext error naming
// max_temp_directory_size, the WAL stays whole and a later open with
// room gets every row back; about one run in three it aborts the
// process instead ("Segment tree index not found"). Logpond does not
// start such a replay (checkReplaySpace), so this only reproduces
// DuckDB's behaviour. Each run is a child process, and the parent
// reports how many aborted.
func TestOpen_ReplayCannotSpillRepro(t *testing.T) {
	if os.Getenv(replayAbortChildEnv) == "" {
		if *replayAbortRepro <= 0 {
			t.Skip("set -wal-replay-abort-repro to the number of runs")
		}
		aborts, fails := 0, 0
		for i := 0; i < *replayAbortRepro; i++ {
			cmd := exec.Command(os.Args[0], "-test.run=^TestOpen_ReplayCannotSpillRepro$", "-test.v")
			cmd.Env = append(os.Environ(), replayAbortChildEnv+"=1")
			out, err := cmd.CombinedOutput()
			switch {
			case err == nil && bytes.Contains(out, []byte("--- PASS")):
			case bytes.Contains(out, []byte("libc++abi: terminating")):
				aborts++
				if m := abortMessage.Find(out); m != nil {
					t.Logf("run %d aborted: %s", i, m)
				}
			default:
				fails++
				t.Logf("run %d failed: %v\n%s", i, err, out)
			}
		}
		t.Logf("aborted in %d of %d runs; %d failed otherwise", aborts, *replayAbortRepro, fails)
		return
	}
	ctx := context.Background()
	path := replayFixture(t)
	walSize := requireWAL(t, path)
	restore := duckdb.SetReplayTestHooks([]string{"SET max_temp_directory_size='1MB'"}, nil)
	t.Cleanup(restore)
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: replayLimit, CheckpointBytes: noCheckpoints})
	restore()
	if err == nil {
		_ = c.Close()
		t.Fatal("the open succeeded with no room to spill")
	}
	if !diskspace.IsFull(err) {
		t.Fatalf("the open failed with %v, not as a full disk", err)
	}
	if got := requireWAL(t, path); got != walSize {
		t.Fatalf("the WAL went from %d to %d bytes", walSize, got)
	}
	c, err = duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: replayLimit, CheckpointBytes: noCheckpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	requireRows(t, c)
}

// fakeFree makes every free-space reading return free bytes, or err.
func fakeFree(t *testing.T, free int64, err error) {
	t.Helper()
	t.Cleanup(duckdb.SetFreeSpaceForTest(func(string) (diskspace.Usage, error) {
		return diskspace.Usage{Free: free, Total: 1 << 40}, err
	}))
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// TestOpen_ReplayShortOfSpaceIsDeferred opens a file whose WAL replay
// might not fit in the free space: the open fails as a full disk, so
// the manager defers it, before any DuckDB instance exists. Nothing is
// created and the WAL stays whole, and an open with room gets every row
// back.
func TestOpen_ReplayShortOfSpaceIsDeferred(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 50MB WAL")
	}
	ctx := context.Background()
	path := replayFixture(t)
	walSize := requireWAL(t, path)
	// File B holds no rows; without it, a failed open must not create
	// it.
	for _, p := range []string{path + ".b", path + ".b.wal", path + ".tmp"} {
		if err := os.RemoveAll(p); err != nil {
			t.Fatal(err)
		}
	}
	restore := duckdb.SetFreeSpaceForTest(func(string) (diskspace.Usage, error) {
		return diskspace.Usage{Free: 1 << 20, Total: 1 << 40}, nil
	})
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: replayLimit, CheckpointBytes: noCheckpoints})
	restore()
	if err == nil {
		_ = c.Close()
		t.Fatal("the open succeeded with 1MB free")
	}
	if !diskspace.IsFull(err) {
		t.Fatalf("the open failed with %v, not as a full disk", err)
	}
	if !regexp.MustCompile(`needs .* free .* is free`).MatchString(err.Error()) {
		t.Errorf("the error does not give the space needed and free: %v", err)
	}
	if got := requireWAL(t, path); got != walSize {
		t.Fatalf("the WAL went from %d to %d bytes", walSize, got)
	}
	for _, p := range []string{path + ".b", path + ".tmp"} {
		if exists(p) {
			t.Errorf("the failed open created %s", p)
		}
	}
	c, err = duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: replayLimit, CheckpointBytes: noCheckpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	requireRows(t, c)
}

// TestReopen_ReplayShortOfSpaceIsDeferred reopens a segment, as a failed
// checkpoint does, with too little free space for its replay: the
// connection stays broken with a full-disk error, which search reports
// as segment_unavailable, until a reopen with room gets every row back.
func TestReopen_ReplayShortOfSpaceIsDeferred(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 50MB WAL")
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: replayLimit, CheckpointBytes: noCheckpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	writeWAL(t, c)
	walSize := requireWAL(t, path)
	if _, err := c.Conn().ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown"); err != nil {
		t.Fatal(err)
	}
	restore := duckdb.SetFreeSpaceForTest(func(string) (diskspace.Usage, error) {
		return diskspace.Usage{Free: 1 << 20, Total: 1 << 40}, nil
	})
	err = duckdb.ReopenForTest(ctx, c)
	restore()
	if !diskspace.IsFull(err) {
		t.Fatalf("the reopen returned %v, not a full disk", err)
	}
	broken, rerr := c.ReopenState()
	if !broken || !diskspace.IsFull(rerr) {
		t.Fatalf("after the reopen: broken %v, err %v; want broken with a full disk", broken, rerr)
	}
	if got := requireWAL(t, path); got != walSize {
		t.Fatalf("the WAL went from %d to %d bytes", walSize, got)
	}
	// The reopen emptied the spill folder and spilled nothing new.
	if spill, _ := os.ReadDir(path + ".tmp"); len(spill) > 0 {
		t.Errorf("the failed reopen left %d files in the spill folder", len(spill))
	}
	if err := duckdb.ReopenForTest(ctx, c); err != nil {
		t.Fatal(err)
	}
	requireRows(t, c)
}

// TestOpen_ReplaySpaceCheckSkipped opens files with no free space where
// the check does not apply: a WAL well under the limit, no memory limit,
// or free space that cannot be read.
func TestOpen_ReplaySpaceCheckSkipped(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 50MB WAL")
	}
	ctx := context.Background()
	open := func(t *testing.T, path, limit string) {
		t.Helper()
		c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: limit, CheckpointBytes: noCheckpoints})
		if err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
	}
	t.Run("small WAL", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "seg.duckdb")
		c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{CheckpointBytes: noCheckpoints})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Conn().ExecContext(ctx, `INSERT INTO a.events ("timestamp", service, level, message, host, source, attributes, rest) SELECT TIMESTAMP '2026-05-12 14:00:00', NULL, NULL, NULL, NULL, 'default', '{}', 'x' FROM range(1000)`); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Conn().ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown"); err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		if !exists(path + ".wal") {
			t.Fatal("no WAL")
		}
		fakeFree(t, 0, nil)
		open(t, path, replayLimit)
	})
	t.Run("no limit", func(t *testing.T) {
		path := replayFixture(t)
		fakeFree(t, 0, nil)
		open(t, path, "")
	})
	t.Run("unsupported", func(t *testing.T) {
		path := replayFixture(t)
		fakeFree(t, 0, diskspace.ErrUnsupported)
		open(t, path, replayLimit)
	})
}

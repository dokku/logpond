//go:build unix

package duckdb_test

import (
	"context"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #144: writes that fail for lack of space, made real with RLIMIT_FSIZE
// (a write past it fails with EFBIG once SIGXFSZ is ignored). The limit
// applies to the whole process, so each case runs in a re-executed
// child.

const fsizeChildEnv = "LOGPOND_FSIZE_CHILD"

// inChild re-runs the calling test in a child process and reports
// whether this is the child.
func inChild(t *testing.T) bool {
	t.Helper()
	if os.Getenv(fsizeChildEnv) == t.Name() {
		signal.Ignore(syscall.SIGXFSZ)
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
	cmd.Env = append(os.Environ(), fsizeChildEnv+"="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Fatalf("the child did not run the test:\n%s", out)
	}
	return false
}

// setFileLimit sets the soft RLIMIT_FSIZE; the hard limit is kept so
// it can be raised again.
func setFileLimit(t *testing.T, n uint64) {
	t.Helper()
	var r syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &r); err != nil {
		t.Fatal(err)
	}
	r.Cur = min(n, r.Max)
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &r); err != nil {
		t.Fatal(err)
	}
}

func fileSize(path string) int64 {
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return st.Size()
}

// A commit whose WAL write fails leaves the database usable: the batch
// is not stored, a retry once the limit is raised stores it once, and a
// reopen finds the same rows.
func TestDiskFull_CommitFailsWithoutInvalidating(t *testing.T) {
	if !inChild(t) {
		return
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	mustInsert(t, c, wide("a", 100, 0))
	wal := path + ".wal"
	setFileLimit(t, uint64(fileSize(wal))+64<<10)
	batch := wide("b", 200, time.Second)
	err = c.InsertBatch(ctx, batch)
	if err == nil {
		t.Fatal("insert past RLIMIT_FSIZE succeeded")
	}
	if !diskspace.IsFull(err) {
		t.Fatalf("IsFull(%v) = false", err)
	}
	// #326: a full disk is transient, never a row the segment refuses.
	if pe, ok := ingest.AsPoison(err); ok {
		t.Fatalf("a full disk came back as a PoisonError: %+v", pe)
	}
	if c.Broken() {
		t.Fatal("a failed commit broke the connection")
	}
	setFileLimit(t, ^uint64(0))
	if n := countRows(t, c); n != 100 {
		t.Fatalf("%d rows after the failed commit, want 100", n)
	}
	mustInsert(t, c, batch)
	if n := countRows(t, c); n != 300 {
		t.Fatalf("%d rows after the retry, want 300", n)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = duckdb.Open(ctx, path, "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if n := countRows(t, c); n != 300 {
		t.Fatalf("%d rows after a reopen, want 300", n)
	}
}

// A background checkpoint of A that fails for lack of space invalidates
// the instance; the checkpointer reopens it once the space is back, and
// every committed row of both files is there. Writes went to B while A
// was checkpointed, so the WAL write that could fail was B's.
func TestDiskFull_BackgroundCheckpointFails(t *testing.T) {
	if !inChild(t) {
		return
	}
	g := newGate()
	var attaches atomic.Int32
	c, path, rec := openTwoFile(t, g, func() { attaches.Add(1) })
	mustInsert(t, c, batchOverThreshold("a"))
	if f := g.waitEntered(t); f != "a" {
		t.Fatalf("checkpointing %s, want a", f)
	}
	// The next batch goes to B while A's checkpoint waits.
	mustInsert(t, c, wide("b", 50, time.Second))
	if fileSize(path+".b.wal") == 0 {
		t.Fatal("the second batch did not go to B's WAL")
	}
	setFileLimit(t, uint64(fileSize(path))+16<<10)
	g.open()
	deadline := time.Now().Add(10 * time.Second)
	for rec.snapshot().failed == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("A's checkpoint did not fail under the limit: %+v", rec.snapshot())
		}
		time.Sleep(5 * time.Millisecond)
	}
	setFileLimit(t, ^uint64(0))
	if n := countRows(t, c); n != 650 {
		t.Fatalf("%d rows after the failed checkpoint, want 650", n)
	}
	if c.Broken() {
		t.Fatal("broken once the space came back")
	}
	if n := attaches.Load(); n < 2 {
		t.Fatalf("%d attaches, want the checkpointer's reopen after the open", n)
	}
	mustInsert(t, c, wide("c", 10, 2*time.Second))
	if n := countRows(t, c); n != 660 {
		t.Fatalf("%d rows, want 660", n)
	}
}

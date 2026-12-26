package duckdb_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #449: a string of 4,096 bytes or more lives in blocks of its own.
// DuckDB 1.4 kept the map of those blocks without a lock, so a read of a
// column beside a commit that grew the map could crash the process. The
// writes and reads run in a child process, because a crash can't be
// recovered from. One child in two or three crashed with 1.4.1.
func TestInsertBatch_LargeStringsBesideReads(t *testing.T) {
	const env = "LOGPOND_449_CHILD"
	if dir := os.Getenv(env); dir != "" {
		writeLargeBesideReads(t, dir)
		return
	}
	for run := range 8 {
		cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Env = append(os.Environ(), env+"="+t.TempDir())
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("run %d: %v\n%.3000s", run, err, out)
		}
		if !strings.Contains(string(out), "--- PASS: "+t.Name()) {
			t.Fatalf("the child did not run the test:\n%s", out)
		}
	}
}

func writeLargeBesideReads(t *testing.T, dir string) {
	ctx := context.Background()
	path := filepath.Join(dir, "seg.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "256MB", EventSize: 1024, MaxThreads: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				var n int64
				if err := c.DB().QueryRowContext(ctx, "SELECT count(*) FROM events WHERE contains(message, 'nowhere')").Scan(&n); err != nil {
					t.Errorf("read: %v", err)
					return
				}
			}
		}()
	}
	const batches, rows = 100, 25
	want := map[string]bool{}
	for i := range batches {
		evs := make([]ingest.Event, rows)
		for j := range evs {
			id := fmt.Sprintf("%06d ", i*rows+j)
			want[id] = true
			evs[j] = ingest.Event{Timestamp: time.Now(), Source: "s", Message: id + strings.Repeat("x", 8192)}
		}
		if err := c.InsertBatch(ctx, evs); err != nil {
			t.Errorf("write %d: %v", i, err)
			break
		}
		// Logpond never writes to a file while it is checkpointed, so
		// DuckDB 1.5 has no use for its second WAL, which FilePaths
		// doesn't list.
		if extra, _ := filepath.Glob(path + "*.wal.*"); len(extra) != 0 {
			t.Errorf("DuckDB wrote %v", extra)
			break
		}
	}
	close(done)
	wg.Wait()
	rs, err := c.DB().QueryContext(ctx, "SELECT message[:7] FROM events WHERE length(message) = 8199")
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	for rs.Next() {
		var id string
		if err := rs.Scan(&id); err != nil {
			t.Fatal(err)
		}
		delete(want, id)
	}
	if err := rs.Err(); err != nil || len(want) != 0 {
		t.Errorf("%d events are missing, %v", len(want), err)
	}
}

package duckdb_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #449: since 1.5 a commit to a database that is being checkpointed, while
// a read from before its last commit is open, goes to a second WAL, <file>.wal.checkpoint, and an open after a crash then
// joins the two through <file>.wal.recovery. FilePaths and what moves,
// counts and removes a segment's files know neither, because Logpond
// never writes to the file it checkpoints (#204). The checkpoints are
// slowed down here, so a write that did would leave the second WAL to be
// seen; the plain database shows that it can be.
func TestCheckpoint_NoSecondWAL(t *testing.T) {
	ctx := context.Background()
	const slow = "SET GLOBAL debug_checkpoint_sleep_ms=100"

	plain := filepath.Join(t.TempDir(), "plain.duckdb")
	db, err := sql.Open("duckdb", plain)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{"SET GLOBAL checkpoint_threshold='1TB'", "CREATE TABLE e AS SELECT range AS i FROM range(5000)", slow} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	old, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = old.Rollback() }()
	startRead(t, old, "SELECT i FROM e")
	if _, err := db.ExecContext(ctx, "INSERT INTO e VALUES (0)"); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { _, err := db.ExecContext(ctx, "CHECKPOINT"); ended <- err }()
	seen := false
	for open := true; open; {
		select {
		case err := <-ended:
			if err != nil {
				t.Fatal(err)
			}
			open = false
		default:
			if _, err := db.ExecContext(ctx, "INSERT INTO e VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			seen = seen || len(secondWALs(t, plain)) > 0
		}
	}
	if !seen {
		t.Fatal("a commit during a plain database's checkpoint left no second WAL, so this test shows nothing")
	}

	checkpoints := &ckptRecorder{}
	path := filepath.Join(t.TempDir(), "seg.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 256 << 10, Observer: checkpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.DB().ExecContext(ctx, slow); err != nil {
		t.Fatal(err)
	}
	var read *sql.Tx // a read from before the next commit
	defer func() { _ = read.Rollback() }()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		evs := make([]ingest.Event, 20)
		for i := range evs {
			evs[i] = ingest.Event{Timestamp: time.Now(), Source: "s", Message: strings.Repeat("x", 2000)}
		}
		if err := c.InsertBatch(ctx, evs); err != nil {
			t.Fatal(err)
		}
		if read != nil {
			_ = read.Rollback()
		}
		if read, err = c.DB().BeginTx(ctx, nil); err != nil {
			t.Fatal(err)
		}
		startRead(t, read, "SELECT message FROM events")
		if got := secondWALs(t, path); len(got) > 0 {
			t.Fatalf("a write to an open segment left %v", got)
		}
	}
	if n := checkpoints.snapshot().ok; n < 3 {
		t.Fatalf("%d checkpoints ran beside the writes, want at least 3", n)
	}
}

func secondWALs(t *testing.T, path string) []string {
	t.Helper()
	got, err := filepath.Glob(path + "*.wal.*")
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// startRead reads once in tx, which starts it: DuckDB then keeps what it
// saw until tx ends.
func startRead(t *testing.T, tx *sql.Tx, query string) {
	t.Helper()
	var n int64
	if err := tx.QueryRow("SELECT count(*) FROM (" + query + ")").Scan(&n); err != nil {
		t.Fatal(err)
	}
}

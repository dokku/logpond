package duckdb_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A commit that runs out of memory part way leaves nothing behind, in
// the tables or in the WAL (#449). DuckDB 1.5 keeps the columns it had
// appended by then: every later row was mixed up, without an error.
func TestInsertBatch_CommitOutOfMemory(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	attaches, folded := 0, false
	open := func() *duckdb.Connection {
		c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", EventSize: 1024, MaxThreads: 1,
			BeforeAttach: func() error {
				// The first reopen: no checkpoint was due by then.
				if attaches++; attaches == 1 {
					folded = duckdb.WALBytesAt(path) == 0
				}
				return nil
			}})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	c := open()
	defer func() { _ = c.Close() }()

	next := 0
	stored := map[string]int{}
	insert := func() error {
		var ids []string
		events := make([]ingest.Event, 70)
		for i := range events {
			id := fmt.Sprintf("%08d", next)
			next++
			ids = append(ids, id)
			text := id + strings.Repeat("x", 8192)
			events[i] = ingest.Event{Timestamp: time.UnixMicro(int64(next)).UTC(), Source: "s", Service: id, Host: id, Level: id,
				Message: text, Rest: text, Attributes: map[string]any{"id": id}}
		}
		err := c.InsertBatch(ctx, events)
		if err == nil {
			for _, id := range ids {
				stored[id] = 0
			}
		}
		return err
	}
	check := func(when string) {
		t.Helper()
		// It reads every event at once, which takes more than a segment has.
		if _, err := c.DB().ExecContext(ctx, "SET GLOBAL memory_limit='1GB'"); err != nil {
			t.Fatal(err)
		}
		rows, err := c.Query(ctx, "SELECT epoch_us(\"timestamp\"), service, host, level, message, rest, attributes::VARCHAR FROM events")
		if err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		defer func() { _ = rows.Close() }()
		n, wrong, refused := 0, 0, 0
		for rows.Next() {
			var us int64
			var service, host, level, message, raw, attrs string
			if err := rows.Scan(&us, &service, &host, &level, &message, &raw, &attrs); err != nil {
				t.Fatalf("%s: %v", when, err)
			}
			n++
			var a struct{ ID string }
			_ = json.Unmarshal([]byte(attrs), &a)
			id := fmt.Sprintf("%08d", us-1)
			text := id + strings.Repeat("x", 8192)
			if service != id || host != id || level != id || message != text || raw != text || a.ID != id {
				wrong++
			}
			if _, ok := stored[id]; !ok {
				refused++
			}
		}
		if err := rows.Err(); err != nil || n != len(stored) || wrong+refused > 0 {
			t.Fatalf("%s: %d rows of %d stored events, %d of them mixed up, %d of failed batches, %v", when, n, len(stored), wrong, refused, err)
		}
	}

	failed := 0
	for i := range 90 {
		if err := insert(); err != nil {
			t.Fatal(err)
		}
		// The least limits stop the commit before its first column, the
		// highest while it writes the WAL, and those between half way.
		limit := fmt.Sprintf("SET GLOBAL memory_limit='%dKB'", 5500+i*16)
		duckdb.SetInTxHook(c, func() {
			// Refused when more than that is in use: the commit then works.
			_, _ = c.DB().ExecContext(ctx, limit)
		})
		restored := restoreAfterClose(t, c)
		err := insert()
		restored()
		if err != nil {
			if !strings.Contains(err.Error(), "committing: ") {
				t.Fatalf("not the commit: %v", err)
			}
			failed++
		}
		duckdb.SetInTxHook(c, nil)
		// Logpond may be replacing a database whose checkpoint ran out, and
		// what the failed commit held may not all be back yet.
		untilWorks(t, "restoring the limit", func() error {
			_, err := c.DB().ExecContext(ctx, "SET GLOBAL memory_limit='128MB'")
			return err
		})
	}
	if failed < 10 {
		t.Fatalf("only %d of 90 commits ran out of memory", failed)
	}
	t.Logf("%d of 90 commits failed", failed)
	if folded {
		t.Error("the reopen folded the WAL, and what the failed commit left with it")
	}
	check("live")
	if err := insert(); err != nil {
		t.Fatal(err)
	}
	if err := c.CheckpointAll(ctx); err != nil {
		t.Fatal(err)
	}
	check("after a checkpoint")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = open()
	check("opened again")
}

// untilWorks repeats f until it gives no error, for at most 30 seconds.
func untilWorks(t *testing.T, what string, f func() error) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		err := f()
		if err == nil {
			return
		}
		if time.Now().After(end) {
			t.Errorf("%s: %v", what, err)
			return
		}
	}
}

// restoreAfterClose raises the memory limit of c's database once that is
// closed, on a connection that keeps its instance alive until then: limits
// are not that low outside this test, so what a close writes to the file
// then has the memory for it. The returned function ends the wait.
func restoreAfterClose(t *testing.T, c *duckdb.Connection) (stop func()) {
	t.Helper()
	ctx := context.Background()
	var db *sql.DB
	var conn *sql.Conn
	// A reopen in the background may close the database it got.
	untilWorks(t, "a connection", func() (err error) {
		db = c.DB()
		conn, err = db.Conn(ctx)
		return err
	})
	if conn == nil {
		t.FailNow()
	}
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = conn.Close() }()
		for {
			select {
			case <-quit:
				return
			case <-time.After(time.Millisecond):
			}
			if other, err := db.Conn(ctx); err == nil {
				_ = other.Close()
				continue
			}
			// The statement needs memory too, and what the failed commit
			// held may not all be back yet. An invalidated database takes
			// no statement, and its close writes nothing.
			untilWorks(t, "restoring the limit at the close", func() error {
				_, err := conn.ExecContext(ctx, "SET GLOBAL memory_limit='128MB'")
				if duckdb.IsInvalidated(err) {
					return nil
				}
				return err
			})
			return
		}
	}()
	return func() { close(quit); <-done }
}

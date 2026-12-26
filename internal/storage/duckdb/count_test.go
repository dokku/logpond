package duckdb_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// limitedCount is the statement Executor.Count sends for an open
// segment (#241).
func limitedCount(where string, n int) string {
	return fmt.Sprintf("SELECT count(*) FROM (SELECT 1 FROM events WHERE %s LIMIT %d)", where, n)
}

// unorderedProbe counts 1 when the connection it runs on has insertion
// order off.
const unorderedProbe = "SELECT (current_setting('preserve_insertion_order')::VARCHAR = 'false')::BIGINT"

// poolOrdered takes every pool connection it can get (up to the pool's
// size) at once and fails if any has insertion order off.
func poolOrdered(t *testing.T, c *duckdb.Connection) {
	t.Helper()
	var conns []*sql.Conn
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		conn, err := c.DB().Conn(ctx)
		cancel()
		if err != nil {
			break
		}
		conns = append(conns, conn)
		var v string
		if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('preserve_insertion_order')::VARCHAR").Scan(&v); err != nil {
			t.Fatalf("reading the setting: %v", err)
		}
		if v != "true" {
			t.Errorf("pool connection %d has preserve_insertion_order=%s, want true", i, v)
		}
	}
	if len(conns) == 0 {
		t.Fatal("got no pool connection")
	}
}

// CountUnordered gives the limited count's own answer, min(matches,
// limit), on rows in both files and on an in-memory database, with the
// statement the executor sends.
func TestCountUnordered_MatchesLimitedCount(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 600, 0))
	if !duckdb.WaitIdle(c, 30*time.Second) {
		t.Fatal("checkpoint did not finish")
	}
	mustInsert(t, c, wide("two", 600, 500*time.Microsecond))
	if a, b := catalogCount(t, c, "a"), catalogCount(t, c, "b"); a == 0 || b == 0 {
		t.Fatalf("a holds %d rows, b %d; want rows in both", a, b)
	}
	mem, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	if err := mem.InsertBatch(ctx, wide("one", 600, 0)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		conn  *duckdb.Connection
		where string
		all   int64
	}{
		{"two files, all", c, "true", 1200},
		{"two files, one prefix", c, "rest LIKE 'two-%'", 600},
		{"two files, none", c, "rest LIKE 'three-%'", 0},
		{"in memory", mem, "rest LIKE 'one-1%'", 111},
	} {
		for _, limit := range []int{1, 100, 111, 600, 601, 10001} {
			got, err := tc.conn.CountUnordered(ctx, limitedCount(tc.where, limit))
			if err != nil {
				t.Fatalf("%s limit %d: %v", tc.name, limit, err)
			}
			if want := min(tc.all, int64(limit)); got != want {
				t.Errorf("%s limit %d: count %d, want %d", tc.name, limit, got, want)
			}
		}
	}
	poolOrdered(t, c)
	poolOrdered(t, mem)
}

// The count runs with insertion order off on its own connection only:
// a reader beside it, and every pool connection after it, keep it on.
func TestCountUnordered_OtherConnectionsKeepOrder(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 100, 0))
	var beside string
	var besideErr error
	defer duckdb.SetCountReadHook(func() {
		besideErr = c.DB().QueryRowContext(ctx, "SELECT current_setting('preserve_insertion_order')::VARCHAR").Scan(&beside)
	})()
	n, err := c.CountUnordered(ctx, unorderedProbe)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("the count ran with insertion order on")
	}
	if besideErr != nil || beside != "true" {
		t.Errorf("a reader beside the count saw preserve_insertion_order=%q (%v), want true", beside, besideErr)
	}
	for i := 0; i < 10; i++ {
		if _, err := c.CountUnordered(ctx, limitedCount("true", 50)); err != nil {
			t.Fatal(err)
		}
	}
	poolOrdered(t, c)
}

// A connection whose reset fails is closed instead of going back to the
// pool, and the count still stands; one whose SET fails returns the
// error, and is closed too.
func TestCountUnordered_FailedResetDiscardsTheConnection(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 100, 0))

	restore := duckdb.SetUnorderedSQL("", "RESET SESSION no_such_setting_241")
	for i := 0; i < 6; i++ {
		n, err := c.CountUnordered(ctx, limitedCount("true", 50))
		if err != nil || n != 50 {
			t.Fatalf("count with a failing reset = %d, %v; want 50", n, err)
		}
	}
	restore()
	poolOrdered(t, c)

	// The SET fails after the session is already unordered: the
	// connection must not be pooled with it.
	restore = duckdb.SetUnorderedSQL("SET SESSION preserve_insertion_order=false; SELECT no_such_column_241", "")
	if _, err := c.CountUnordered(ctx, limitedCount("true", 50)); err == nil {
		t.Fatal("count with a failing SET returned no error")
	}
	restore()
	poolOrdered(t, c)
}

// A count whose context ends once insertion order is off still resets its
// connection, which goes back to the pool rather than being closed.
func TestCountUnordered_CancelledCountResets(t *testing.T) {
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 100, 0))
	ctx, cancel := context.WithCancel(context.Background())
	defer duckdb.SetCountReadHook(cancel)()
	resets := 0
	restore := duckdb.SetResetHook(func(err error) {
		if err == nil {
			resets++
		}
	})
	defer restore()
	if _, err := c.CountUnordered(ctx, limitedCount("true", 50)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled count: %v, want context.Canceled", err)
	}
	if resets != 1 {
		t.Fatalf("cancelled count reset its connection %d times, want 1", resets)
	}
	duckdb.SetCountReadHook(nil)
	poolOrdered(t, c)
}

// A reopen that starts while a count holds its pinned connection waits
// for it, and the count returns every row; neither waits for the other
// forever. While the count holds the connection, the held reads name
// it.
func TestCountUnordered_ReopenMidCount(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 300, 0))
	if !duckdb.WaitIdle(c, 30*time.Second) {
		t.Fatal("checkpoint did not finish")
	}
	var held []string
	reopened := make(chan error, 1)
	first := true
	defer duckdb.SetCountReadHook(func() {
		if !first {
			return
		}
		first = false
		held = duckdb.HeldReads(c)
		go func() { reopened <- duckdb.ReopenForTest(ctx, c) }()
		deadline := time.Now().Add(10 * time.Second)
		for !c.Reopening() && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	})()
	type result struct {
		n   int64
		err error
	}
	res := make(chan result, 1)
	go func() {
		n, err := c.CountUnordered(ctx, limitedCount("true", 10001))
		res <- result{n, err}
	}()
	select {
	case r := <-res:
		if r.err != nil || r.n != 300 {
			t.Fatalf("count across a reopen = %d, %v; want 300", r.n, r.err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the count and the reopen waited for each other")
	}
	if err := <-reopened; err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if len(held) != 1 || !strings.Contains(held[0], "LIMIT 10001") {
		t.Errorf("held reads during the count = %q, want the count", held)
	}
	if got := duckdb.HeldReads(c); len(got) != 0 {
		t.Errorf("held reads after the count = %q, want none", got)
	}
	poolOrdered(t, c)
}

package duckdb_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// scanInts reads one integer column into a fresh slice each time.
func scanInts(out *[]int64) func(*sql.Rows) error {
	return func(rows *sql.Rows) error {
		got := []int64{}
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				return err
			}
			got = append(got, v)
		}
		*out = got
		return nil
	}
}

// QueryUnordered hands scan the statement's rows, run with insertion
// order off on its own connection; a reader beside it and every pool
// connection after it keep insertion order on (#240).
func TestQueryUnordered_RowsAndOtherConnectionsKeepOrder(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 100, 0))
	var beside string
	var besideErr error
	defer duckdb.SetQueryScanHook(func() {
		besideErr = c.DB().QueryRowContext(ctx, "SELECT current_setting('preserve_insertion_order')::VARCHAR").Scan(&beside)
	})()
	var got []int64
	if err := c.QueryUnordered(ctx, scanInts(&got), unorderedProbe+" UNION ALL SELECT count(*) FROM (SELECT 1 FROM events LIMIT 60)"); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0]+got[1] != 61 {
		t.Errorf("rows %v, want 1 (insertion order off) and 60", got)
	}
	if besideErr != nil || beside != "true" {
		t.Errorf("a reader beside the query saw preserve_insertion_order=%q (%v), want true", beside, besideErr)
	}
	duckdb.SetQueryScanHook(nil)
	for i := 0; i < 10; i++ {
		if err := c.QueryUnordered(ctx, scanInts(&got), limitedCount("true", 50)); err != nil {
			t.Fatal(err)
		}
	}
	poolOrdered(t, c)
	mem, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	if err := mem.QueryUnordered(ctx, scanInts(&got), unorderedProbe); err != nil || len(got) != 1 || got[0] != 1 {
		t.Errorf("in-memory: %v, %v; want [1]", got, err)
	}
	poolOrdered(t, mem)
}

// A scan error is the query's, and the connection still resets.
func TestQueryUnordered_ScanErrorResets(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 10, 0))
	boom := errors.New("scan failed")
	resets := 0
	defer duckdb.SetResetHook(func(err error) {
		if err == nil {
			resets++
		}
	})()
	err := c.QueryUnordered(ctx, func(*sql.Rows) error { return boom }, "SELECT 1")
	if !errors.Is(err, boom) || resets != 1 {
		t.Fatalf("scan error: %v after %d resets; want the scan's error after 1", err, resets)
	}
	poolOrdered(t, c)
}

// A connection whose reset fails is closed instead of pooled, and the
// rows still stand; one whose SET fails returns the error, closed too.
func TestQueryUnordered_FailedResetDiscardsTheConnection(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 100, 0))
	restore := duckdb.SetUnorderedSQL("", "RESET SESSION no_such_setting_240")
	var got []int64
	for i := 0; i < 6; i++ {
		if err := c.QueryUnordered(ctx, scanInts(&got), limitedCount("true", 50)); err != nil || len(got) != 1 || got[0] != 50 {
			t.Fatalf("query with a failing reset = %v, %v; want [50]", got, err)
		}
	}
	restore()
	poolOrdered(t, c)
	restore = duckdb.SetUnorderedSQL("SET SESSION preserve_insertion_order=false; SELECT no_such_column_240", "")
	if err := c.QueryUnordered(ctx, scanInts(&got), limitedCount("true", 50)); err == nil {
		t.Fatal("query with a failing SET returned no error")
	}
	restore()
	poolOrdered(t, c)
}

// A query whose context ends once insertion order is off does not start
// the statement, and still resets its connection.
func TestQueryUnordered_CancelledQueryResets(t *testing.T) {
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 100, 0))
	ctx, cancel := context.WithCancel(context.Background())
	defer duckdb.SetQueryReadHook(cancel)()
	resets := 0
	defer duckdb.SetResetHook(func(err error) {
		if err == nil {
			resets++
		}
	})()
	scanned := false
	err := c.QueryUnordered(ctx, func(*sql.Rows) error { scanned = true; return nil }, limitedCount("true", 50))
	if !errors.Is(err, context.Canceled) || scanned {
		t.Fatalf("cancelled query: %v, scanned %v; want context.Canceled and no scan", err, scanned)
	}
	if resets != 1 {
		t.Fatalf("cancelled query reset its connection %d times, want 1", resets)
	}
	poolOrdered(t, c)
}

// A reopen that starts once scan has read a try's rows waits for the
// pinned connection, and the query returns every row; neither waits
// for the other forever. While the query holds its connection the held
// reads name it.
func TestQueryUnordered_ReopenMidScan(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("one", 300, 0))
	if !duckdb.WaitIdle(c, 30*time.Second) {
		t.Fatal("checkpoint did not finish")
	}
	var held []string
	reopened := make(chan error, 1)
	first := true
	defer duckdb.SetQueryScanHook(func() {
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
	scans := 0
	var got []int64
	scan := scanInts(&got)
	res := make(chan error, 1)
	go func() {
		res <- c.QueryUnordered(ctx, func(rows *sql.Rows) error { scans++; return scan(rows) }, "SELECT count(*) FROM (SELECT 1 FROM events LIMIT 10001)")
	}()
	select {
	case err := <-res:
		if err != nil || len(got) != 1 || got[0] != 300 {
			t.Fatalf("query across a reopen = %v, %v; want [300]", got, err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the query and the reopen waited for each other")
	}
	if err := <-reopened; err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if scans < 1 {
		t.Errorf("scan ran %d times", scans)
	}
	if len(held) != 1 || !strings.Contains(held[0], "LIMIT 10001") {
		t.Errorf("held reads during the query = %q, want the query", held)
	}
	poolOrdered(t, c)
}

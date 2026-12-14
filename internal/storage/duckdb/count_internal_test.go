package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
)

// countUnorderedAsync runs a count through CountUnordered on its own
// goroutine.
func countUnorderedAsync(c *Connection) chan readResult {
	res := make(chan readResult, 1)
	go func() {
		n, err := c.CountUnordered(context.Background(), "SELECT count(*) FROM (SELECT 1 FROM events LIMIT 10001)")
		res <- readResult{n, err}
	}()
	return res
}

// CountUnordered reads again beside failed checkpoints under Query's
// rules: reopens it waits out do not use up its attempts, and it gives
// up with errTornRead after maxReopenRetries reopens. Each attempt pins
// and closes its own connection, so the reopens never wait for it.
func TestCountUnordered_RetriesLikeQuery(t *testing.T) {
	defer func(old func(*Connection) chan readResult) { countAsyncFn = old }(countAsyncFn)
	countAsyncFn = countUnorderedAsync
	// A count closes its connection before it waits on the checkpoint
	// beside it, so its attempts are told by the read hook instead.
	var attempts atomic.Int64
	defer func(old func(*Connection, int, int) bool) { readStartedFn = old }(readStartedFn)
	readStartedFn = func(_ *Connection, _, k int) bool { return attempts.Load() > int64(k) }
	defer func(old func()) { countReadHook = old }(countReadHook)
	countReadHook = func() { attempts.Add(1) }

	const cycles = maxReadAttempts + 2
	r, k := readAcrossFailedCheckpoints(t, cycles)
	if r.err != nil || r.n != 10 || k != cycles {
		t.Fatalf("after %d failed checkpoints the count returned %d, %v; want 10 rows after %d", k, r.n, r.err, cycles)
	}
	attempts.Store(0)
	r, k = readAcrossFailedCheckpoints(t, maxReopenRetries+5)
	if !errors.Is(r.err, errTornRead) {
		t.Fatalf("count beside checkpoints that keep failing = %d, %v; want errTornRead", r.n, r.err)
	}
	if k != maxReopenRetries+1 {
		t.Errorf("the count gave up after %d reopens, want %d", k, maxReopenRetries+1)
	}
}

// QueryUnordered reads again beside failed checkpoints under the same
// rules, running scan once per try: each run replaces the output, so
// the rows handed back are the last try's alone (#240).
func TestQueryUnordered_RetriesLikeQuery(t *testing.T) {
	scans := 0
	var got []int64
	defer func(old func(*Connection) chan readResult) { countAsyncFn = old }(countAsyncFn)
	countAsyncFn = func(c *Connection) chan readResult {
		res := make(chan readResult, 1)
		go func() {
			err := c.QueryUnordered(context.Background(), func(rows *sql.Rows) error {
				scans++
				out := []int64{}
				for rows.Next() {
					var v int64
					if err := rows.Scan(&v); err != nil {
						return err
					}
					out = append(out, v)
				}
				got = out
				return nil
			}, "SELECT 1 FROM events LIMIT 10001")
			res <- readResult{int64(len(got)), err}
		}()
		return res
	}
	var attempts atomic.Int64
	defer func(old func(*Connection, int, int) bool) { readStartedFn = old }(readStartedFn)
	readStartedFn = func(_ *Connection, _, k int) bool { return attempts.Load() > int64(k) }
	defer func(old func()) { queryReadHook = old }(queryReadHook)
	queryReadHook = func() { attempts.Add(1) }

	const cycles = maxReadAttempts + 2
	r, k := readAcrossFailedCheckpoints(t, cycles)
	if r.err != nil || r.n != 10 || k != cycles {
		t.Fatalf("after %d failed checkpoints the query returned %d rows, %v; want 10 after %d", k, r.n, r.err, cycles)
	}
	if scans != cycles+1 {
		t.Errorf("scan ran %d times, want %d (once per try)", scans, cycles+1)
	}
}

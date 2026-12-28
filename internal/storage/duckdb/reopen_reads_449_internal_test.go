package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

// longCount reads for much longer than any test waits.
const longCount = "SELECT count(*) FROM range(1000000000000) r(i), events WHERE length(message) + i = -1"

func shortenReopenWait(t *testing.T, d time.Duration) {
	t.Helper()
	old := reopenReadWait
	reopenReadWait = d
	t.Cleanup(func() { reopenReadWait = old })
}

func reopenNow(t *testing.T, c *Connection) time.Duration {
	t.Helper()
	c.mu.Lock()
	gen := c.ck.gen
	c.mu.Unlock()
	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- c.reopen(context.Background(), gen) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(longWait):
		t.Fatal("the reopen still waits for the read")
	}
	return time.Since(start)
}

// longRead runs a read that never ends by itself, and waits until it runs.
func longRead(t *testing.T, c *Connection, read func(ctx context.Context) error) (done chan error, running func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done = make(chan error, 1)
	go func() { done <- read(ctx) }()
	running = func() {
		t.Helper()
		eventually(t, "the read runs", func() bool { n, _, _ := c.commits.counts(); return n == 1 })
	}
	running()
	return done, running
}

// A reopen waits for a long read for its limit, stops it and lets it run
// once more; a second reopen doesn't wait for it and ends it (#449).
func TestReopen_StopsLongReads(t *testing.T) {
	for name, read := range map[string]func(*Connection) func(context.Context) error{
		"count": func(c *Connection) func(context.Context) error {
			return func(ctx context.Context) error {
				_, err := c.CountUnordered(ctx, longCount)
				return err
			}
		},
		"query": func(c *Connection) func(context.Context) error {
			return func(ctx context.Context) error {
				rows, err := c.Query(ctx, longCount)
				if err == nil {
					_ = rows.Close()
				}
				return err
			}
		},
		"unordered": func(c *Connection) func(context.Context) error {
			return func(ctx context.Context) error {
				return c.QueryUnordered(ctx, func(rows *sql.Rows) error {
					for rows.Next() {
					}
					return nil
				}, longCount)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := gateConn(t, time.Hour)
			const wait = 400 * time.Millisecond
			shortenReopenWait(t, wait)
			done, running := longRead(t, c, read(c))
			if d := reopenNow(t, c); d < wait {
				t.Errorf("the reopen waited %s for a read that nothing had waited for, want %s", d, wait)
			}
			running()
			// It has had its wait: a commit goes ahead at once.
			if err := c.InsertBatch(context.Background(), gateEvents(0)); err != nil {
				t.Fatal(err)
			}
			shortenReopenWait(t, time.Hour)
			reopenNow(t, c)
			select {
			case err := <-done:
				if !errors.Is(err, ErrReopening) {
					t.Errorf("the read ended with %v", err)
				}
			case <-time.After(longWait):
				t.Fatal("the read was started again")
			}
		})
	}
}

// A read that outlasted a commit's wait is stopped at once.
func TestReopen_NoSecondWait(t *testing.T) {
	c := gateConn(t, 50*time.Millisecond)
	shortenReopenWait(t, time.Hour)
	_, running := longRead(t, c, func(ctx context.Context) error {
		_, err := c.CountUnordered(ctx, longCount)
		return err
	})
	if err := c.InsertBatch(context.Background(), gateEvents(0)); err != nil {
		t.Fatal(err)
	}
	reopenNow(t, c)
	running()
}

// Rows a read has returned are whole, however long their reader takes: a
// reopen stops statements, not readers.
func TestReopen_LeavesReturnedRows(t *testing.T) {
	c := gateConn(t, time.Hour)
	shortenReopenWait(t, time.Millisecond)
	rows, err := c.Query(context.Background(), "SELECT i FROM range(20000) r(i)")
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	gen := c.ck.gen
	c.mu.Unlock()
	reopened := make(chan error, 1)
	go func() { reopened <- c.reopen(context.Background(), gen) }()
	eventually(t, "the reopen starts", c.reopening)
	time.Sleep(100 * time.Millisecond)
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil || n != 20000 {
		t.Errorf("%d rows of 20000, %v", n, err)
	}
	_ = rows.Close()
	if err := <-reopened; err != nil {
		t.Fatal(err)
	}
}

// A statement stopped just as it returns gives no rows: it runs again.
func TestReopen_StopAsRowsReturn(t *testing.T) {
	c := gateConn(t, time.Hour)
	tries := 0
	queryReturnedHook = func() {
		if tries++; tries == 1 {
			c.commits.stopReads(true)
			c.mu.Lock()
			c.ck.gen++ // as a reopen would
			c.rt.setGen(c.ck.gen)
			c.mu.Unlock()
		}
	}
	defer func() { queryReturnedHook = nil }()
	rows, err := c.Query(context.Background(), "SELECT i FROM range(20000) r(i)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil || n != 20000 || tries != 2 {
		t.Errorf("%d rows of 20000 after %d tries, %v", n, tries, err)
	}
}

// A panic in scan gives the connection and the place in the gate back.
func TestQueryUnordered_ScanPanics(t *testing.T) {
	c := gateConn(t, time.Hour)
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		_ = c.QueryUnordered(context.Background(), func(rows *sql.Rows) error {
			rows.Next()
			panic("scan")
		}, "SELECT i FROM range(20000) r(i)")
	}()
	select {
	case r := <-done:
		if r != "scan" {
			t.Errorf("recovered %v", r)
		}
	case <-time.After(longWait):
		t.Fatal("the read still holds its connection")
	}
	if n, _, _ := c.commits.counts(); n != 0 {
		t.Errorf("%d reads still in the gate", n)
	}
}

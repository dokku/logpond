package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// A pool closed while a read opens a connection waits for it: the driver
// frees the handle that the connect uses, and DuckDB crashed the process.
func TestConnector443_CloseWaitsForAConnect(t *testing.T) {
	c, err := Open(context.Background(), filepath.Join(t.TempDir(), "s.duckdb"), "64MB")
	if err != nil {
		t.Fatal(err)
	}
	connecting, release := make(chan struct{}), make(chan struct{})
	connectHook = func() {
		close(connecting)
		<-release
	}
	defer func() { connectHook = nil }()
	read := make(chan struct{})
	go func() {
		defer close(read)
		if conn, err := c.DB().Conn(context.Background()); err == nil {
			_ = conn.Close()
		}
	}()
	select {
	case <-connecting:
	case <-time.After(10 * time.Second):
		t.Fatal("the read opened no connection")
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = c.DB().Close()
	}()
	select {
	case <-closed:
		t.Error("the pool closed while a connection was being opened")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	<-closed
	<-read
	if _, err := c.DB().Conn(context.Background()); err == nil || !isClosedDB(err) {
		t.Errorf("a connection of the closed pool = %v, want a closed database", err)
	}
	if err := c.Close(); err != nil {
		t.Logf("closing: %v", err)
	}
}

// openFDs443 is how many descriptors of this process are on path.
func openFDs443(t *testing.T, path string) int {
	t.Helper()
	var want, got syscall.Stat_t
	if err := syscall.Stat(path, &want); err != nil {
		t.Fatal(err)
	}
	fds, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Skip(err)
	}
	n := 0
	for _, d := range fds {
		if fd, err := strconv.Atoi(d.Name()); err == nil && syscall.Fstat(fd, &got) == nil && got.Dev == want.Dev && got.Ino == want.Ino {
			n++
		}
	}
	return n
}

// An open that fails on its second file leaves no instance behind that
// has the first one open, and neither does a connection whose settings
// fail.
func TestConnector443_FailedOpenClosesTheInstance(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	c, err := Open(ctx, path, "64MB")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.InsertBatch(ctx, []ingest.Event{{Timestamp: time.Now(), Source: "s", Rest: "x"}}); err != nil {
		t.Fatal(err)
	}
	if n := openFDs443(t, path); n == 0 {
		t.Fatal("found no descriptor of an open file")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dbFile(path, 1), []byte("this is not a database file, and long enough to tell"), 0o644); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if c, err := Open(ctx, path, "64MB"); err == nil {
			_ = c.Close()
			t.Fatal("opened a segment whose second file is damaged")
		}
	}
	if n := openFDs443(t, path); n != 0 {
		t.Errorf("%d descriptors of the first file are open after opens that failed", n)
	}
}

// ReopenState answers while a write or a replay holds the segment's lock.
func TestReopenState443_TakesNoLock(t *testing.T) {
	c, err := Open(context.Background(), filepath.Join(t.TempDir(), "s.duckdb"), "64MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	c.mu.Lock()
	defer c.mu.Unlock()
	got := make(chan bool, 1)
	go func() {
		broken, _ := c.ReopenState()
		got <- broken
	}()
	select {
	case broken := <-got:
		if broken {
			t.Error("an open segment is broken")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ReopenState waited for the segment's lock")
	}
}

// A pool closed as it means to open a connection counts that one for good.
// A Close that waits for the open ones to go does not wait for it.
func TestConnector443_DrainCountsOpenConnections(t *testing.T) {
	ctx := context.Background()
	for round := range 200 {
		ctr, err := newConnector(func(driver.ExecerContext) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		db := sql.OpenDB(ctr)
		db.SetMaxOpenConns(2)
		var held []*sql.Conn
		for range 2 {
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			held = append(held, c)
		}
		var waiting sync.WaitGroup
		for range 4 {
			waiting.Go(func() {
				if c, err := db.Conn(ctx); err == nil {
					_ = c.Close()
				}
			})
		}
		for db.Stats().WaitCount < 4 {
			time.Sleep(100 * time.Microsecond)
		}
		if n := openConns(db); n != 2 {
			t.Fatalf("%d open connections, want 2", n)
		}
		// Both break, as on an instance that a checkpoint invalidated, and
		// the pool is closed.
		for _, c := range held {
			_ = c.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = db.Close()
		waiting.Wait()
		for start := time.Now(); openConns(db) != 0; time.Sleep(time.Millisecond) {
			if time.Since(start) > 10*time.Second {
				t.Fatalf("round %d: %d connections open after the close, and the pool counts %d", round, openConns(db), db.Stats().OpenConnections)
			}
		}
	}
}

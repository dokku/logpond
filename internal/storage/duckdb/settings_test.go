package duckdb_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// connSetting reads a DuckDB setting through conn.
func connSetting(t *testing.T, conn interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, name string) string {
	t.Helper()
	var v string
	if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('"+name+"')::VARCHAR").Scan(&v); err != nil {
		t.Fatalf("reading %s: %v", name, err)
	}
	return v
}

// newReaders drops the pool's idle connections, so the next ones are
// new and run the connector, then holds n connections at once and
// returns them with a function that releases them.
func newReaders(t *testing.T, c *duckdb.Connection, n int) ([]*sql.Conn, func()) {
	t.Helper()
	ctx := context.Background()
	db := c.DB()
	db.SetMaxIdleConns(0)
	db.SetMaxIdleConns(duckdb.MaxIdleConnsForTest(c))
	conns := make([]*sql.Conn, n)
	for i := range conns {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = conn
	}
	return conns, func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}
}

// A lowered memory limit holds for every connection the pool opens
// later, not only the one that set it (#217, PR review finding 1). The
// connector used to set the limit the database was opened with on each
// new connection, which reset the whole instance to it.
func TestOpen_SettingsSurviveNewConnections(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, filepath.Join(t.TempDir(), "s.duckdb"), "128MB")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.SetMemoryLimit(ctx, "64MB"); err != nil {
		t.Fatal(err)
	}
	want := connSetting(t, c.Conn(), "memory_limit")
	conns, release := newReaders(t, c, 3)
	for i, conn := range conns {
		if got := connSetting(t, conn, "memory_limit"); got != want {
			t.Errorf("reader %d sees memory_limit %s, want %s", i, got, want)
		}
	}
	release()
	if got := connSetting(t, c.Conn(), "memory_limit"); got != want {
		t.Errorf("after three new readers the instance runs at %s, want %s", got, want)
	}
}

// failAfterCopy fails a seal after its final COPY, past every part; a
// soak build whose copy drops insertion order leaves it off there.
func failAfterCopy(step string) error {
	if step == "copied" {
		return errors.New("seam")
	}
	return nil
}

// openSized opens a file-backed database whose threads follow its memory
// limit for 2KB events on a 16-CPU host.
func openSized(t *testing.T, limit string, size int64) *duckdb.Connection {
	t.Helper()
	c, err := duckdb.OpenWith(context.Background(), filepath.Join(t.TempDir(), "t.duckdb"), duckdb.OpenOptions{
		MemoryLimit: limit, EventSize: size, MaxThreads: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// defaultThreads is the thread count DuckDB picks on this host.
func defaultThreads(t *testing.T) string {
	t.Helper()
	c, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return connSetting(t, c.Conn(), "threads")
}

// checkThreads checks the thread count on the held connection and on a
// connection the pool opens new, which runs the connector.
func checkThreads(t *testing.T, c *duckdb.Connection, want, when string) {
	t.Helper()
	before := duckdb.ConnectorRuns(c)
	conns, release := newReaders(t, c, 1)
	got := connSetting(t, conns[0], "threads")
	release()
	if duckdb.ConnectorRuns(c) == before {
		t.Fatalf("%s: the reader was not a new connection", when)
	}
	if got != want {
		t.Errorf("%s: a new connection runs %s threads, want %s", when, got, want)
	}
	if got := connSetting(t, c.Conn(), "threads"); got != want {
		t.Errorf("%s: the instance runs %s threads, want %s", when, got, want)
	}
}

// The instance runs as many threads as its memory limit holds reader
// threads, whichever way the limit is set (#217).
func TestOpen_ThreadsFollowMemoryLimit(t *testing.T) {
	ctx := context.Background()
	def := defaultThreads(t)
	c := openSized(t, "128MB", 2048)
	checkThreads(t, c, "3", "after open")
	if err := c.SetMemoryLimit(ctx, "67109KB"); err != nil {
		t.Fatal(err)
	}
	checkThreads(t, c, "2", "at the closed-window limit")
	if err := c.ResetMemoryLimit(ctx); err != nil {
		t.Fatal(err)
	}
	checkThreads(t, c, def, "after a reset")
	if err := c.SetMemoryLimit(ctx, "128MB"); err != nil {
		t.Fatal(err)
	}
	checkThreads(t, c, "3", "at the open limit again")
	if err := duckdb.ReopenForTest(ctx, c); err != nil {
		t.Fatal(err)
	}
	checkThreads(t, c, "3", "after a reopen")
	if err := c.ReleaseMemory(ctx, "67109KB"); err != nil {
		t.Fatal(err)
	}
	checkThreads(t, c, "2", "after a memory release")

	checkThreads(t, openSized(t, "", 2048), def, "with no memory limit")
	checkThreads(t, openSized(t, "128MB", 0), def, "with no event size")
}

// While a frozen connection seals, its export owns the instance's
// threads: one, whatever limit is set or connection opened meanwhile.
// Thaw, after a failed seal, gives the limit's thread count back and
// turns insertion order on again (#217).
func TestFreeze_SealOwnsThreads(t *testing.T) {
	ctx := context.Background()
	def := defaultThreads(t)
	for _, c := range []struct {
		name, size string
		conn       *duckdb.Connection
		thawed     string
	}{
		{"sized", "2KB", openSized(t, "128MB", 2048), "3"},
		{"no event size", "", openSized(t, "128MB", 0), def},
	} {
		mustInsert(t, c.conn, wide("a", 50, 0))
		defer duckdb.SetSealStepHook(failAfterCopy)()
		if err := c.conn.ExportParquet(ctx, filepath.Join(t.TempDir(), "out.parquet")); err == nil {
			t.Fatalf("%s: export did not fail at the seam", c.name)
		}
		checkThreads(t, c.conn, "1", c.name+": frozen after the export")
		if err := c.conn.SetMemoryLimit(ctx, "128MB"); err != nil {
			t.Fatal(err)
		}
		checkThreads(t, c.conn, "1", c.name+": frozen after SetMemoryLimit")
		if err := c.conn.ResetMemoryLimit(ctx); err != nil {
			t.Fatal(err)
		}
		checkThreads(t, c.conn, "1", c.name+": frozen after ResetMemoryLimit")
		if err := c.conn.SetMemoryLimit(ctx, "128MB"); err != nil {
			t.Fatal(err)
		}
		c.conn.Thaw()
		checkThreads(t, c.conn, c.thawed, c.name+": thawed")
		if got := connSetting(t, c.conn.Conn(), "preserve_insertion_order"); got != "true" {
			t.Errorf("%s: preserve_insertion_order %s after Thaw, want true", c.name, got)
		}
	}
}

// A seal retried after one that failed past its COPY step, which turned
// insertion order off, still writes its rows in timestamp order, on the
// same instance and after a reopen (#217).
func TestExportParquet_RetryAfterReopenIsSorted(t *testing.T) {
	ctx := context.Background()
	for _, reopen := range []bool{false, true} {
		c, err := duckdb.Open(ctx, filepath.Join(t.TempDir(), "r.duckdb"), "128MB")
		if err != nil {
			t.Fatal(err)
		}
		fillSegment(t, c, time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), 60000, 600, 5000)
		restore := duckdb.SetSealStepHook(failAfterCopy)
		if err := c.ExportParquet(ctx, filepath.Join(t.TempDir(), "first.parquet")); err == nil {
			t.Fatal("export did not fail at the seam")
		}
		restore()
		// DuckDB 1.4.1 happens to keep the order on one thread without
		// the setting, so the setting itself is checked as the sort
		// starts, and the file's order after.
		var atSort string
		restore = duckdb.SetSealStepHook(func(step string) error {
			if step == "sort" {
				atSort = connSetting(t, c.Conn(), "preserve_insertion_order")
			}
			return nil
		})
		if reopen {
			if err := duckdb.ReopenForTest(ctx, c); err != nil {
				t.Fatal(err)
			}
		}
		out := filepath.Join(t.TempDir(), "retry.parquet")
		if err := c.ExportParquet(ctx, out); err != nil {
			t.Fatalf("retry (reopen %v): %v", reopen, err)
		}
		restore()
		if atSort != "true" {
			t.Errorf("retry (reopen %v): the sort ran with preserve_insertion_order %q, want true", reopen, atSort)
		}
		if outOfOrder, _, _ := parquetLayout(t, out); outOfOrder != 0 {
			t.Errorf("retry (reopen %v): %d rows out of timestamp order", reopen, outOfOrder)
		}
		_ = c.Close()
	}
}

// Limits set while readers open new connections, and while the files
// reopen, leave the instance at the limit last set, with no deadlock
// (#217). Run with -race.
func TestOpen_SettingsRace(t *testing.T) {
	ctx := context.Background()
	c := openSized(t, "128MB", 2048)
	reps := map[string][2]string{}
	for _, l := range []string{"64MB", "128MB"} {
		if err := c.SetMemoryLimit(ctx, l); err != nil {
			t.Fatal(err)
		}
		reps[l] = [2]string{connSetting(t, c.Conn(), "memory_limit"), connSetting(t, c.Conn(), "threads")}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		stop := make(chan struct{})
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					c.DB().SetMaxIdleConns(0)
					rows, err := c.Query(ctx, "SELECT count(*) FROM events")
					if err == nil {
						_ = rows.Close()
					}
				}
			}()
		}
		for i := range 200 {
			l := "128MB"
			if i%2 == 1 {
				l = "64MB"
			}
			if err := c.SetMemoryLimit(ctx, l); err != nil {
				t.Errorf("SetMemoryLimit %s: %v", l, err)
			}
			if i == 100 {
				if err := duckdb.ReopenForTest(ctx, c); err != nil {
					t.Errorf("reopen: %v", err)
				}
			}
		}
		close(stop)
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("limits and readers did not finish: deadlock?")
	}

	want := reps["64MB"]
	if got := c.MemoryLimit(); got != "64MB" {
		t.Fatalf("MemoryLimit() = %s, want 64MB", got)
	}
	conns, release := newReaders(t, c, 3)
	defer release()
	for i, conn := range append(conns, c.Conn()) {
		got := [2]string{connSetting(t, conn, "memory_limit"), connSetting(t, conn, "threads")}
		if got != want {
			t.Errorf("connection %d runs at %v, want %v", i, got, want)
		}
	}
}

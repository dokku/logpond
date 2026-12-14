package duckdb_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #297: ReleaseMemory evicts an open segment's cached blocks by setting
// the instance's memory_limit to 1MB for a moment. memory_limit is
// instance-wide, so a read that started on another pooled connection
// in that moment ran under 1MB and could fail out of memory at
// 976.5KiB. No read may run while the eviction holds the 1MB limit.

// evictionLimit is how current_setting('memory_limit') shows 1MB.
const evictionLimit = "976.5 KiB"

// limitReads are the reads an open segment serves, each returning the
// memory_limit its statement ran under.
var limitReads = []struct {
	name string
	read func(ctx context.Context, c *duckdb.Connection) (string, error)
}{
	{"Query", func(ctx context.Context, c *duckdb.Connection) (string, error) {
		rows, err := c.Query(ctx, "SELECT current_setting('memory_limit')::VARCHAR")
		if err != nil {
			return "", err
		}
		defer rows.Close()
		var v string
		for rows.Next() {
			if err := rows.Scan(&v); err != nil {
				return "", err
			}
		}
		return v, rows.Err()
	}},
	{"CountUnordered", func(ctx context.Context, c *duckdb.Connection) (string, error) {
		n, err := c.CountUnordered(ctx, "SELECT (current_setting('memory_limit') = '"+evictionLimit+"')::BIGINT")
		if err != nil {
			return "", err
		}
		if n == 1 {
			return evictionLimit, nil
		}
		return "not " + evictionLimit, nil
	}},
	{"QueryUnordered", func(ctx context.Context, c *duckdb.Connection) (string, error) {
		var v string
		err := c.QueryUnordered(ctx, func(rows *sql.Rows) error {
			for rows.Next() {
				if err := rows.Scan(&v); err != nil {
					return err
				}
			}
			return nil
		}, "SELECT current_setting('memory_limit')::VARCHAR")
		return v, err
	}},
}

func TestRelease_ReadsNeverRunUnderTheEvictionLimit(t *testing.T) {
	for _, file := range []bool{true, false} {
		for _, r := range limitReads {
			name := r.name
			if !file {
				name += "/memory"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				path := ""
				if file {
					path = filepath.Join(t.TempDir(), "seg.duckdb")
				}
				c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 20})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.Close() })
				mustInsert(t, c, wide("a", 50, 0))
				// A pooled reader connection, as a busy segment has: a new
				// one would wait in the connector for the settings lock.
				if v, err := r.read(ctx, c); err != nil || v == evictionLimit {
					t.Fatalf("warm-up read = %q, %v", v, err)
				}

				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				defer duckdb.SetEvictHook(func() {
					once.Do(func() {
						close(entered)
						<-release
					})
				})()
				relErr := make(chan error, 1)
				go func() { relErr <- c.ReleaseMemory(ctx, "64MB") }()
				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("the release never reached its eviction")
				}

				type result struct {
					v   string
					err error
				}
				got := make(chan result, 1)
				go func() {
					v, err := r.read(ctx, c)
					got <- result{v, err}
				}()
				// Long enough for the read to run if nothing holds it.
				time.Sleep(200 * time.Millisecond)
				close(release)
				res := <-got
				if err := <-relErr; err != nil {
					t.Fatalf("ReleaseMemory: %v", err)
				}
				if res.err != nil {
					t.Fatalf("read beside the release: %v", res.err)
				}
				if res.v == evictionLimit {
					t.Errorf("a read ran while the release held memory_limit at 1MB (%s)", res.v)
				}
			})
		}
	}
}

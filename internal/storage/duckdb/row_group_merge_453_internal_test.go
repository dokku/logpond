package duckdb

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/limits"
)

type results453 struct{ done chan error }

func (o results453) ObserveCheckpoint(_ string, _ int64, _ time.Duration, err error) { o.done <- err }
func (results453) ObserveCheckpointWait(time.Duration)                               {}
func (results453) ObserveOverCap(string, int64, bool, error)                         {}
func (results453) ObserveHeldReads(int, []string, time.Duration)                     {}

// A burst of events far larger than expected, each with its line and its
// message, on a host that has nothing to raise a limit with: each
// background checkpoint fits the limit, however many came before it. The
// WAL that a kill leaves folds under it too.
func TestCheckpoint453_LargeEventsFitHoweverMany(t *testing.T) {
	ctx := context.Background()
	const limit, checkpoint = "32MB", 12_000_000
	path := filepath.Join(t.TempDir(), "s.duckdb")
	o := results453{done: make(chan error, 100)}
	raised := 0
	opts := OpenOptions{MemoryLimit: limit, EventSize: 1024, MaxThreads: 1, CheckpointBytes: checkpoint, Observer: o,
		RaiseReplay: func() ReplayGrant { raised++; return ReplayGrant{Ceiling: 32e6} }}
	c, err := OpenWith(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	r := rand.New(rand.NewSource(443))
	stored := int64(0)
	// Without the fix the third checkpoint of each file ran out.
	for n := 0; n < 10; {
		if err := c.InsertBatch(ctx, events443(r, 2, 1<<20)); err != nil {
			t.Fatalf("after %d events: %v", stored, err)
		}
		stored += 2
		if stored%6 != 0 {
			continue
		}
		select {
		case err := <-o.done:
			if n++; err != nil {
				t.Fatalf("checkpoint %d, after %d events: %v", n, stored, err)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("no checkpoint after %d events", stored)
		}
	}
	if err := c.InsertBatch(ctx, events443(r, 2, 1<<20)); err != nil {
		t.Fatal(err)
	}
	stored += 2
	if raised != 0 {
		t.Errorf("asked for more memory %d times, want none", raised)
	}

	killed := filepath.Join(t.TempDir(), "s.duckdb")
	copy443(t, path, killed)
	if len(withWAL(segmentFiles(killed))) == 0 {
		t.Fatal("the kill left no WAL")
	}
	if err := FoldSegment(ctx, killed, opts); err != nil {
		t.Errorf("folding what a kill left: %v", err)
	}
	opts.Observer = nil
	if n := rows443(t, killed, opts); n != stored {
		t.Errorf("%d events after the kill, want %d", n, stored)
	}
}

// Events just below the size whose text alone fills the limit: DuckDB
// needs more than the text, a fifth more at 52,500 bytes, of which four
// share a block. They ran out at the fourth checkpoint.
func TestCheckpoint453_MergesLeaveRoom(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		limit      string
		checkpoint int64
		size       int
	}{
		{"64MB", 32 << 20, 30000}, // while another hour seals
		{"128MB", 64_000_000, 52500},
	} {
		t.Run(tc.limit, func(t *testing.T) {
			o := results453{done: make(chan error, 100)}
			c, err := OpenWith(ctx, filepath.Join(t.TempDir(), "s.duckdb"), OpenOptions{MemoryLimit: tc.limit, EventSize: 1024, MaxThreads: 1, CheckpointBytes: 1 << 40, Observer: o})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			r := rand.New(rand.NewSource(443))
			// One file only, which fills in half the time.
			for n, rows := 0, 0; rows < 5000; {
				evs := events443(r, 2_000_000/tc.size, tc.size)
				for i := range evs {
					evs[i].Rest = ""
				}
				if err := c.InsertBatch(ctx, evs); err != nil {
					t.Fatal(err)
				}
				if rows += len(evs); c.walBytes(0) < tc.checkpoint {
					continue
				}
				if err := c.CheckpointAll(ctx); err != nil {
					t.Fatalf("checkpoint %d, after %d events: %v", n+1, rows, err)
				}
				n++
			}
		})
	}
}

// With a checkpoint threshold far below the derived ones, every event can
// leave a row group of 280KB. Those are merged also after a large event.
func TestCheckpoint453_SmallThresholdMerges(t *testing.T) {
	ctx := context.Background()
	o := results453{done: make(chan error, 200)}
	c, err := OpenWith(ctx, filepath.Join(t.TempDir(), "s.duckdb"), OpenOptions{MemoryLimit: "128MB", MaxThreads: 1, CheckpointBytes: 1024, Observer: o})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	r := rand.New(rand.NewSource(443))
	size := 100000
	for i := 0; i < 40; i++ {
		if err := c.InsertBatch(ctx, events443(r, 1, size)); err != nil {
			t.Fatal(err)
		}
		size = 1000
		select {
		case err := <-o.done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("no checkpoint after event %d", i+1)
		}
	}
	if n := groups453(t, c); n != 1 {
		t.Errorf("%d row groups, want 1", n)
	}
}

// Events of the size that Logpond is set up for are merged, under the
// limit of the open hour and under that while another hour seals.
func TestCheckpoint453_MergesWithMatchingLimits(t *testing.T) {
	ctx := context.Background()
	for _, size := range []int{1 << 10, 2 << 10, 4 << 10, 8 << 10, 16 << 10, 32 << 10} {
		l := limits.Derive(limits.Load{EventSize: int64(size), Rate: 1000}, limits.Overrides{}, limits.GoMem{}, limits.Host{}, limits.FitTerms{})
		for _, limit := range []string{l.OpenLimit, l.SealLimit} {
			t.Run(fmt.Sprintf("%dKB at %s", size>>10, limit), func(t *testing.T) {
				c, err := OpenWith(ctx, filepath.Join(t.TempDir(), "s.duckdb"), OpenOptions{MemoryLimit: limit, EventSize: int64(size), RowGroupSize: l.RowGroupRows, MaxThreads: 1, CheckpointBytes: 1 << 40})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = c.Close() }()
				r := rand.New(rand.NewSource(443))
				for i := 0; i < 3; i++ {
					// Each with its line and its message.
					if err := c.InsertBatch(ctx, events443(r, 20, size)); err != nil {
						t.Fatal(err)
					}
					if err := c.CheckpointAll(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if n := groups453(t, c); n != 1 {
					t.Errorf("%d row groups, want 1", n)
				}
			})
		}
	}
}

// groups453 is the number of row groups of c's first file.
func groups453(t *testing.T, c *Connection) int {
	t.Helper()
	var n int
	if err := c.Conn().QueryRowContext(context.Background(), "SELECT count(DISTINCT row_group_id) FROM pragma_storage_info('a.main.events')").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Every checkpoint of an open hour's file leaves the row groups of large
// events alone, also those of an hour whose events are ordinary again and
// after a restart, and still merges those of ordinary events.
func TestCheckpoint453_MergesOrdinaryEventsOnly(t *testing.T) {
	ctx := context.Background()
	const limit = "128MB"
	open := func(path string) *Connection {
		c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: limit, CheckpointBytes: 1 << 40})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	background := func(t *testing.T, c *Connection) *Connection {
		if err := c.CheckpointAll(ctx); err != nil {
			t.Fatal(err)
		}
		return c
	}
	for _, tc := range []struct {
		name       string
		checkpoint func(t *testing.T, c *Connection) *Connection
	}{
		{"background", background},
		{"seal", func(t *testing.T, c *Connection) *Connection {
			if err := c.Freeze(ctx); err != nil {
				t.Fatal(err)
			}
			if err := c.CheckpointFrozen(ctx); err != nil {
				t.Fatal(err)
			}
			c.Thaw()
			return c
		}},
		{"close", func(t *testing.T, c *Connection) *Connection {
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if n := c.WALBytes(); n != 0 {
				t.Fatalf("the close left %d bytes of WAL", n)
			}
			return open(c.path)
		}},
	} {
		// The largest event with its line, and the groups after each of
		// four checkpoints. Merges are off from 30KB at this limit.
		for _, ev := range []struct {
			name  string
			sizes [4]int
			want  [4]int
		}{
			{"1KB", [4]int{1000, 1000, 1000, 1000}, [4]int{1, 1, 1, 1}},
			{"30KB", [4]int{15000, 15000, 15000, 15000}, [4]int{1, 1, 1, 1}},
			{"large, then ordinary", [4]int{1000, 300000, 1000, 1000}, [4]int{1, 2, 3, 4}},
		} {
			t.Run(tc.name+", "+ev.name, func(t *testing.T) {
				c := open(filepath.Join(t.TempDir(), "s.duckdb"))
				defer func() { _ = c.Close() }()
				r := rand.New(rand.NewSource(443))
				for i, size := range ev.sizes {
					if err := c.InsertBatch(ctx, events443(r, 5, size)); err != nil {
						t.Fatal(err)
					}
					c = tc.checkpoint(t, c)
					if n := groups453(t, c); n != ev.want[i] {
						t.Fatalf("%d row groups after checkpoint %d, want %d", n, i+1, ev.want[i])
					}
				}
			})
		}
	}
}

// The folds of a WAL in a private instance merge nothing.
func TestFold453_MergesNothing(t *testing.T) {
	ctx := context.Background()
	for name, fold := range map[string]func(path string) error{
		"replay": func(path string) error {
			_, err := foldFile(ctx, path, limits.MaxDerivedRowGroupRows, PrivateOptions{MemoryLimit: "64MB"})
			return err
		},
		"late": func(path string) error { return FoldWALWith(ctx, path, PrivateOptions{MemoryLimit: "64MB"}) },
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.duckdb")
			files443(t, path, 300000, 5, 5)
			if err := fold(path); err != nil {
				t.Fatal(err)
			}
			c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: "64MB"})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if n := groups453(t, c); n != 2 {
				t.Errorf("%d row groups after the fold, want 2", n)
			}
		})
	}
}

// The figure is there for a table from before #143 as well.
func TestLargestRow453_LegacyTable(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	p, err := openPrivate(ctx, PrivateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{"ATTACH " + quoteString(path) + " AS old", "USE old", LegacySchemaSQL, "USE memory", "DETACH old"} {
		if _, err := p.Conn().ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	_ = p.Close()
	c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: "64MB", CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if !c.LegacyFiles()[0] {
		t.Fatal("the fixture is not a table from before #143")
	}
	if err := c.InsertBatch(ctx, events443(rand.New(rand.NewSource(1)), 3, 1000)); err != nil {
		t.Fatal(err)
	}
	for _, when := range []string{"before", "after"} {
		// message and raw, and a few bytes of other columns.
		if n, ok := c.largestRow(ctx, c.ckptConn, 0); !ok || n < 2000 || n > 2100 {
			t.Errorf("%s the checkpoint: largest row = %d, %v; want about 2,000", when, n, ok)
		}
		if err := c.CheckpointAll(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

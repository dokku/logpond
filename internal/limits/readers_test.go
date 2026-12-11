package limits

import (
	"runtime"
	"testing"

	"github.com/dokku/logpond/internal/config"
)

// TestReaderThreadsAtDerivedLimits checks the reader threads an open
// segment runs at its derived limit and under the closed-window limit,
// min(open, seal), on a 16-CPU host, from the limit strings DuckDB is
// handed (#217). 2KB's closed-window limit is "67109KB", a ratio of
// 2.000004 to its reader bytes, so the strings decide, not round numbers.
func TestReaderThreadsAtDerivedLimits(t *testing.T) {
	for _, c := range []struct {
		size         int64
		open, closed int
	}{
		{500, 7, 3},
		{1024, 7, 3},
		{2048, 3, 2},
		{4096, 1, 1},
		{8192, 1, 1},
		{32768, 1, 1},
	} {
		r := derive(c.size, 1000)
		openBytes, err := config.ParseDuckDBSize(r.OpenLimit)
		if err != nil {
			t.Fatal(err)
		}
		sealBytes, err := config.ParseDuckDBSize(r.SealLimit)
		if err != nil {
			t.Fatal(err)
		}
		if got := ReaderThreads(openBytes, c.size, 16); got != c.open {
			t.Errorf("%dB at its open limit %s: %d threads, want %d", c.size, r.OpenLimit, got, c.open)
		}
		closed := min(openBytes, sealBytes)
		if got := ReaderThreads(closed, c.size, 16); got != c.closed {
			t.Errorf("%dB at its closed-window limit %d: %d threads, want %d", c.size, closed, got, c.closed)
		}
	}
}

func TestReaderThreads(t *testing.T) {
	for _, c := range []struct {
		name        string
		limit, size int64
		max, want   int
	}{
		{"no limit is DuckDB's default", 0, 2048, 16, 0},
		{"no event size is DuckDB's default", 128_000_000, 0, 16, 0},
		{"capped by the CPUs", 128_000_000, 1024, 2, 2},
		{"at least one", 1_000_000, 32768, 16, 1},
		{"the floor applies below 1KB", 128_000_000, 100, 16, 7},
		{"a zero cap still gives one", 128_000_000, 2048, 0, 1},
	} {
		if got := ReaderThreads(c.limit, c.size, c.max); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}

func TestMaxThreads(t *testing.T) {
	for _, c := range []struct {
		cpus float64
		want int
	}{
		{0.5, 1}, {1, 1}, {1.5, 2}, {2, 2}, {16, 16}, {0, max(1, runtime.NumCPU())},
	} {
		if got := MaxThreads(c.cpus); got != c.want {
			t.Errorf("MaxThreads(%v) = %d, want %d", c.cpus, got, c.want)
		}
	}
}

// The reader floor raises the open limit at 8KB and 32KB only, and the
// checkpoint thresholds keep the values they had before it (#217).
func TestReaderFloorKeepsCheckpoints(t *testing.T) {
	for _, c := range []struct {
		size       int64
		open       string
		checkpoint int64
		sealCkpt   int64
	}{
		{8192, "134218KB", 64000000, 64000000},
		{32768, "536871KB", 134217728, 134217728},
	} {
		r := derive(c.size, 1000)
		if r.OpenLimit != c.open {
			t.Errorf("%dB: open limit %s, want %s", c.size, r.OpenLimit, c.open)
		}
		if r.Checkpoint.Bytes != c.checkpoint || r.SealCheckpoint.Bytes != c.sealCkpt {
			t.Errorf("%dB: checkpoints %d / %d, want %d / %d", c.size, r.Checkpoint.Bytes, r.SealCheckpoint.Bytes, c.checkpoint, c.sealCkpt)
		}
	}
}

package duckdb_test

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// TestWALReplayMeasure measures opening a segment whose whole hour is
// still in its WAL (#236): the wall time and peak RSS of the open, which
// replays the WAL, and the peak size of its spill folder. It is skipped
// unless -wal-replay-rows is set, and writes gigabytes at a full hour:
//
//	go test ./internal/storage/duckdb -run WALReplayMeasure -v -timeout 2h \
//	  -wal-replay-rows 3600000 -wal-replay-dir /some/dir -wal-replay-runs 3
//
// The fixture (rows of about 1KB, never checkpointed) is built once in
// -wal-replay-dir and reused. Each open runs in a child process on a
// copy-on-write clone (cp -c), so each has its own peak RSS, read right
// after OpenWith returns. With -wal-replay-checkpoint the child then
// lets the first background checkpoint run and reads it again. The test
// uses only the package's public API, so it runs unchanged against an
// older connector for a before-and-after comparison. It is written for
// macOS: there cp -c clones a file, while GNU cp's -c makes a full copy
// (and means something else), and ru_maxrss is in bytes, not KiB.
var (
	walReplayRows       = flag.Int("wal-replay-rows", 0, "rows in the WAL replay measurement (0 skips it)")
	walReplayDir        = flag.String("wal-replay-dir", "", "folder for the WAL replay measurement's fixture and clones")
	walReplayRuns       = flag.Int("wal-replay-runs", 3, "opens in the WAL replay measurement")
	walReplayLimit      = flag.String("wal-replay-limit", "128MB", "memory_limit of the measured opens")
	walReplayCheckpoint = flag.Bool("wal-replay-checkpoint", false, "let the first checkpoint run after each open and measure it too")
)

const walReplayChildEnv = "LOGPOND_WAL_REPLAY_CHILD"

func TestWALReplayMeasure(t *testing.T) {
	if os.Getenv(walReplayChildEnv) != "" {
		walReplayChild(t)
		return
	}
	if *walReplayRows <= 0 {
		t.Skip("set -wal-replay-rows to measure")
	}
	if *walReplayDir == "" {
		t.Fatal("set -wal-replay-dir")
	}
	fixture := filepath.Join(*walReplayDir, fmt.Sprintf("fixture-%d", *walReplayRows), "seg.duckdb")
	walReplayBuild(t, fixture)
	var opens, rss []float64
	for i := 0; i < *walReplayRuns; i++ {
		// The spill (about half the WAL) plus room to spare, and at
		// least what the open's free-space check asks for.
		need := max(walSize(fixture)/2+2<<30, walSize(fixture)*10/9+256<<20)
		if *walReplayCheckpoint {
			need += walSize(fixture)
		}
		requireFree(t, *walReplayDir, need)
		res := walReplayRun(t, fixture, i)
		t.Logf("run %d: %s", i, res.line)
		opens = append(opens, res.open)
		rss = append(rss, res.rss)
	}
	t.Logf("open seconds: %s", spread(opens))
	t.Logf("peak RSS MiB after open: %s", spread(rss))
}

func walSize(path string) int64 {
	st, err := os.Stat(path + ".wal")
	if err != nil {
		return 0
	}
	return st.Size()
}

func requireFree(t *testing.T, dir string, need int64) {
	t.Helper()
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		t.Fatal(err)
	}
	free := int64(st.Bavail) * int64(st.Bsize)
	if free < need {
		t.Fatalf("%d MiB free in %s, the run needs %d MiB", free>>20, dir, need>>20)
	}
}

// walReplayBuild writes the fixture unless it is already there: every
// row in file A's WAL, file A itself near-empty.
func walReplayBuild(t *testing.T, path string) {
	t.Helper()
	if walSize(path) == 0 {
		requireFree(t, *walReplayDir, int64(*walReplayRows)*1100+2<<30)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "1GB", CheckpointBytes: 1 << 50})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
		// Batches well under the row group size (16,384 rows), as
		// the flusher writes them, so no append goes optimistically to
		// the database file.
		fillSegment(t, c, start, *walReplayRows, 1024, 1000)
		if _, err := c.Conn().ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown"); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var sizes []string
	for _, p := range duckdb.FilePaths(path) {
		var n int64
		if st, err := os.Stat(p); err == nil {
			n = st.Size()
		}
		sizes = append(sizes, fmt.Sprintf("%s %d MiB", filepath.Base(p), n>>20))
	}
	t.Logf("fixture: %d rows; %s", *walReplayRows, strings.Join(sizes, ", "))
	if w := walSize(path); w < int64(*walReplayRows)*700 {
		t.Fatalf("the WAL is %d bytes, under 700 bytes a row: the hour is not in the WAL", w)
	}
	if st, err := os.Stat(path); err != nil || st.Size() > 16<<20 {
		t.Fatalf("file A is not near-empty: %v", st)
	}
}

type walReplayResult struct {
	line      string
	open, rss float64
}

// walReplayRun opens a clone of the fixture in a child and samples its
// spill folder meanwhile.
func walReplayRun(t *testing.T, fixture string, i int) walReplayResult {
	t.Helper()
	dir := filepath.Join(*walReplayDir, fmt.Sprintf("run-%d", i))
	_ = os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "seg.duckdb")
	for _, p := range duckdb.FilePaths(fixture) {
		if _, err := os.Stat(p); err != nil {
			continue
		}
		dst := path + strings.TrimPrefix(filepath.Base(p), "seg.duckdb")
		if out, err := exec.Command("cp", "-c", p, dst).CombinedOutput(); err != nil {
			t.Fatalf("cloning %s: %v %s", p, err, out)
		}
	}
	var spill atomic.Int64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			var n int64
			_ = filepath.Walk(path+".tmp", func(_ string, fi os.FileInfo, err error) error {
				if err == nil && !fi.IsDir() {
					n += fi.Size()
				}
				return nil
			})
			if n > spill.Load() {
				spill.Store(n)
			}
		}
	}()
	cmd := exec.Command(os.Args[0], "-test.run=^TestWALReplayMeasure$",
		"-wal-replay-limit", *walReplayLimit,
		"-wal-replay-checkpoint="+strconv.FormatBool(*walReplayCheckpoint),
		"-wal-replay-rows", strconv.Itoa(*walReplayRows))
	cmd.Env = append(os.Environ(), walReplayChildEnv+"="+path)
	var stdout bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, os.Stderr
	err := cmd.Run()
	close(stop)
	<-sampled
	if err != nil {
		t.Fatalf("child: %v\n%s", err, stdout.String())
	}
	var res walReplayResult
	sc := bufio.NewScanner(&stdout)
	for sc.Scan() {
		if l, ok := strings.CutPrefix(sc.Text(), "M236 "); ok {
			res.line = l
		}
	}
	if res.line == "" {
		t.Fatalf("the child printed no result:\n%s", stdout.String())
	}
	for _, f := range strings.Fields(res.line) {
		k, v, _ := strings.Cut(f, "=")
		x, _ := strconv.ParseFloat(v, 64)
		switch k {
		case "open_s":
			res.open = x
		case "rss_open_mib":
			res.rss = x
		}
	}
	res.line += fmt.Sprintf(" spill_peak_mib=%d", spill.Load()>>20)
	return res
}

// maxRSSMiB is the process's peak resident memory so far.
func maxRSSMiB() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	if runtime.GOOS == "darwin" {
		return float64(ru.Maxrss) / (1 << 20)
	}
	return float64(ru.Maxrss) / (1 << 10)
}

type walReplayObserver struct{ done chan error }

func (o walReplayObserver) ObserveCheckpoint(_ string, _ int64, _ time.Duration, err error) {
	select {
	case o.done <- err:
	default:
	}
}
func (walReplayObserver) ObserveCheckpointWait(time.Duration)           {}
func (walReplayObserver) ObserveOverCap(string, int64, bool, error)     {}
func (walReplayObserver) ObserveHeldReads(int, []string, time.Duration) {}

// walReplayChild opens the clone named by the environment, prints one
// "M236" line and exits without closing, so no checkpoint on close runs.
func walReplayChild(t *testing.T) {
	ctx := context.Background()
	path := os.Getenv(walReplayChildEnv)
	opts := duckdb.OpenOptions{
		MemoryLimit:     *walReplayLimit,
		EventSize:       1024,
		MaxThreads:      runtime.NumCPU(),
		CheckpointBytes: 1 << 50,
	}
	release := make(chan struct{})
	obs := walReplayObserver{done: make(chan error, 1)}
	if *walReplayCheckpoint {
		// The derived threshold at 1KB events; the checkpoint waits
		// until the open's peak has been read.
		opts.CheckpointBytes = 16 << 20
		opts.Observer = obs
		opts.BeforeCheckpoint = func(string) { <-release }
	}
	start := time.Now()
	c, err := duckdb.OpenWith(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	open := time.Since(start)
	rssOpen := maxRSSMiB()
	n, err := c.RowCount(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != int64(*walReplayRows) {
		t.Fatalf("got %d rows back, want %d", n, *walReplayRows)
	}
	if _, _, ok, err := c.TimeRange(ctx); err != nil || !ok {
		t.Fatalf("time range: %v %v", ok, err)
	}
	line := fmt.Sprintf("M236 limit=%s open_s=%.2f rss_open_mib=%.0f rows=%d", *walReplayLimit, open.Seconds(), rssOpen, n)
	if *walReplayCheckpoint {
		close(release)
		cstart := time.Now()
		// The checkpointer looks at the WAL sizes after a write, as the
		// flusher's next write after a restart does.
		ev := ingest.Event{Timestamp: time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC), Source: "default", Rest: "{}"}
		if err := c.InsertBatch(ctx, []ingest.Event{ev}); err != nil {
			t.Fatal(err)
		}
		if err := <-obs.done; err != nil {
			line += fmt.Sprintf(" checkpoint_err=%q", err)
		}
		line += fmt.Sprintf(" checkpoint_s=%.2f rss_checkpoint_mib=%.0f", time.Since(cstart).Seconds(), maxRSSMiB())
	}
	fmt.Println(line)
	os.Exit(0)
}

// spread is the median and range of xs.
func spread(xs []float64) string {
	if len(xs) == 0 {
		return "none"
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	return fmt.Sprintf("median %.2f (%.2f-%.2f)", s[len(s)/2], s[0], s[len(s)-1])
}

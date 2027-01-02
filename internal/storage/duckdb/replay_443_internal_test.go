package duckdb

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
)

// events443 is n events with message and raw of size random bytes each.
func events443(r *rand.Rand, n, size int) []ingest.Event {
	const letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	out := make([]ingest.Event, n)
	for i := range out {
		b := make([]byte, size)
		for j := range b {
			b[j] = letters[r.Intn(len(letters))]
		}
		out[i] = ingest.Event{Timestamp: time.Date(2026, 5, 12, 11, 0, i%3600, 0, time.UTC), Source: "s", Message: string(b), Rest: string(b)}
	}
	return out
}

// files443 writes a segment at path with pre events in its database file
// and one transaction per entry of txs in its WAL.
func files443(t *testing.T, path string, size, pre int, txs ...int) {
	t.Helper()
	ctx := context.Background()
	src := filepath.Join(t.TempDir(), "src.duckdb")
	c, err := OpenWith(ctx, src, OpenOptions{CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	r := rand.New(rand.NewSource(443))
	put := func(n int) {
		if err := c.InsertBatch(ctx, events443(r, n, size)); err != nil {
			t.Fatal(err)
		}
	}
	if pre > 0 {
		put(pre)
		if err := c.CheckpointAll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range txs {
		put(n)
	}
	copy443(t, src, path)
}

func copy443(t *testing.T, src, dst string) {
	t.Helper()
	to := FilePaths(dst)
	for i, p := range FilePaths(src) {
		b, err := os.ReadFile(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err == nil {
			err = os.WriteFile(to[i], b, 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func rows443(t *testing.T, path string, opts OpenOptions) int64 {
	t.Helper()
	ctx := context.Background()
	c, err := OpenWith(ctx, path, opts)
	if err != nil {
		t.Fatalf("opening %s: %v", path, err)
	}
	defer func() { _ = c.Close() }()
	n, err := c.RowCount(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if opts.MemoryLimit != "" && c.MemoryLimit() != opts.MemoryLimit {
		t.Errorf("open under %s, want its normal limit %s", c.MemoryLimit(), opts.MemoryLimit)
	}
	return n
}

func grant443(ceiling int64, startup bool) RaiseReplay {
	return func() ReplayGrant { return ReplayGrant{Ceiling: ceiling, Startup: startup} }
}

// The scan reads the WAL DuckDB writes. When this fails after a DuckDB
// upgrade the WAL's format changed: read the new one, or the estimate is
// the whole WAL's size for every segment.
func TestLargestTransaction443_ReadsDuckDBsWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.duckdb")
	files443(t, path, 1000, 0, 10, 700, 40)
	st, err := os.Stat(path + ".wal")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path + ".wal")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	n, _, err := scanTransactions(f, st.Size())
	if err != nil {
		t.Fatalf("the scan does not know this WAL: %v", err)
	}
	// 700 events of 1,000 bytes twice, with their other columns.
	if n < 700*2000 || n > 700*2200 {
		t.Errorf("largest transaction = %d bytes of a %d byte WAL, want about 1.4MB", n, st.Size())
	}
}

// The WAL that an earlier Logpond with DuckDB 1.5.6 left has a shorter
// header, and is read as well (#453).
func TestWALScan453_FileOf156(t *testing.T) {
	in, err := os.Open("testdata/open-hour-1.5.6.duckdb.wal.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close() }()
	z, err := gzip.NewReader(in)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "a.wal")
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if n, _, err := scanTransactions(f, int64(len(b))); err != nil || n <= 0 {
		t.Errorf("the largest transaction has %d bytes, %v", n, err)
	}
}

// Anything the scan does not know counts as one transaction with all that
// follows it, and a size in it is never allocated.
func TestLargestTransaction443_FallsBackToTheWholeWAL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "s.duckdb")
	files443(t, path, 200, 0, 5, 5)
	good, err := os.ReadFile(path + ".wal")
	if err != nil {
		t.Fatal(err)
	}
	if n := largestTransaction(path + ".wal"); n >= int64(len(good)) {
		t.Fatalf("the untouched WAL counts whole: %d of %d", n, len(good))
	}
	edit := func(at int, b ...byte) []byte {
		out := bytes.Clone(good)
		copy(out[at:], b)
		return out
	}
	huge := bytes.Repeat([]byte{0xff}, 8)
	f, err := os.Open(path + ".wal")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	// last is where the last of the three transactions starts: the table,
	// and the two inserts.
	_, last, _ := scanTransactions(f, int64(len(good))-1)
	if last <= 0 || last >= int64(len(good)) {
		t.Fatalf("the last transaction starts at %d of %d", last, len(good))
	}
	first, err := scanHeader(bufio.NewReader(bytes.NewReader(good)))
	if err != nil {
		t.Fatal(err)
	}
	whole := func(b []byte) int64 { return int64(len(b)) }
	tail := func(b []byte) int64 { return max(int64(len(b))-last, largestTransaction(path+".wal")) }
	for _, tc := range []struct {
		name string
		b    []byte
		want func([]byte) int64
	}{
		{"another version", edit(5, 3), whole},
		{"a cut-off header", good[:4], whole},
		{"a header cut off in its fields", good[:first-3], whole},
		{"an identifier of another length", edit(8, 17), whole},
		{"a huge entry", edit(int(first), huge...), whole},
		{"an entry of no size", edit(int(first), make([]byte, 8)...), whole},
		{"no WAL at all", []byte("not a write-ahead log, but a text file"), whole},
		// What a kill or a full disk leaves counts from the last flush
		// entry before it, so one does not close an hour whose replay
		// fits.
		{"a cut-off tail", good[:len(good)-3], tail},
		{"no last flush", good[:len(good)-21], tail},
		{"a long tail", append(bytes.Clone(good[:last]), bytes.Repeat([]byte{0xff}, 9000)...), func([]byte) int64 { return 9000 }},
	} {
		p := filepath.Join(dir, "bad.wal")
		if err := os.WriteFile(p, tc.b, 0o644); err != nil {
			t.Fatal(err)
		}
		if n := largestTransaction(p); n != tc.want(tc.b) {
			t.Errorf("%s: %d bytes of %d, want %d", tc.name, n, len(tc.b), tc.want(tc.b))
		}
	}
	if n := largestTransaction(filepath.Join(dir, "missing.wal")); n != 0 {
		t.Errorf("no WAL: %d bytes, want 0", n)
	}
}

// A replay that needs more than the segment's limit opens with more, and
// the segment then runs under its own limit.
func TestOpenWith443_RaisesForTheReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.duckdb")
	files443(t, path, 64000, 100, 100)
	if _, err := OpenWith(context.Background(), path, OpenOptions{MemoryLimit: "10MB"}); !isMemoryFailure(err) {
		t.Fatalf("opening under 10MB without a raise = %v; the fixture no longer runs out of memory", err)
	}
	if n := rows443(t, path, OpenOptions{MemoryLimit: "10MB", RaiseReplay: grant443(64e6, true)}); n != 200 {
		t.Errorf("%d rows, want 200", n)
	}
	if _, err := os.Stat(path + replayMarkerName); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the marker is still there: %v", err)
	}
}

// A replay over the ceiling leaves the files byte for byte as they were.
// While the server runs it is not even tried.
func TestOpenWith443_OverTheCeiling(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.duckdb")
	files443(t, path, 64000, 100, 100)
	before := read443(t, path)
	for _, startup := range []bool{true, false} {
		_, err := OpenWith(context.Background(), path, OpenOptions{MemoryLimit: "8MB", RaiseReplay: grant443(10e6, startup)})
		var re *ReplayMemoryError
		if !errors.As(err, &re) || re.Ceiling != 10e6 || re.Need <= re.Ceiling {
			t.Fatalf("startup %v: %v, want a ReplayMemoryError at 10MB", startup, err)
		}
		if (re.Err != nil) != startup {
			t.Errorf("startup %v: tried = %v", startup, re.Err != nil)
		}
		if !errors.Is(err, diskspace.ErrNeedsMemory) || !errors.Is(err, diskspace.ErrSegmentUnavailable) || diskspace.IsFull(err) {
			t.Errorf("startup %v: the error is not told apart from a full disk: %v", startup, err)
		}
		if !bytes.Equal(before, read443(t, path)) {
			t.Fatalf("startup %v: the files changed", startup)
		}
	}
}

func read443(t *testing.T, path string) []byte {
	t.Helper()
	var all []byte
	for _, p := range FilePaths(path) {
		b, err := os.ReadFile(p)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		all = append(append(all, b...), 0)
	}
	return all
}

// walOf100 is 100 events in 20 transactions, for files443 with events of
// 300KB. They replay one after the other under 16MB, and need 34MB for
// their checkpoint, which holds a column of them at once.
var walOf100 = []int{5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5}

// A checkpoint that ran out of memory is not repeated at the limit it
// failed at: the reopen after it replays and checkpoints with more.
func TestReopen443_RaisesAfterACheckpointOutOfMemory(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	files443(t, path, 300000, 20, walOf100...)
	c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: "16MB", CheckpointBytes: 1 << 40, RaiseReplay: grant443(128e6, false)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.CheckpointFrozen(ctx); !IsInvalidated(err) || !isMemoryFailure(err) {
		t.Fatalf("checkpoint under 16MB = %v; the fixture no longer runs out of memory", err)
	}
	if err := c.Reopen(ctx); err != nil {
		t.Fatal(err)
	}
	if n := c.WALBytes(); n != 0 {
		t.Errorf("%d bytes of WAL after the reopen, want none", n)
	}
	if n, err := c.RowCount(ctx); err != nil || n != 120 {
		t.Errorf("%d rows, %v; want 120", n, err)
	}
	if c.MemoryLimit() != "16MB" {
		t.Errorf("limit %s after the reopen, want 16MB", c.MemoryLimit())
	}
}

// The marker keeps a file closed only after replayMaxDeaths tries that
// ended with the process, and only while nothing is different.
func TestReplayMarker443(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.duckdb")
	files443(t, path, 200, 5, 5)
	files := withWAL(segmentFiles(path))
	const ceiling = 64e6
	run := func(ceiling int64) (tried string, err error) {
		err = withRaisedMemory(files, 32e6, 0, grant443(ceiling, true), func(limit string) error {
			tried = limit
			return nil
		})
		return tried, err
	}
	died := func(n int, edit func(*replayMark)) {
		m := newReplayMarker(files, ceiling)
		if edit != nil {
			edit(&m.mark)
		}
		m.write(n)
	}
	died(1, nil)
	if tried, err := run(ceiling); err != nil || tried != "64MB" {
		t.Errorf("after one death: tried %q, %v; want one try at the ceiling", tried, err)
	}
	died(replayMaxDeaths, nil)
	if tried, err := run(ceiling); tried != "" || !errors.Is(err, diskspace.ErrNeedsMemory) {
		t.Errorf("after %d deaths: tried %q, %v; want no try", replayMaxDeaths, tried, err)
	}
	if tried, err := run(ceiling + 1e6); err != nil || tried == "" {
		t.Errorf("with a higher ceiling: tried %q, %v; want a try", tried, err)
	}
	died(replayMaxDeaths, func(m *replayMark) { m.WALs[0]-- })
	if tried, _ := run(ceiling); tried != "" {
		t.Errorf("tried again because the WAL grew: a write would hide a crash loop")
	}
	for name, edit := range map[string]func(*replayMark){
		"another build": func(m *replayMark) { m.Build = "older" },
		"a folded WAL":  func(m *replayMark) { m.WALs[0]++ },
	} {
		died(replayMaxDeaths, edit)
		if tried, err := run(ceiling); err != nil || tried == "" {
			t.Errorf("%s: tried %q, %v; want a try", name, tried, err)
		}
	}
	// Two kills cost a healthy file an hour; each one after that doubles
	// the wait, up to a day.
	for _, tc := range []struct {
		deaths int
		age    time.Duration
		try    bool
	}{
		{replayMaxDeaths, 50 * time.Minute, false}, {replayMaxDeaths, 61 * time.Minute, true},
		{3, 61 * time.Minute, false}, {3, 121 * time.Minute, true},
		{50, 23 * time.Hour, false}, {50, 25 * time.Hour, true},
	} {
		died(tc.deaths, nil)
		old := time.Now().Add(-tc.age)
		if err := os.Chtimes(files[0]+replayMarkerName, old, old); err != nil {
			t.Fatal(err)
		}
		tried, err := run(ceiling)
		var re *ReplayMemoryError
		if (tried != "") != tc.try || errors.As(err, &re) == tc.try || (re != nil && (re.Deaths != tc.deaths || filepath.Base(re.Marker) != "s.duckdb.replaying")) {
			t.Errorf("%d deaths, %v ago: tried %q, %v; want a try %v", tc.deaths, tc.age, tried, err, tc.try)
		}
	}
	if err := os.WriteFile(files[0]+replayMarkerName, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if tried, err := run(ceiling); err != nil || tried == "" {
		t.Errorf("a damaged marker: tried %q, %v; want a try", tried, err)
	}
	// One left by a try that was killed after its checkpoint goes with
	// the next open. One beside a WAL stays, or a process that ends each
	// time it folds after a failed checkpoint is never counted twice.
	newReplayMarker(files, ceiling).write(1)
	rows443(t, path, OpenOptions{MemoryLimit: "64MB", RaiseReplay: grant443(ceiling, true)})
	if _, err := os.Stat(path + ".wal"); err == nil {
		if n, _ := newReplayMarker(files, ceiling).read(); n != 1 {
			t.Errorf("%d deaths after an open that left the WAL, want 1", n)
		}
	}
	whole := filepath.Join(t.TempDir(), "w.duckdb")
	files443(t, whole, 200, 5)
	newReplayMarker([]string{whole}, ceiling).write(1)
	rows443(t, whole, OpenOptions{MemoryLimit: "64MB", RaiseReplay: grant443(ceiling, true)})
	if _, err := os.Stat(whole + replayMarkerName); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a marker is left after its files opened: %v", err)
	}
	// A ceiling that is higher only because less is open does not start
	// the count again, whatever it was when the marker was left.
	marked := ReplayGrant{Ceiling: 48e6, Mark: 80e6, Startup: true}
	marked.marker(files).write(replayMaxDeaths)
	marked.Ceiling = 80e6
	if err := withGrant(marked, files, 32e6, 0, func(int64, string) error { return nil }); !errors.Is(err, diskspace.ErrNeedsMemory) {
		t.Errorf("tried again with fewer segments open: %v", err)
	}
	marked.Mark = 81e6
	if err := withGrant(marked, files, 32e6, 0, func(int64, string) error { return nil }); err != nil {
		t.Errorf("with more memory on the host: %v, want a try", err)
	}
	// The marker is there, and counts, while a try runs.
	_ = withRaisedMemory(files, 32e6, 0, grant443(ceiling, true), func(string) error {
		b, err := os.ReadFile(files[0] + replayMarkerName)
		var m replayMark
		if err != nil || json.Unmarshal(b, &m) != nil || m.Deaths != 1 {
			t.Errorf("marker during a try = %s, %v", b, err)
		}
		return nil
	})
}

// A stop at any step of a raised replay leaves files that open as
// before, with every event once. Each stop runs in its own process: a
// kill before each statement, DuckDB failing inside its checkpoint
// before and after it writes the header, and a disk that fills up during
// the checkpoint (a file size limit).
func TestFold443_StoppedAtEachStep(t *testing.T) {
	if step := os.Getenv("LOGPOND_FOLD443"); step != "" {
		foldChild443(step, os.Getenv("LOGPOND_FOLD443_PATH"))
	}
	src := filepath.Join(t.TempDir(), "src.duckdb")
	files443(t, src, 8000, 100, 60, 60)
	for _, step := range []string{"kill attach", "kill checkpoint", "kill detach",
		"abort before_header", "abort before_truncate", "abort after_free_list_write", "full checkpoint"} {
		t.Run(step, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.duckdb")
			copy443(t, src, path)
			cmd := exec.Command(os.Args[0], "-test.run=^TestFold443_StoppedAtEachStep$")
			cmd.Env = append(os.Environ(), "LOGPOND_FOLD443="+step, "LOGPOND_FOLD443_PATH="+path)
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "at "+step) {
				t.Fatalf("the child did not stop at %s: %v\n%s", step, err, out)
			}
			t.Logf("%s", out)
			// By a normal open, and by another raised replay.
			again := filepath.Join(t.TempDir(), "s.duckdb")
			copy443(t, path, again)
			if n := rows443(t, path, OpenOptions{MemoryLimit: "128MB"}); n != 220 {
				t.Errorf("a normal open reads %d rows, want 220", n)
			}
			if err := FoldSegment(context.Background(), again, OpenOptions{MemoryLimit: "64MB", RaiseReplay: grant443(128e6, true)}); err != nil {
				t.Fatal(err)
			}
			if n := rows443(t, again, OpenOptions{MemoryLimit: "128MB"}); n != 220 {
				t.Errorf("after another raised replay %d rows, want 220", n)
			}
		})
	}
}

// foldChild443 folds the segment at path and stops at step.
func foldChild443(step, path string) {
	kind, what, _ := strings.Cut(step, " ")
	foldTestStep = func(s string, exec func(string) error) error {
		switch {
		case kind == "kill" && s == what:
			fmt.Println("at", step)
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			time.Sleep(time.Minute)
		case kind == "abort" && s == "checkpoint":
			fmt.Println("at", step)
			return exec("SET debug_checkpoint_abort='" + what + "'")
		case kind == "full" && s == what:
			fmt.Println("at", step)
			st, err := os.Stat(path)
			if err != nil {
				return err
			}
			var lim syscall.Rlimit
			if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &lim); err != nil {
				return err
			}
			lim.Cur = uint64(st.Size()) + 300<<10
			return syscall.Setrlimit(syscall.RLIMIT_FSIZE, &lim)
		}
		return nil
	}
	err := FoldSegment(context.Background(), path, OpenOptions{MemoryLimit: "64MB", RaiseReplay: grant443(128e6, true)})
	if err == nil {
		fmt.Println("the fold finished")
		os.Exit(0)
	}
	fmt.Println("the fold failed:", err)
	os.Exit(3)
}

// With no memory to raise to, a checkpoint that ran out leaves the
// database open with its WAL, as before #443, and writes go on. They have
// more than it, as after a seal that lowered the limit.
func TestReopen443_StaysOpenWhenOnlyTheCheckpointDoesNotFit(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		limit   string
		ceiling int64
		deaths  int
	}{
		{name: "the raise is refused", limit: "16MB", ceiling: 16e6},
		{name: "the raise runs out too", limit: "16MB", ceiling: 20e6},
		{name: "the last tries ended with the process", limit: "16MB", ceiling: 128e6, deaths: replayMaxDeaths},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.duckdb")
			files443(t, path, 300000, 20, walOf100...)
			c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: tc.limit, CheckpointBytes: 1 << 40, RaiseReplay: grant443(tc.ceiling, false)})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			for round := int64(1); round <= 2; round++ {
				if tc.deaths > 0 {
					newReplayMarker(withWAL(segmentFiles(path)), tc.ceiling).write(tc.deaths)
				}
				if err := c.CheckpointAll(ctx); !IsInvalidated(err) || !isMemoryFailure(err) {
					t.Fatalf("checkpoint = %v; the fixture no longer runs out of memory", err)
				}
				if broken, err := c.ReopenState(); broken {
					t.Fatalf("round %d: closed after a checkpoint that ran out: %v", round, err)
				}
				if n, err := c.RowCount(ctx); err != nil || n != 120+round-1 {
					t.Fatalf("round %d: %d rows, %v; want %d", round, n, err, 120+round-1)
				}
				if c.MemoryLimit() != tc.limit {
					t.Errorf("limit %s, want %s", c.MemoryLimit(), tc.limit)
				}
				if err := c.SetMemoryLimit(ctx, "128MB"); err != nil {
					t.Fatal(err)
				}
				if err := c.InsertBatch(ctx, events443(rand.New(rand.NewSource(1)), 1, 100)); err != nil {
					t.Fatal(err)
				}
				if err := c.SetMemoryLimit(ctx, tc.limit); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// Every event stays searchable while large events are written on a host
// with nothing to spare, through checkpoints that run out of memory. They
// run under less than the writes, which also run out once the WAL is more
// than their limit.
func TestInsert443_CheckpointsThatRunOutLoseNoSearch(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	c, err := OpenWith(ctx, path, OpenOptions{MemoryLimit: "32MB", CheckpointBytes: 1 << 40, RaiseReplay: grant443(12e6, false)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	r := rand.New(rand.NewSource(443))
	failed, stored := 0, int64(0)
	for i := 0; failed < 4; i++ {
		if i > 60 {
			t.Fatal("no checkpoint ran out of memory; the fixture shows nothing")
		}
		evs := events443(r, 4, 300000)
		for j := range evs {
			evs[j].Rest = ""
		}
		switch err := c.InsertBatch(ctx, evs); {
		case err == nil:
			stored += 4
		case !isMemoryFailure(err):
			t.Fatalf("flush %d: %v", i, err)
		}
		if c.walBytes(0) > 20e6 {
			if err := c.SetMemoryLimit(ctx, "12MB"); err != nil {
				t.Fatal(err)
			}
			// The background checkpoint, without its backoff.
			if err := c.CheckpointAll(ctx); isMemoryFailure(err) {
				failed++
			}
			if err := c.SetMemoryLimit(ctx, "32MB"); err != nil {
				t.Fatal(err)
			}
		}
		if n, err := c.RowCount(ctx); err != nil || n != stored {
			t.Fatalf("after flush %d: %d events, %v; want %d", i, n, err, stored)
		}
	}
}

// checkpoint443 fails the test unless a copy of the segment at path opens
// under limit and its checkpoint runs out of memory there.
func checkpoint443(t *testing.T, path, limit string) {
	t.Helper()
	to := filepath.Join(t.TempDir(), "s.duckdb")
	copy443(t, path, to)
	c, err := OpenWith(context.Background(), to, OpenOptions{MemoryLimit: limit, CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if err := c.CheckpointAll(context.Background()); !isMemoryFailure(err) {
		t.Fatalf("checkpoint under %s = %v; the fixture no longer runs out of memory", limit, err)
	}
}

// A replay over the segment's limit whose checkpoint does not fit the
// ceiling opens too: under more memory while it replays, and under its
// own limit after.
func TestOpenWith443_ReplayFitsAndCheckpointDoesNot(t *testing.T) {
	for _, startup := range []bool{true, false} {
		path := filepath.Join(t.TempDir(), "s.duckdb")
		files443(t, path, 300000, 20, append([]int{10}, walOf100...)...)
		// The replay fits the ceiling of 20MB, the checkpoint does not.
		checkpoint443(t, path, "20MB")
		if n := rows443(t, path, OpenOptions{MemoryLimit: "10MB", RaiseReplay: grant443(20e6, startup)}); n != 130 {
			t.Errorf("startup %v: %d rows, want 130", startup, n)
		}
		if _, err := os.Stat(path + replayMarkerName); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the marker is still there: %v", err)
		}
	}
}

// The least a replay may need is not enough for transactions of one event
// that JSON escapes to six times its size: refused for their checkpoint,
// they are replayed under all there is to give.
func TestOpenWith443_EscapedEventsNeedMoreThanEstimated(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.duckdb")
	c, err := OpenWith(ctx, path, OpenOptions{CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	lt := strings.Repeat("<", 2<<20)
	for range 6 {
		if err := c.InsertBatch(ctx, []ingest.Event{{Timestamp: time.Date(2026, 5, 12, 11, 0, 0, 0, time.UTC), Source: "s", Rest: lt, Attributes: map[string]any{"m": lt}}}); err != nil {
			t.Fatal(err)
		}
	}
	to := filepath.Join(t.TempDir(), "s.duckdb")
	copy443(t, path, to)
	_ = c.Close()
	need, room := replayNeed(withWAL(segmentFiles(to)))
	if _, err := OpenWith(ctx, to, OpenOptions{MemoryLimit: limits.FormatDuckDB(need)}); !isMemoryFailure(err) {
		t.Fatalf("opening under the least it may need = %v; the fixture no longer runs out of memory", err)
	}
	for _, failedAt := range []int64{0, room} {
		if n := rows443(t, to, OpenOptions{MemoryLimit: "16MB", MemoryFailedAt: failedAt, RaiseReplay: grant443(room, false)}); n != 6 {
			t.Errorf("a checkpoint failed at %d: %d rows, want 6", failedAt, n)
		}
	}
}

func TestReplayNeed443_CoversTheMeasured(t *testing.T) {
	// Transactions in the WAL and the limit their replay needed (DuckDB
	// 1.4.1, docs/internals/notes/443-replay-memory.md).
	for _, m := range []struct{ tx, need float64 }{{14.5, 28}, {58, 112}} { // the second of one event of <
		if got := limits.ReplayRoom(int64(m.tx * 1e6)); got < int64(m.need*1e6) {
			t.Errorf("room for a transaction of %.1fMB: %d bytes, but it needed %.0fMB", m.tx, got, m.need)
		}
	}
	for _, m := range []struct{ tx, need float64 }{{6.4, 12}, {12.8, 14}, {25.6, 32}, {51.2, 60}} {
		if got := limits.ReplayNeed(int64(m.tx * 1e6)); got < int64(m.need*1e6) {
			t.Errorf("a transaction of %.1fMB: %d bytes, but it needed %.0fMB", m.tx, got, m.need)
		}
	}
}

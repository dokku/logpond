package segments_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

const mib = 1 << 20

// The inspect reader follows the sealed-read rule (#255): its statements
// need 16MiB on one thread and are aggregations, so the first thread
// takes the 64MB floor and each further one 16MiB, as many as the row
// groups, the CPUs and L_read allow.
func TestInspectGrant(t *testing.T) {
	cases := []struct {
		name        string
		limit       int64
		cpus, rgs   int
		wantMem     int64
		wantThreads int
	}{
		{"one row group", 200_000_000, 4, 1, 64_000_000, 1},
		{"row groups bind", 200_000_000, 4, 3, 64_000_000 + 2*16*mib, 3},
		{"cpus bind", 200_000_000, 2, 12, 64_000_000 + 16*mib, 2},
		{"the pool binds", 100_000_000, 8, 12, 64_000_000 + 2*16*mib, 3},
		{"the floor pool", 64_000_000, 4, 3, 64_000_000, 1},
		{"no pool is the floor", 0, 4, 3, 64_000_000, 1},
		{"no cpus is one thread", 1_070_000_000, 0, 12, 64_000_000, 1},
		{"no row groups is one thread", 1_070_000_000, 4, 0, 64_000_000, 1},
		{"32KB pool on 16 cpus", 1_070_000_000, 16, 100, 64_000_000 + 15*16*mib, 16},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mem, th := segments.InspectGrant(c.limit, c.cpus, c.rgs)
			if mem != c.wantMem || th != c.wantThreads {
				t.Errorf("InspectGrant(%d, %d, %d) = %d, %d; want %d, %d", c.limit, c.cpus, c.rgs, mem, th, c.wantMem, c.wantThreads)
			}
			if limit := max(c.limit, 64_000_000); mem > limit {
				t.Errorf("grant %d is over L_read %d", mem, limit)
			}
		})
	}
}

// newBoundManager is a manager with an L_read and a thread cap.
func newBoundManager(t *testing.T, limit int64, threads int) (*segments.Manager, *catalog.Catalog, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, err := segments.New(segments.Options{
		DataDir:         dir,
		Window:          time.Hour,
		SealGrace:       time.Second,
		MemoryLimit:     "128MB",
		MaxThreads:      threads,
		SealedReadLimit: limit,
		Catalog:         cat,
		Now:             clock.Now,
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr, cat, dir
}

// writeSealed writes a sealed Parquet for id with rows rows in row groups
// of 2,048, from three sources.
func writeSealed(t *testing.T, dir, id string, rows int) string {
	t.Helper()
	ctx := context.Background()
	sealedDir := filepath.Join(dir, "segments", "sealed")
	if err := os.MkdirAll(sealedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(sealedDir, "segment-"+id+".parquet")
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = c.Close() }()
	q := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2026-05-12 13:00:00+00' + to_microseconds(i) AS "timestamp",
		'svc' AS service, 'info' AS level, 'm' || i AS message, 'h' AS host,
		'src' || (i %% 3) AS source, '{}' AS attributes, '{}' AS raw
		FROM range(%d) t(i)) TO '%s' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)`, rows, path)
	if _, err := c.Conn().ExecContext(ctx, q); err != nil {
		t.Fatalf("writing parquet: %v", err)
	}
	return path
}

// settingAs is what DuckDB reports for memory_limit set to n bytes the
// way inspectParquet sets it.
func settingAs(t *testing.T, n int64) string {
	t.Helper()
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Conn().ExecContext(ctx, fmt.Sprintf("SET memory_limit = '%dKiB'", (n+1023)/1024)); err != nil {
		t.Fatal(err)
	}
	var s string
	if err := c.Conn().QueryRowContext(ctx, "SELECT current_setting('memory_limit')").Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

type inspectCall struct {
	memory         int64
	threads        int
	attempt        int
	memSetting     string
	threadsSetting int64
}

// Recovery inspects an unknown sealed Parquet with the memory_limit and
// threads the rule gives, and DuckDB holds them while it reads.
func TestRecover_InspectReaderIsBounded(t *testing.T) {
	ctx := context.Background()
	mgr, cat, dir := newBoundManager(t, 200_000_000, 4)
	id := "202605121300"
	footer, err := duckdb.ParquetFooterBytes(writeSealed(t, dir, id, 3*2048))
	if err != nil {
		t.Fatal(err)
	}

	var calls []inspectCall
	defer segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		c := inspectCall{memory: memory, threads: threads, attempt: attempt}
		if err := conn.QueryRowContext(ctx, "SELECT current_setting('memory_limit'), current_setting('threads')").Scan(&c.memSetting, &c.threadsSetting); err != nil {
			return err
		}
		calls = append(calls, c)
		return nil
	})()

	rec, err := segments.RecoverAll(ctx, mgr)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(rec.SealedRegistered) != 1 || rec.SealedRegistered[0] != id {
		t.Fatalf("SealedRegistered = %v, want [%s]", rec.SealedRegistered, id)
	}
	// The first thread adds the footer, read under memory_limit (#304).
	wantMem := int64(64_000_000+2*16*mib) + footer
	if len(calls) != 1 {
		t.Fatalf("inspect attempts = %+v, want one", calls)
	}
	got := calls[0]
	if got.memory != wantMem || got.threads != 3 || got.attempt != 0 {
		t.Errorf("attempt = %+v, want memory %d on 3 threads", got, wantMem)
	}
	if want := settingAs(t, wantMem); got.memSetting != want {
		t.Errorf("DuckDB's memory_limit = %q, want %q", got.memSetting, want)
	}
	if got.threadsSetting != 3 {
		t.Errorf("DuckDB's threads = %d, want 3", got.threadsSetting)
	}
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatalf("get segment: %v", err)
	}
	if seg.RowCount != 3*2048 {
		t.Errorf("row count = %d, want %d", seg.RowCount, 3*2048)
	}
	if seg.SourceNames.String != `["src0","src1","src2"]` {
		t.Errorf("sources = %q", seg.SourceNames.String)
	}
}

// Without an L_read the inspect reader still has the floor on one thread.
func TestRecover_InspectReaderFloorWithoutPool(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newBoundManager(t, 0, 0)
	writeSealed(t, dir, "202605121300", 3*2048)
	var calls []inspectCall
	defer segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		calls = append(calls, inspectCall{memory: memory, threads: threads, attempt: attempt})
		return nil
	})()
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(calls) != 1 || calls[0].memory != 64_000_000 || calls[0].threads != 1 {
		t.Errorf("attempts = %+v, want one at 64MB on one thread", calls)
	}
}

// starveStmt needs far more memory than any grant in these tests (at
// most 200MB): a hash table of a billion distinct values. With spill off
// DuckDB runs out of memory on it, so the attempt fails as one whose
// statements ran out of memory, while the instance's memory_limit stays
// at the attempt's grant and a retry can still raise it (#351).
//
// starve used to lower memory_limit to 1KiB instead. Whenever that lower
// limit took, the retry's own SET memory_limit could not allocate under
// it, so the retry failed before its statements and
// TestRecover_InspectOutOfMemoryKeepsTheFile saw one attempt. No KiB
// threshold is safe: on go-duckdb v2.4.3 (bindings v0.1.21) a SET still
// ran at 32KiB on macOS, but on linux it failed at "0 bytes/32.0 KiB
// used" in 146 of 300 runs after an attempt on 3 threads, as DuckDB
// counts memory in per-CPU caches of about 32KiB each.
// TestStarveRunsOutOfMemory checks both halves.
const starveStmt = "SELECT count(*) FROM (SELECT DISTINCT i FROM range(1000000000) t(i))"

// starve turns spill off, as inspectSettings already has, so starveStmt
// can never become a slow query spilling to disk, and returns its error.
func starve(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, "SET temp_directory = ''"); err != nil {
		return err
	}
	var n int64
	if err := conn.QueryRowContext(ctx, starveStmt).Scan(&n); err != nil {
		return err
	}
	return fmt.Errorf("starve: %d distinct values fit, want out of memory", n)
}

// At the largest grant these tests give, on one thread and on several,
// starve runs out of memory and the retry's settings still run (#351).
func TestStarveRunsOutOfMemory(t *testing.T) {
	ctx := context.Background()
	for _, threads := range []int{1, 3} {
		c, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "62500KiB"})
		if err != nil {
			t.Fatal(err)
		}
		conn := c.Conn()
		for _, s := range []string{"SET memory_limit = '195313KiB'", fmt.Sprintf("SET threads = %d", threads)} {
			if _, err := conn.ExecContext(ctx, s); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
		if err := starve(ctx, conn); !duckdb.IsOutOfMemory(err) {
			t.Errorf("starve on %d threads at 200MB: %v, want out of memory", threads, err)
		}
		for _, s := range []string{"SET memory_limit = '195313KiB'", "SET threads = 1", "SET temp_directory = ''"} {
			if _, err := conn.ExecContext(ctx, s); err != nil {
				t.Errorf("%s after starve on %d threads: %v", s, threads, err)
			}
		}
		_ = c.Close()
	}
}

// A first attempt that runs out of memory is retried once on one thread
// with the whole of L_read, and the Parquet is registered.
func TestRecover_InspectOutOfMemoryRetries(t *testing.T) {
	ctx := context.Background()
	mgr, cat, dir := newBoundManager(t, 200_000_000, 4)
	id := "202605121300"
	writeSealed(t, dir, id, 3*2048)
	var calls []inspectCall
	defer segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		calls = append(calls, inspectCall{memory: memory, threads: threads, attempt: attempt})
		if attempt == 0 {
			return starve(ctx, conn)
		}
		return nil
	})()
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(calls) != 2 || calls[1].memory != 200_000_000 || calls[1].threads != 1 || calls[1].attempt != 1 {
		t.Errorf("attempts = %+v, want a retry at 200MB on one thread", calls)
	}
	if _, err := cat.GetSegment(ctx, id); err != nil {
		t.Errorf("get segment: %v", err)
	}
}

// Running out of memory again is never the file's fault: the start fails
// naming the file, the limit and both remedies, and the Parquet stays in
// sealed/ rather than moving to orphans/.
func TestRecover_InspectOutOfMemoryKeepsTheFile(t *testing.T) {
	ctx := context.Background()
	mgr, cat, dir := newBoundManager(t, 200_000_000, 4)
	id := "202605121300"
	path := writeSealed(t, dir, id, 2048)
	attempts := 0
	defer segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		attempts++
		return starve(ctx, conn)
	})()
	_, err := segments.RecoverAll(ctx, mgr)
	if err == nil {
		t.Fatal("recover succeeded, want an out-of-memory error")
	}
	if errors.Is(err, segments.ErrUnreadableParquet) {
		t.Errorf("err = %v, marked unreadable", err)
	}
	if !duckdb.IsOutOfMemory(err) {
		t.Errorf("err = %v, want DuckDB's out-of-memory error", err)
	}
	for _, want := range []string{path, "at 200MB", "memory_limits.sealed_reads is 200MB", "raise memory_limits.sealed_reads", "move it out of segments/sealed/"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to contain %q", err, want)
		}
	}
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2; err = %v", attempts, err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Errorf("the Parquet left sealed/: %v", err)
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, "orphans")); len(entries) != 0 {
		t.Errorf("orphans/ holds %d entries, want none", len(entries))
	}
	if _, err := cat.GetSegment(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("get segment: %v, want no row", err)
	}
}

// A grant that is already the whole pool on one thread is not retried.
func TestRecover_InspectOutOfMemoryAtTheWholePoolIsNotRetried(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newBoundManager(t, 64_000_000, 4)
	writeSealed(t, dir, "202605121300", 3*2048)
	attempts := 0
	defer segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		attempts++
		return starve(ctx, conn)
	})()
	if _, err := segments.RecoverAll(ctx, mgr); err == nil {
		t.Fatal("recover succeeded, want an out-of-memory error")
	}
	if attempts != 1 {
		t.Errorf("attempts = %d, want 1", attempts)
	}
}

// A damaged Parquet still goes to orphans/ under the limit.
func TestRecover_InspectGarbageParquetIsOrphaned(t *testing.T) {
	ctx := context.Background()
	mgr, cat, dir := newBoundManager(t, 200_000_000, 4)
	id := "202605121300"
	sealedDir := filepath.Join(dir, "segments", "sealed")
	if err := os.MkdirAll(sealedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(sealedDir, "segment-"+id+".parquet")
	if err := os.WriteFile(path, []byte("PAR1 this is not a parquet file PAR1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the damaged Parquet is still in sealed/: %v", err)
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, "orphans")); len(entries) == 0 {
		t.Error("orphans/ is empty, want the damaged Parquet")
	}
	if _, err := cat.GetSegment(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("get segment: %v, want no row", err)
	}
}

// At runtime the check runs on one thread at the 64MB floor, outside the
// pool, with no retry; a deferred catalog write whose check runs out of
// memory stays queued and its Parquet is not orphaned.
func TestDeferred_InspectRuntimeFloorAndOutOfMemory(t *testing.T) {
	ctx := context.Background()
	mgr, cat, dir := newBoundManager(t, 200_000_000, 4)
	id := "202605121300"
	path := writeSealed(t, dir, id, 3*2048)

	var calls []inspectCall
	undo := segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		c := inspectCall{memory: memory, threads: threads, attempt: attempt}
		var spill string
		if err := conn.QueryRowContext(ctx, "SELECT current_setting('threads'), current_setting('temp_directory')").Scan(&c.threadsSetting, &spill); err != nil {
			return err
		}
		if spill != "" {
			t.Errorf("temp_directory = %q, want none", spill)
		}
		calls = append(calls, c)
		return starve(ctx, conn)
	})
	queued := segments.RetryDeferredRegisterSealed(ctx, mgr, id, path)
	undo()
	if queued != 1 {
		t.Errorf("deferred actions = %d, want the write still queued", queued)
	}
	if len(calls) != 1 || calls[0].memory != 64_000_000 || calls[0].threads != 1 || calls[0].threadsSetting != 1 {
		t.Errorf("attempts = %+v, want one at 64MB on one thread", calls)
	}
	if _, err := os.Stat(path); err != nil {
		t.Errorf("the Parquet left sealed/: %v", err)
	}
	if _, err := cat.GetSegment(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("get segment: %v, want no row", err)
	}

	// Once the check fits, the write finishes.
	if queued := segments.RetryDeferred(ctx, mgr); queued != 0 {
		t.Errorf("deferred actions = %d after a check that fits, want 0", queued)
	}
	if _, err := cat.GetSegment(ctx, id); err != nil {
		t.Errorf("get segment: %v", err)
	}
}

// The leftover copy check runs at runtime with its own caller mark: a
// check that runs out of memory fails the job with the queue's remedy
// (move the file out and restart, not raise the setting), and the
// leftover files and the Parquet stay where they are.
func TestCopyCheck_InspectOutOfMemoryIsMarkedQueue(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	var logs bytes.Buffer
	mgr, err := segments.New(segments.Options{
		DataDir:         dir,
		Window:          time.Hour,
		SealGrace:       time.Second,
		MemoryLimit:     "128MB",
		MaxThreads:      4,
		SealedReadLimit: 200_000_000,
		Catalog:         cat,
		Now:             clock.Now,
		Logger:          slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	id := "202605121300"
	activePath := filepath.Join(dir, "segments", "active", id+".duckdb")
	if err := os.MkdirAll(filepath.Dir(activePath), 0o755); err != nil {
		t.Fatal(err)
	}
	c, err := duckdb.Open(ctx, activePath, "")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	parquet := writeSealed(t, dir, id, 2048)

	// Startup's check (the first) fits; the copy check's (every later
	// one) runs out of memory.
	calls := 0
	defer segments.SetInspectStmt(func(ctx context.Context, conn *sql.Conn, memory int64, threads, attempt int) error {
		calls++
		if calls == 1 {
			return nil
		}
		if memory != 64_000_000 || threads != 1 || attempt != 0 {
			t.Errorf("copy check ran at %d on %d threads, attempt %d; want 64MB on one, no retry", memory, threads, attempt)
		}
		return starve(ctx, conn)
	})()

	if _, err := segments.RecoverAll(ctx, mgr); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if calls < 2 {
		t.Fatalf("inspections = %d, want startup's and the copy check's", calls)
	}
	if mgr.QueueLen() != 1 {
		t.Errorf("jobs left = %d, want the copy check still queued", mgr.QueueLen())
	}
	out := logs.String()
	if !strings.Contains(out, "always runs at 64MB") || !strings.Contains(out, "and restart Logpond") {
		t.Errorf("the copy check's failure does not carry the queue's remedy:\n%s", out)
	}
	for _, p := range []string{activePath, parquet} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s moved: %v", p, err)
		}
	}
}

// Each caller's error names the remedy that can work for it: startup can
// use the whole pool, a runtime caller's file is checked again at
// startup, and the copy check always runs at the floor.
func TestInspectOutOfMemoryError_Remedies(t *testing.T) {
	base := errors.New("Out of Memory Error: test")
	cases := []struct {
		caller  segments.InspectCaller
		want    []string
		notWant []string
	}{
		{segments.InspectAtStartup, []string{"raise memory_limits.sealed_reads", "move it out of segments/sealed/"}, []string{"restart"}},
		{segments.InspectAtRuntime, []string{"restart Logpond, whose startup check", "move it out of segments/sealed/ and restart Logpond"}, nil},
		{segments.InspectInQueue, []string{"always runs at 64MB", "move it out of segments/sealed/ and restart Logpond"}, []string{"raise"}},
	}
	for _, c := range cases {
		e := &segments.InspectOutOfMemoryError{Path: "/data/segments/sealed/segment-202605121300.parquet", MemoryLimit: 64_000_000, SealedReads: 200_000_000, Caller: c.caller, Err: base}
		msg := e.Error()
		for _, w := range append([]string{e.Path, "at 64MB", "memory_limits.sealed_reads is 200MB"}, c.want...) {
			if !strings.Contains(msg, w) {
				t.Errorf("caller %d: %q lacks %q", c.caller, msg, w)
			}
		}
		for _, w := range c.notWant {
			if strings.Contains(msg, w) {
				t.Errorf("caller %d: %q has %q", c.caller, msg, w)
			}
		}
		if !errors.Is(e, base) {
			t.Errorf("caller %d: does not unwrap to DuckDB's error", c.caller)
		}
	}
}

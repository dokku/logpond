package duckdb_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #144: what the segment manager needs from a connection to handle a
// full disk.

func setting(t *testing.T, c *duckdb.Connection, name string) string {
	t.Helper()
	var v string
	if err := c.DB().QueryRowContext(context.Background(), "SELECT current_setting('"+name+"')::VARCHAR").Scan(&v); err != nil {
		t.Fatalf("reading %s: %v", name, err)
	}
	return v
}

func TestConnection_ReopenResetsSettingsAndRemovesSpill(t *testing.T) {
	ctx := context.Background()
	c, path, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("a", 50, 0))
	if err := c.Freeze(ctx); err != nil {
		t.Fatal(err)
	}
	def := setting(t, c, "max_temp_directory_size")
	if err := c.SetMaxTempDirectorySize(ctx, 70_000_000); err != nil {
		t.Fatal(err)
	}
	if got := setting(t, c, "max_temp_directory_size"); got == def {
		t.Fatalf("max_temp_directory_size still %q after setting it", got)
	}
	spill := duckdb.SpillDir(path)
	if err := os.MkdirAll(spill, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(spill, "leftover.block"), make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := duckdb.FileBytesAt(path).Spill; got != 4096 {
		t.Fatalf("spill bytes %d, want 4096", got)
	}
	if err := c.Reopen(ctx); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if _, err := os.Stat(spill); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("spill folder still there after the reopen: %v", err)
	}
	if got := setting(t, c, "max_temp_directory_size"); got != def {
		t.Fatalf("max_temp_directory_size %q after the reopen, want the default %q", got, def)
	}
	if !c.Frozen() {
		t.Fatal("the reopen thawed the connection")
	}
	if err := c.InsertBatch(ctx, wide("b", 1, 0)); !errors.Is(err, duckdb.ErrFrozen) {
		t.Fatalf("insert after the reopen: %v, want ErrFrozen", err)
	}
	c.Thaw()
	mustInsert(t, c, wide("b", 10, time.Second))
	if n := countRows(t, c); n != 60 {
		t.Fatalf("%d rows, want 60", n)
	}
	if c.Broken() {
		t.Fatal("Broken after a successful reopen")
	}
	fs := c.FileBytes()
	if fs.Files == 0 || fs.Total() != fs.Files+fs.Spill {
		t.Fatalf("FileBytes = %+v", fs)
	}
}

func TestConnection_ReopenReportsBroken(t *testing.T) {
	ctx := context.Background()
	c, path, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("a", 10, 0))
	// A regular file where the spill folder goes does not stop the
	// attach; taking B's read permission does.
	b := duckdb.FilePaths(path)[2]
	if err := os.Chmod(b, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(b, 0o644) })
	if os.Getuid() == 0 {
		t.Skip("root ignores file permissions")
	}
	err := c.Reopen(ctx)
	if !errors.Is(err, duckdb.ErrBroken) {
		t.Fatalf("reopen with B unreadable: %v, want ErrBroken", err)
	}
	if !c.Broken() {
		t.Fatal("Broken() false after a failed reopen")
	}
	if err := os.Chmod(b, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Reopen(ctx); err != nil {
		t.Fatalf("second reopen: %v", err)
	}
	if n := countRows(t, c); n != 10 {
		t.Fatalf("%d rows, want 10", n)
	}
}

func TestIsTempSpaceExhausted(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "32MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	conn := c.Conn()
	dir := t.TempDir()
	for _, stmt := range []string{
		"SET temp_directory='" + dir + "'",
		"SET max_temp_directory_size='1MB'",
		"SET preserve_insertion_order=false",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	_, err = conn.ExecContext(ctx, "CREATE TABLE big AS SELECT i, md5(i::VARCHAR) || md5((i+1)::VARCHAR) AS s FROM range(3000000) t(i) ORDER BY s")
	if err == nil {
		t.Fatal("a sort far past the memory limit with 1MB of temp space succeeded")
	}
	if !duckdb.IsTempSpaceExhausted(err) {
		t.Fatalf("IsTempSpaceExhausted(%v) = false", err)
	}
	if duckdb.IsTempSpaceExhausted(errors.New("Out of Memory Error: failed to allocate")) {
		t.Fatal("a plain out-of-memory error counted as temp space")
	}
}

func TestCountFiles_ReadOnlyLeavesWAL(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "seg.duckdb")
	c, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: "128MB", CheckpointBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	mustInsert(t, c, wide("a", 30, 0))
	// Copy the files while open, so the copies have WALs.
	cp := filepath.Join(dir, "copy.duckdb")
	for i, p := range duckdb.FilePaths(path) {
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if err := os.WriteFile(duckdb.FilePaths(cp)[i], b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_ = c.Close()
	wal := duckdb.FilePaths(cp)[1]
	before, err := os.Stat(wal)
	if err != nil {
		t.Fatalf("the copy has no WAL: %v", err)
	}
	spill := filepath.Join(dir, "count.spill")
	got, err := duckdb.CountFiles(ctx, []string{cp, duckdb.FilePaths(cp)[2], filepath.Join(dir, "missing.duckdb")},
		duckdb.PrivateOptions{TempDir: spill, MaxTempDirectoryBytes: 64_000_000, MemoryLimit: "64MB"})
	if err != nil {
		t.Fatal(err)
	}
	if got[0]+got[1] != 30 || got[2] != 0 {
		t.Fatalf("counts %v, want 30 across A and B and 0 for the missing file", got)
	}
	after, err := os.Stat(wal)
	if err != nil || after.Size() != before.Size() {
		t.Fatalf("the WAL changed: before %d, after %v %v", before.Size(), after, err)
	}
	if err := duckdb.FoldWALWith(ctx, cp, duckdb.PrivateOptions{TempDir: spill}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(wal); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("WAL left after the fold: %v", err)
	}
}

func TestFoldWALWith_CancelledAfterFoldCountsAsDone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seg.duckdb")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Nothing to fold and a cancelled context: the attach fails, but
	// there is no WAL, so the fold counts as done.
	c, err := duckdb.OpenWith(context.Background(), path, duckdb.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if err := duckdb.FoldWALWith(ctx, path, duckdb.PrivateOptions{TempDir: filepath.Join(dir, "fold.spill")}); err != nil {
		t.Fatalf("fold with no WAL and a cancelled context: %v", err)
	}
}

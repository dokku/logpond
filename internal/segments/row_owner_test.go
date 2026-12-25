package segments

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Only damage sends a reserved late file to orphans/ (#418). The errors
// are DuckDB's own where a test can cause them.
func TestFileDamaged(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	good, other := filepath.Join(dir, "good.duckdb"), filepath.Join(dir, "other.duckdb")
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"ATTACH '" + good + "' AS x", "CREATE TABLE x.events AS SELECT i, md5(i::VARCHAR) m FROM range(100000) t(i)", "DETACH x",
		"ATTACH '" + other + "' AS y", "CREATE TABLE y.t(i INTEGER)", "DETACH y",
	} {
		if _, err := c.Conn().ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	_ = c.Close()
	data, err := os.ReadFile(good)
	if err != nil {
		t.Fatal(err)
	}
	flipped := append([]byte(nil), data...)
	for i := 12288; i < len(flipped); i++ {
		flipped[i] ^= 0xff
	}
	count := func(path string) error {
		_, err := duckdb.CountFiles(ctx, []string{path}, duckdb.PrivateOptions{TempDir: filepath.Join(dir, "spill")})
		return err
	}
	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := count(good); err != nil {
		t.Fatalf("the good file: %v", err)
	}
	folder := filepath.Join(dir, "folder")
	if err := os.Mkdir(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	garbage := count(write("garbage", []byte(strings.Repeat("not a duckdb file ", 1000))))
	io := func(s string) error { return fmt.Errorf("attaching %s: %w", good, errors.New("IO Error: "+s)) }
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"not a database", garbage, true},
		{"cut short", count(write("short", data[:12288])), true},
		{"wrong checksum", count(write("flipped", flipped)), true},
		{"no events table", count(other), true},
		{"cannot be read", count(folder), false},
		{"permission", io(`Cannot open file "` + good + `": Permission denied`), false},
		{"lock", io(`Could not set lock on file "` + good + `": Conflicting lock is held`), false},
		{"open files", io(`Cannot open file "` + good + `": Too many open files`), false},
		{"memory", errors.New("Out of Memory Error: failed to allocate data"), false},
		{"disk", io("No space left on device"), false},
	} {
		if tc.err == nil || fileDamaged(ctx, tc.err) != tc.want {
			t.Errorf("%s: fileDamaged(%v) = %v, want %v", tc.name, tc.err, !tc.want, tc.want)
		}
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if fileDamaged(ended, garbage) {
		t.Error("a damaged file is moved after the context ended")
	}
}

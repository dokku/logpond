package reader_test

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/reader"
)

// #411: a chunk that claims more than 2^62 bytes made the sizing loop for
// ever, and a smaller lie would lift the memory limit.
func TestRead411_SizesThatCannotBe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "segment-one.parquet")
	for _, size := range []int64{1 << 50, 1<<62 + 1, math.MaxInt64} {
		b := parquettest.Grouped("", parquettest.Groups{N: 1, Chunks: 8, Numbers: map[string]int64{"total_uncompressed_size": size,
			"group.num_rows": 1, "file.num_rows": 1, "timestamp": 1_780_000_000_000_000}},
			parquettest.Schema{Columns: parquettest.Columns()})
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			r, err := reader.Open(context.Background(), reader.Options{Paths: []string{path}})
			if err == nil {
				_ = r.Close()
			}
			done <- err
		}()
		select {
		case err := <-done:
			var ie *reader.InputError
			if !errors.As(err, &ie) || !strings.Contains(err.Error(), "sizes that cannot be right") {
				t.Errorf("%d bytes: %v", size, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%d bytes: opening the file does not end", size)
		}
	}
}

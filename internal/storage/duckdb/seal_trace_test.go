//go:build soaksample

package duckdb_test

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// TestExportParquet_SealTrace checks that a soaksample build logs the
// export's steps and, with LOGPOND_SOAK_SEAL_PROFILE set, DuckDB's
// operator times for them (#129).
func TestExportParquet_SealTrace(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	t.Setenv("LOGPOND_SOAK_SEAL_PROFILE", "1")

	ctx := context.Background()
	dir := t.TempDir()
	c, err := duckdb.Open(ctx, filepath.Join(dir, "seg.duckdb"), "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fillSegment(t, c, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), 20000, 2000, 500)
	if err := c.ExportParquet(ctx, filepath.Join(dir, "out.parquet")); err != nil {
		t.Fatal(err)
	}

	out := buf.String()
	t.Log(out)
	for _, want := range []string{"soak seal export", "size=", "parts=", "copy=", "ORDER_BY", "COPY_TO_FILE", "slices=", "row_bytes=", "temp_peak_bytes=", "parts_bytes=", "copy_keeps_order="} {
		if !strings.Contains(out, want) {
			t.Errorf("log has no %q", want)
		}
	}
	if strings.Contains(out, "profile_err") {
		t.Errorf("profiling failed")
	}
}

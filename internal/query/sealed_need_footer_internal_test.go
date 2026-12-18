package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #304: footerOf reads a footer over its instance's 16MB by raising the
// limit for that read, and always lowers it again.
func TestFooterOf_RestoresLimit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	write := func(name string, pad int) catalog.Segment {
		path := filepath.Join(dir, name)
		db, err := duckdb.Open(ctx, "", "1GB")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		q := fmt.Sprintf("COPY (SELECT range AS a, 'x' || range AS raw FROM range(100)) TO '%s' (FORMAT parquet, KV_METADATA {pad304: '%s'})", path, strings.Repeat("x", pad))
		if _, err := db.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
		return catalog.Segment{ID: name, LocalPath: sql.NullString{String: path, Valid: true}}
	}
	e := NewExecutor(nil, nil, nil)
	t.Cleanup(e.Close)
	limit := func() string {
		e.footers.dbMu.Lock()
		defer e.footers.dbMu.Unlock()
		if e.footers.db == nil {
			return "closed"
		}
		var v string
		if err := e.footers.db.DB().QueryRowContext(ctx, "SELECT current_setting('memory_limit')").Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	raises := 0
	var onRaise func()
	footerRaisedHook = func() {
		raises++
		if onRaise != nil {
			onRaise()
		}
	}
	t.Cleanup(func() { footerRaisedHook = nil })

	// A small footer is read at the reader's 16MB: no SET.
	small := write("small.parquet", 0)
	if _, err := e.footerOf(ctx, small); err != nil {
		t.Fatal(err)
	}
	if raises != 0 {
		t.Errorf("a small footer raised the limit %d times", raises)
	}
	base := limit()

	big := write("big.parquet", 20_000_000)
	f, err := e.footerOf(ctx, big)
	if err != nil {
		t.Fatalf("a 20MB footer: %v", err)
	}
	if f.footerBytes < 20_000_000 || raises != 1 {
		t.Errorf("footer bytes %d, raises %d; want a 20MB footer read at a raised limit", f.footerBytes, raises)
	}
	if got := limit(); got != base {
		t.Errorf("limit after a large footer %q, want %q", got, base)
	}

	// A request cancelled after the raise: the read fails, and the limit
	// is lowered anyway, on the same reader.
	big2 := write("big2.parquet", 20_000_000)
	cctx, cancel := context.WithCancel(ctx)
	onRaise = cancel
	if _, err := e.footerOf(cctx, big2); err == nil {
		t.Error("a cancelled read succeeded")
	}
	onRaise = nil
	if got := limit(); got != base {
		t.Errorf("limit after a cancelled read %q, want %q", got, base)
	}

	// A file without a Parquet tail is an error, and a missing one is
	// gone.
	bad := filepath.Join(dir, "bad.parquet")
	if err := os.WriteFile(bad, []byte("not a parquet file at all"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := e.footerOf(ctx, catalog.Segment{ID: "bad", LocalPath: sql.NullString{String: bad, Valid: true}}); err == nil {
		t.Error("a file without a footer read")
	}
	if _, err := e.footerOf(ctx, catalog.Segment{ID: "gone", LocalPath: sql.NullString{String: filepath.Join(dir, "gone"), Valid: true}}); !errors.Is(err, errSegmentGone) {
		t.Errorf("a missing file: %v, want errSegmentGone", err)
	}
}

// #355: with DuckDB's external file cache on, the footer reader kept a
// file's footer after reading it, and a second read of the same file
// (older than about 10 seconds, so DuckDB caches it) needed about twice
// the footer: an 8.5MB footer failed at 16MB, and a 20MB one at its
// raised limit. Concurrent misses for one file each read it again.
func TestFooterOf_RereadsAgedFooters(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	write := func(name string, pad int) catalog.Segment {
		path := filepath.Join(dir, name)
		db, err := duckdb.Open(ctx, "", "1GB")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		q := fmt.Sprintf("COPY (SELECT range AS a, 'x' || range AS raw FROM range(100)) TO '%s' (FORMAT parquet, KV_METADATA {pad355: '%s'})", path, strings.Repeat("x", pad))
		if _, err := db.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
		// DuckDB caches only files not modified in the last 10 seconds.
		old := time.Now().Add(-time.Hour)
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
		return catalog.Segment{ID: name, LocalPath: sql.NullString{String: path, Valid: true}}
	}
	var reads atomic.Int64
	footerReadHook = func() { reads.Add(1) }
	t.Cleanup(func() { footerReadHook = nil })

	mid := write("mid.parquet", 8_500_000)
	big := write("big.parquet", 20_000_000)
	e := NewExecutor(nil, nil, nil)
	t.Cleanup(e.Close)
	for _, s := range []catalog.Segment{mid, big} {
		for i := 0; i < 3; i++ {
			e.forgetFooters(s.ID)
			if _, err := e.footerOf(ctx, s); err != nil {
				t.Errorf("%s read %d: %v", s.ID, i, err)
				break
			}
		}
	}
	e.footers.dbMu.Lock()
	var cached bool
	err := e.footers.db.DB().QueryRowContext(ctx, "SELECT current_setting('enable_external_file_cache')").Scan(&cached)
	e.footers.dbMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if cached {
		t.Error("the footer reader has DuckDB's external file cache on")
	}

	// Concurrent misses for one file read its footer once.
	e2 := NewExecutor(nil, nil, nil)
	t.Cleanup(e2.Close)
	reads.Store(0)
	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = e2.footerOf(ctx, mid)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("caller %d: %v", i, err)
		}
	}
	if got := reads.Load(); got != 1 {
		t.Errorf("%d concurrent misses read the footer %d times, want 1", n, got)
	}
}

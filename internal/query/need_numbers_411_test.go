package query

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/segments"
)

// within fails the test when fn has not returned after a few seconds. A
// loop that never ends ignores contexts, so fn is left behind.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatalf("%s does not end", what)
	}
}

// #411: a chunk that claims more than 2^62 bytes made pow2 shift its power
// to 0 and compare for ever, and sums of such sizes came out negative.
func TestNeed_SizesNearTheLargest(t *testing.T) {
	for n, want := range map[int64]int64{-1: 0, 0: 0, 1: 1, 3: 4, 1 << 20: 1 << 20, 1<<62 - 1: 1 << 62, 1 << 62: 1 << 62, 1<<62 + 1: 1 << 62, math.MaxInt64: 1 << 62} {
		within(t, "pow2", func() {
			if got := pow2(n); got != want {
				t.Errorf("pow2(%d) = %d, want %d", n, got, want)
			}
		})
	}
	// A vector of 2,048 of 4,096 rows is half the chunk.
	for _, u := range []int64{1 << 30, 1 << 55, 1 << 62} {
		if got := (&footer{rowGroups: 1, rows: 4096}).vectorBytes(u); got < u/2 || got > u/2+vectorSize {
			t.Errorf("a vector of a chunk of %d: %d", u, got)
		}
	}
	const limit = 64 << 30
	filter := readSet{colMessage: readFilter, colRaw: readFilter}
	all := fetchReads().add(colAttributes, readJSON)
	for _, u := range []int64{1 << 45, 1 << 53, 1 << 59, 1 << 60, 1 << 61, 1 << 62, 1<<62 + 1, math.MaxInt64} {
		for _, rows := range []int64{0, 1, 100_000, math.MaxInt64} {
			f := &footer{rowGroups: 1, rows: rows, footerBytes: 1 << 20,
				chunks: map[string][2]int64{colMessage: {u, u}, colRaw: {u, u}, colAttributes: {u, u}}}
			within(t, "sizing a statement", func() {
				for _, r := range []readSet{filter, all, {colRaw: readFilter}} {
					n := f.need(r)
					if n < u && n != maxNeed || n > maxNeed || !f.tooLarge(n, limit) {
						t.Errorf("chunks of %d, %d rows: need %d", u, rows, n)
					}
					if p := f.peak(r); p != 0 && p < n {
						t.Errorf("chunks of %d, %d rows: peak %d under need %d", u, rows, p, n)
					}
					if l := f.vectorRoom(limit, r, n); l != limit {
						t.Errorf("chunks of %d, %d rows: a limit of %d", u, rows, l)
					}
					if v := f.vectors(r); v < 0 || v > maxNeed {
						t.Errorf("chunks of %d, %d rows: vectors %d", u, rows, v)
					}
				}
			})
		}
	}
}

// #411: an import refuses a file with such numbers and a search skips its
// segment. Those of a sealed file, which is not looked at, are kept
// without overflowing.
func TestWrongFile_NumbersThatCannotBe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	path := filepath.Join(t.TempDir(), "one.parquet")
	cols := parquettest.Columns()
	// attributes as a struct of three, whose sizes add up. A chunk's path
	// is its column's name here, so the names have the group's.
	nested := append(append([]parquettest.Column{}, cols[:6]...), parquettest.Column{Name: "attributes", Converted: -1, Children: 3},
		parquettest.String("attributes, a"), parquettest.String("attributes, b"), parquettest.String("attributes, c"), cols[7])
	for _, c := range []struct {
		name    string
		columns []parquettest.Column
		v       int64
	}{{"flat", cols, 1<<62 + 1}, {"nested", nested, 1 << 62}, {"largest", nested, math.MaxInt64 - 1}} {
		leaves := 8
		if len(c.columns) > 8 {
			leaves = 10
		}
		b := parquettest.Grouped("", parquettest.Groups{N: 3, Chunks: leaves, Numbers: map[string]int64{
			"total_uncompressed_size": c.v, "total_compressed_size": c.v}}, parquettest.Schema{Columns: c.columns})
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		const says = "cannot be right"
		if err := CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path); err == nil || !strings.Contains(err.Error(), says) {
			t.Errorf("%s: import: %v", c.name, err)
		}
		e := NewExecutor(nil, nil, slog.New(slog.DiscardHandler))
		t.Cleanup(e.Close)
		var wc *WrongColumnsError
		if _, err := e.footerOf(ctx, imported411(path)); !errors.As(err, &wc) || !strings.Contains(wc.Wrong, says) {
			t.Errorf("%s: search: %v", c.name, err)
		}
		seg := imported411(path)
		seg.State, seg.ParquetSHA256.String = catalog.StateSealed, "cd"
		f, err := e.footerOf(ctx, seg)
		if err != nil {
			t.Errorf("%s: sealed: %v", c.name, err)
			continue
		}
		for col, ch := range f.chunks {
			if ch[0] < 1<<62 || ch[1] < 1<<62 {
				t.Errorf("%s: %s has chunks of %v", c.name, col, ch)
			}
		}
		var width int64
		for range 30 {
			width += sealedFacetWidth("service", promote.Snapshot{}, f) + sealedFacetWidth("@x", promote.Snapshot{}, f)
		}
		if width < 1<<40 || facetScanRows(1<<40, width) != 0 {
			t.Errorf("%s: facets are %d bytes wide", c.name, width)
		}
		within(t, "a sealed file's need", func() {
			if n := f.need(fetchReads()); !f.tooLarge(n, 1<<40) {
				t.Errorf("%s: need %d", c.name, n)
			}
		})
	}
}

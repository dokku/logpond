package segments

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// nested is a segment's columns and one more, that many groups deep.
func nested(depth int) []parquettest.Column {
	cols := parquettest.Columns()
	for range depth {
		cols = append(cols, parquettest.Column{Name: "g", Children: 1})
	}
	return append(cols, parquettest.Int64("leaf"))
}

// #411: a footer that DuckDB could not survive, or that readers could
// take for two things, is refused before DuckDB sees it.
func TestGuardParquetFooter(t *testing.T) {
	good := parquettest.Schema{Columns: parquettest.Columns()}
	whole := parquettest.Bytes("")
	footer := whole[4 : len(whole)-8]
	for name, c := range map[string]struct {
		file []byte
		says string
	}{
		"right":            {whole, ""},
		"nested":           {parquettest.File("", parquettest.Schema{Columns: nested(90)}), ""},
		"many beside":      {parquettest.File("", parquettest.Schema{Columns: append(nested(60), nested(60)...)}), ""},
		"nested too deep":  {parquettest.File("", parquettest.Schema{Columns: nested(100)}), "nested too deep"},
		"nested very deep": {parquettest.File("", parquettest.Schema{Columns: nested(9000)}), "nested too deep"},
		"past the root's":  {parquettest.File("", parquettest.Schema{Columns: nested(200), Root: 8}), ""},
		"rows":             {parquettest.Grouped("", parquettest.Groups{N: 3, Chunks: 8, Stat: 20, Encodings: 2, KeyValues: 1, EncodingStats: 2, Histogram: 3, Sorting: 1, FileKeyValues: 2, Orders: 8}, good), ""},
		"a chunk too few":  {parquettest.Grouped("", parquettest.Groups{N: 3, Chunks: 7}, good), "damaged"},
		"a chunk too many": {parquettest.Grouped("", parquettest.Groups{N: 3, Chunks: 9}, good), "damaged"},
		"too many columns": {parquettest.File("", parquettest.Schema{Columns: make([]parquettest.Column, 10000)}), "more than 10000 columns"},
		"geometry":         {parquettest.File("", parquettest.Schema{Columns: append(parquettest.Columns(), parquettest.Column{Name: "g", Physical: 6, Converted: -1, Logical: 17})}), "geometry or geography"},
		"geography":        {parquettest.File("", parquettest.Schema{Columns: append(parquettest.Columns(), parquettest.Column{Name: "g", Physical: 6, Converted: -1, Logical: 18})}), "geometry or geography"},
		"another type":     {parquettest.File("", parquettest.Schema{Columns: append(parquettest.Columns(), parquettest.Column{Name: "g", Physical: 6, Converted: -1, Logical: 1})}), ""},
		"two schemas":      {parquettest.File("", good, good), "more than one schema"},
		"no schema":        {parquettest.File(""), "damaged"},
		"no footer":        {[]byte("PAR1payloadPAR1 and more"), "no Parquet footer"},
		"length too long":  {[]byte("PAR1payloadPAR1"), "does not fit"},
		"empty":            {nil, "too short"},
		"not Thrift":       {parquettest.Wrap("", bytes.Repeat([]byte{0xff}, 100)), "damaged"},
		"cut short":        {parquettest.Wrap("", footer[:len(footer)-1]), "damaged"},
	} {
		path := filepath.Join(t.TempDir(), "one.parquet")
		if err := os.WriteFile(path, c.file, 0o600); err != nil {
			t.Fatal(err)
		}
		err := GuardParquetFooter(path, ImportFooterBudget)
		if (err == nil) != (c.says == "") || err != nil && (!errors.Is(err, duckdb.ErrParquetFooter) || !strings.Contains(err.Error(), c.says)) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := GuardParquetFooter(filepath.Join(t.TempDir(), "none"), ImportFooterBudget); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, duckdb.ErrParquetFooter) {
		t.Errorf("a missing file: %v", err)
	}
}

// #411: every list of a footer is paid for with at least what DuckDB was
// measured to take for an element, by the length it says it has.
func TestGuardFooter_Costs(t *testing.T) {
	schema := parquettest.Schema{Columns: parquettest.Columns()}
	const budget = 1 << 30
	cost := func(g parquettest.Groups) int64 {
		t.Helper()
		b := parquettest.Grouped("", g, schema)
		used, err := guardFooter(b[4:len(b)-8], int64(len(b)), budget)
		if err != nil {
			t.Fatal(err)
		}
		return used
	}
	base := parquettest.Groups{N: 1, Chunks: 8}
	for name, c := range map[string]struct {
		more   func(g *parquettest.Groups)
		n, per int64
	}{
		"row groups":        {func(g *parquettest.Groups) { g.N += 100 }, 100, 8*950 + 100},
		"encodings":         {func(g *parquettest.Groups) { g.Encodings = 100 }, 800, 16},
		"path parts":        {func(g *parquettest.Groups) { g.Paths = 100 }, 800, 38},
		"key-value pairs":   {func(g *parquettest.Groups) { g.KeyValues = 100 }, 800, 118},
		"encoding stats":    {func(g *parquettest.Groups) { g.EncodingStats = 100 }, 800, 31},
		"histograms":        {func(g *parquettest.Groups) { g.Histogram = 100 }, 800, 9},
		"sorting columns":   {func(g *parquettest.Groups) { g.Sorting = 100 }, 100, 22},
		"file's key-values": {func(g *parquettest.Groups) { g.FileKeyValues = 100 }, 100, 85},
		"column orders":     {func(g *parquettest.Groups) { g.Orders = 100 }, 100, 27},
		"statistics":        {func(g *parquettest.Groups) { g.Stat = 1000 }, 7 * 2 * 1000, 2},
	} {
		g := base
		c.more(&g)
		if got := cost(g) - cost(base); got < c.n*c.per {
			t.Errorf("%s: %d bytes, want at least %d", name, got, c.n*c.per)
		}
	}
	names := func(n int) int64 {
		cols := parquettest.Columns()
		for i := range 100 {
			cols = append(cols, parquettest.Int64(strings.Repeat("x", n)+string(rune('a'+i))))
		}
		b := parquettest.File("", parquettest.Schema{Columns: cols})
		used, err := guardFooter(b[4:len(b)-8], int64(len(b)), budget)
		if err != nil {
			t.Fatal(err)
		}
		return used
	}
	if short, long := names(1), names(1001); short < 108*2100 || long-short < 100*1000*17 {
		t.Errorf("names: %d and %d bytes", short, long)
	}
	// Refused on the length alone: DuckDB makes room for the elements
	// before it reads the first, which here is no element.
	b := parquettest.Grouped("", parquettest.Groups{N: 1, Chunks: 1000, Empty: true}, schema)
	if _, err := guardFooter(b[4:len(b)-8], int64(len(b)), 200*1000); err == nil || !strings.Contains(err.Error(), "takes about 1MiB") {
		t.Errorf("a long list of nothing: %v", err)
	}
	b = parquettest.Grouped("", parquettest.Groups{N: 20000, Chunks: 8}, schema)
	used, err := guardFooter(b[4:len(b)-8], int64(len(b)), ImportFooterBudget)
	if says := fmt.Sprintf("its footer takes about %dMiB, more than the limit of 120MiB; write it with larger row groups", used>>20+1); used < 20000*8*950 || err == nil || !strings.Contains(err.Error(), says) {
		t.Errorf("a refusal gives the estimate and the limit: %d bytes, %v", used, err)
	}
	// The elements are read as what DuckDB expects, so a list that says it
	// holds something else is not walked.
	numbers := []byte{1<<4 | thriftI32, 0x02}
	for elem, want := range map[byte]error{thriftI32: nil, thriftStruct: errFooterDamaged} {
		g := &footerGuard{thriftReader: thriftReader{buf: numbers}}
		if err := g.elements(footerField{list: true, elem: elem, cost: 1}); err != want {
			t.Errorf("a list of numbers read as type %d: %v, want %v", elem, err, want)
		}
	}
}

// #411: no size, count or offset of a footer is negative, more than the
// file can hold, or so large that a sum of a few overflows.
func TestGuardParquetFooter_Numbers(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "one.parquet")
	check := func(name string, v int64, payload string) error {
		t.Helper()
		b := parquettest.Grouped(payload, parquettest.Groups{N: 2, Chunks: 8, Numbers: map[string]int64{name: v}}, parquettest.Schema{Columns: parquettest.Columns()})
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		for _, budget := range []int64{ImportFooterBudget, StoredFooterBudget} {
			if err := GuardParquetFooter(path, budget); err != nil {
				return err
			}
		}
		return nil
	}
	refused := func(name string, v int64) {
		t.Helper()
		if err := check(name, v, ""); err != errFooterNumber {
			t.Errorf("%s %d: %v", name, v, err)
		}
	}
	for _, name := range []string{"file.num_rows", "group.num_rows", "group.total_byte_size", "num_values", "total_uncompressed_size"} {
		refused(name, -1)
		refused(name, 1<<40+1)
		refused(name, 1<<62+1)
		// Far more than the file's bytes: a constant column's.
		if err := check(name, 1<<40, ""); err != nil {
			t.Errorf("%s 2^40: %v", name, err)
		}
	}
	const kb = 1024
	for _, name := range []string{"group.total_compressed_size", "total_compressed_size", "data_page_offset", "dictionary_page_offset", "bloom_filter_offset", "bloom_filter_length"} {
		refused(name, -1)
		refused(name, 100*kb)
		if err := check(name, 100*kb, strings.Repeat("x", 100*kb)); err != nil {
			t.Errorf("%s in a file that holds it: %v", name, err)
		}
	}
}

func FuzzGuardFooter(f *testing.F) {
	b := parquettest.Bytes("")
	f.Add(b[4 : len(b)-8])
	f.Fuzz(func(_ *testing.T, buf []byte) { _, _ = guardFooter(buf, 1<<20, 1<<20) })
}

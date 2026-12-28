package query

import (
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

	driver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func imported411(path string) catalog.Segment {
	return catalog.Segment{ID: "one", State: catalog.StateRehydrated, LocalPath: sql.NullString{String: path, Valid: true},
		ParquetSHA256: sql.NullString{String: "ab", Valid: true}}
}

// #411: an import refuses a file, and a search skips its segment, for
// the same reasons, whatever is wrong with its footer. DuckDB's view of
// the columns is the one that counts.
func TestWrongFile_ImportAndSearchAgree(t *testing.T) {
	ctx := context.Background()
	type cols = []parquettest.Column
	file := func(more ...parquettest.Column) []byte {
		return parquettest.File("", parquettest.Schema{Columns: append(parquettest.Columns(), more...)})
	}
	named := func(from, to string) []byte {
		cs := parquettest.Columns()
		for i := range cs {
			if cs[i].Name == from {
				cs[i].Name = to
			}
		}
		return parquettest.File("", parquettest.Schema{Columns: cs})
	}
	untyped := parquettest.Columns()
	for i := range untyped[1:] {
		untyped[i+1] = parquettest.Column{Name: untyped[i+1].Name, Physical: 1, Converted: -1, Logical: 11}
	}
	deep := make(cols, 5000)
	for i := range deep {
		deep[i] = parquettest.Column{Name: "g", Children: 1}
	}
	v2 := parquettest.Columns2()
	// A search reads a missing column as NULL, or casts one, where an
	// import refuses it.
	read := map[string]bool{"long s for s": true, "long s in source": true, "root counts fewer": true}
	for name, c := range map[string]struct {
		file   []byte
		schema int
		says   string
	}{
		"right":                 {parquettest.Bytes(""), 1, ""},
		"version 2":             {parquettest.File("", parquettest.Schema{Columns: v2}), 2, ""},
		"version 2, text":       {parquettest.File("", parquettest.Schema{Columns: append(v2[:7:7], parquettest.String("rest"), parquettest.String("message_at"), parquettest.Int64("line_bytes"))}), 2, `column "message_at" is VARCHAR and must be an integer`},
		"no types":              {parquettest.File("", parquettest.Schema{Columns: untyped}), 1, ""},
		"upper case":            {named("host", "HOST"), 1, ""},
		"second of one name":    {file(parquettest.Int64("HOST")), 1, ""},
		"long s for s":          {named("host", "ho\u017ft"), 1, `column "host" is missing`},
		"long s in source":      {named("source", "\u017fource"), 1, `column "source" is missing`},
		"position column":       {file(parquettest.Int64("file_row_number")), 1, `column "file_row_number" has a name`},
		"position column, case": {file(parquettest.String("File_Row_Number")), 1, `column "file_row_number" has a name`},
		"file name column":      {file(parquettest.String("filename"), parquettest.String("file_index"), parquettest.String("rowid")), 1, ""},
		"root counts fewer":     {parquettest.File("", parquettest.Schema{Columns: parquettest.Columns(), Root: 7}), 1, `column "raw" is missing`},
		"root counts more":      {parquettest.File("", parquettest.Schema{Columns: parquettest.Columns(), Root: 9}), 1, damagedFooter},
		"two schemas":           {parquettest.File("", parquettest.Schema{Columns: parquettest.Columns()}, parquettest.Schema{Columns: cols{parquettest.Int64("x")}}), 1, "more than one schema"},
		"garbage":               {[]byte("PAR1 this is no footerPAR1"), 1, damagedFooter},
		"garbage footer":        {parquettest.Wrap("", []byte("not a footer")), 1, damagedFooter},
		"name is not UTF-8":     {file(parquettest.String("a\xff")), 1, damagedFooter},
		"string stored as int":  {file(parquettest.Column{Name: "x", Physical: 1, Converted: 0}), 1, damagedFooter},
		"decimal, no scale":     {file(parquettest.Column{Name: "x", Physical: 2, Converted: 5}), 1, damagedFooter},
		"fixed, no length":      {file(parquettest.Column{Name: "x", Physical: 7, Converted: -1}), 1, damagedFooter},
		"map of one":            {file(parquettest.Column{Name: "x", Converted: 1, Children: 1}, parquettest.Column{Name: "y", Converted: 2, Children: 1}, parquettest.Int64("z")), 1, damagedFooter},
		"rows of other columns": {parquettest.Grouped("", parquettest.Groups{N: 1, Chunks: 9}, parquettest.Schema{Columns: parquettest.Columns()}), 1, damagedFooter},
		"empty chunks":          {parquettest.Grouped("", parquettest.Groups{N: 1, Chunks: 400000, Empty: true}, parquettest.Schema{Columns: parquettest.Columns()}), 1, "more than the limit of"},
		"nested very deep":      {file(append(deep, parquettest.Int64("leaf"))...), 1, "nested too deep"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "one.parquet")
			if err := os.WriteFile(path, c.file, 0o600); err != nil {
				t.Fatal(err)
			}
			err := CheckImport(ctx, segments.Manifest{SchemaVersion: c.schema}, path)
			var fe *FileError
			if c.says == "" && err != nil || c.says != "" && (!errors.As(err, &fe) || !strings.Contains(fe.Wrong, c.says) || errors.Is(err, segments.ErrImportRetry)) {
				t.Errorf("import: %v", err)
			}
			e := NewExecutor(nil, nil, slog.New(slog.DiscardHandler))
			t.Cleanup(e.Close)
			for range 2 {
				_, err = e.footerOf(ctx, imported411(path))
				var wc *WrongColumnsError
				if ok := c.says == "" || read[name]; ok && err != nil || !ok && (!errors.As(err, &wc) || strings.ReplaceAll(wc.Wrong, "256MiB", "120MiB") != fe.Wrong) {
					t.Errorf("search: %v", err)
				}
			}
		})
	}
	path := filepath.Join(t.TempDir(), "one.parquet")
	many := make(cols, 10000)
	for i := range many {
		many[i] = parquettest.Int64(fmt.Sprint("c", i))
	}
	if err := os.WriteFile(path, file(many...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path); err == nil || !strings.Contains(err.Error(), "more than 10000 columns") {
		t.Errorf("many columns: %v", err)
	}
	if err := os.WriteFile(path, parquettest.Bytes(""), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckImport(ctx, segments.Manifest{SchemaVersion: 2}, path); err == nil || !strings.Contains(err.Error(), "schema_version 2 does not match the Parquet") {
		t.Errorf("another schema version: %v", err)
	}
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, parquettest.Grouped("", parquettest.Groups{N: 100, Chunks: 8, Sorting: 100000}, parquettest.Schema{Columns: parquettest.Columns()}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path); err == nil || !strings.Contains(err.Error(), "MiB, more than the limit of 30MiB") {
		t.Errorf("a long footer: %v", err)
	}
}

// #411: an error that can pass is no verdict on the file: an import can
// be tried again, a search fails, and the next one reads the file anew.
// A damaged file is read again once it changed.
func TestWrongFile_PassingErrors(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "one.parquet")
	put := func(b []byte) {
		t.Helper()
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	put(parquettest.Bytes(""))
	e := NewExecutor(nil, nil, slog.New(slog.DiscardHandler))
	t.Cleanup(e.Close)
	verdict := func(err error) bool {
		var wc *WrongColumnsError
		var fe *FileError
		return errors.As(err, &wc) || errors.As(err, &fe)
	}
	m := segments.Manifest{SchemaVersion: 1}

	ended, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := e.footerOf(ended, imported411(path)); err == nil || verdict(err) {
		t.Errorf("search, cancelled: %v", err)
	}
	if err := CheckImport(ended, m, path); !errors.Is(err, context.Canceled) || verdict(err) {
		t.Errorf("import, cancelled: %v", err)
	}
	if err := CheckImport(ctx, m, path+".gone"); !errors.Is(err, segments.ErrImportRetry) || verdict(err) {
		t.Errorf("import, missing: %v", err)
	}
	if err := CheckImport(ctx, m, path+".gone"); err == nil || strings.Contains(err.Error(), filepath.Dir(path)) {
		t.Errorf("the text has the server's path: %v", err)
	}
	importCheckTime = 0
	if err := CheckImport(ctx, m, path); !errors.Is(err, segments.ErrImportRetry) || verdict(err) {
		t.Errorf("import, out of time: %v", err)
	}
	importCheckTime = 30 * time.Second
	if os.Getuid() != 0 {
		if err := os.Chmod(path, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := e.footerOf(ctx, imported411(path)); err == nil || verdict(err) {
			t.Errorf("search, no permission: %v", err)
		}
		if err := CheckImport(ctx, m, path); !errors.Is(err, segments.ErrImportRetry) || verdict(err) {
			t.Errorf("import, no permission: %v", err)
		}
		if err := os.Chmod(path, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.footerOf(ctx, imported411(path)); err != nil {
		t.Errorf("once it can be read: %v", err)
	}

	damaged := filepath.Join(t.TempDir(), "two.parquet")
	path = damaged
	put(parquettest.Wrap("", []byte("not a footer")))
	if _, err := e.footerOf(ctx, imported411(path)); !verdict(err) {
		t.Errorf("damaged: %v", err)
	}
	put(parquettest.Bytes("put right"))
	if err := os.Chtimes(path, time.Now(), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.footerOf(ctx, imported411(path)); err != nil {
		t.Errorf("once it was put right: %v", err)
	}
	// The same for a file that Logpond wrote itself (#425).
	put(parquettest.Wrap("", []byte("still not a footer")))
	seg := imported411(path)
	seg.State, seg.ParquetSHA256.String = catalog.StateSealed, "cd"
	if _, err := e.footerOf(ctx, seg); !verdict(err) {
		t.Errorf("a sealed segment: %v", err)
	}
}

// #411: which of DuckDB's errors are a damaged file's.
func TestFooterDamaged(t *testing.T) {
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "16MB")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	dir := t.TempDir()
	_, missing := readFooter(ctx, db.DB(), filepath.Join(dir, "none"))
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"none":              {nil, false},
		"missing":           {missing, false},
		"open files":        {&driver.Error{Type: driver.ErrorTypeIO, Msg: `IO Error: Cannot open file "x": Too many open files`}, false},
		"permission":        {&driver.Error{Type: driver.ErrorTypeIO, Msg: `IO Error: Cannot open file "x": Permission denied`}, false},
		"disk":              {&driver.Error{Type: driver.ErrorTypeIO, Msg: `IO Error: Could not read from file "x": Input/output error`}, false},
		"stat, 1.5":         {&driver.Error{Type: driver.ErrorTypeIO, Msg: `IO Error: Failed to get stats for file "x": Input/output error`}, false},
		"memory":            {&driver.Error{Type: driver.ErrorTypeOutOfMemory, Msg: "Out of Memory Error: failed to pin block"}, false},
		"permission, typed": {&driver.Error{Type: driver.ErrorTypePermission, Msg: "Permission Error: x"}, false},
		"malloc":            {&driver.Error{Type: driver.ErrorTypeInvalid, Msg: "Invalid Error: std::bad_alloc"}, false},
		"a name like it":    {&driver.Error{Type: driver.ErrorTypeIO, Msg: `IO Error: bad column "Cannot open file"`}, true},
		"interrupted":       {&driver.Error{Type: driver.ErrorTypeInterrupt, Msg: "INTERRUPT Error: Interrupted!"}, false},
		"instance broken":   {&driver.Error{Type: driver.ErrorTypeFatal, Msg: "FATAL Error: database has been invalidated"}, true},
		"not DuckDB's":      {errors.New("TProtocolException"), false},
		"cut short":         {&driver.Error{Type: driver.ErrorTypeIO, Msg: `IO Error: Could not read enough bytes from file "x"`}, true},
		"Thrift":            {fmt.Errorf("reading: %w", &driver.Error{Type: driver.ErrorTypeInvalid, Msg: "Invalid Error: TProtocolException: Invalid data"}), true},
		"schema":            {&driver.Error{Type: driver.ErrorTypeInvalidInput, Msg: "Invalid Input Error: Malformed Parquet schema"}, true},
	} {
		if got := footerDamaged(ctx, c.err); got != c.want {
			t.Errorf("%s: %v for %v", name, got, c.err)
		}
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if footerDamaged(ended, &driver.Error{Type: driver.ErrorTypeInvalidInput}) {
		t.Error("a verdict after ctx ended")
	}
}

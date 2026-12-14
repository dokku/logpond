package duckdb_test

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// TestParquetFooterBytes checks the footer length helper (#304) on a
// real file and on each malformed tail it must refuse.
func TestParquetFooterBytes(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	good := filepath.Join(dir, "good.parquet")
	db, err := duckdb.Open(ctx, "", "64MB")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, "COPY (SELECT range AS a, 'x' || range AS b FROM range(1000)) TO '"+good+"' (FORMAT parquet)"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	data, err := os.ReadFile(good)
	if err != nil {
		t.Fatal(err)
	}
	n, err := duckdb.ParquetFooterBytes(good)
	if err != nil {
		t.Fatalf("valid file: %v", err)
	}
	if want := int64(binary.LittleEndian.Uint32(data[len(data)-8:])); n != want || n <= 0 || n > int64(len(data))-12 {
		t.Fatalf("valid file: got %d, want %d within %d bytes", n, want, len(data))
	}

	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	withLen := func(l uint32) []byte {
		b := append([]byte("PAR1"), make([]byte, 16)...)
		var ln [4]byte
		binary.LittleEndian.PutUint32(ln[:], l)
		b = append(b, ln[:]...)
		return append(b, "PAR1"...)
	}
	bad := map[string]string{
		"short":     write("short", []byte("PAR1PAR1")),
		"no magic":  write("nomagic", append(data[:len(data)-4:len(data)-4], "XXXX"...)),
		"zero":      write("zero", withLen(0)),
		"past file": write("past", withLen(17)),
	}
	for name, p := range bad {
		if n, err := duckdb.ParquetFooterBytes(p); err == nil {
			t.Errorf("%s: got %d, want an error", name, n)
		}
	}
	// 16 bytes between the magics is the most a footer can take.
	if n, err := duckdb.ParquetFooterBytes(write("fits", withLen(16))); err != nil || n != 16 {
		t.Errorf("largest fitting length: got %d, %v", n, err)
	}
	if _, err := duckdb.ParquetFooterBytes(filepath.Join(dir, "missing")); !os.IsNotExist(err) {
		t.Errorf("missing file: got %v, want a not-exist error", err)
	}
}

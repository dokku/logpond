package segments

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/schema2test"
)

// #143: the schema version of a Parquet comes from its footer's
// column names, read in Go.
func TestParquetSchemaVersion(t *testing.T) {
	ctx := context.Background()
	dataDir, _, err := schema2test.MainFixture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	files := LocalFilesIn(filepath.Join(dataDir, "segments", "sealed"), "202605121100")
	m, err := ReadManifestFile(files.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := ParquetSchemaVersion(files.Parquet); err != nil || v != SchemaVersion1 {
		t.Fatalf("main's file: version %d, %v", v, err)
	}
	cols, err := ParquetColumns(files.Parquet)
	if err != nil || !slices.Contains(cols, "raw") || !slices.Contains(cols, "timestamp") || slices.Contains(cols, "rest") {
		t.Fatalf("main's columns: %v, %v", cols, err)
	}
	if err := CheckManifestSchema(m, files.Parquet); err != nil {
		t.Errorf("version 1 manifest on a version 1 file: %v", err)
	}
	m2 := m
	m2.ManifestVersion, m2.SchemaVersion = ManifestVersion2, SchemaVersion2
	if err := CheckManifestSchema(m2, files.Parquet); err == nil {
		t.Error("version 2 manifest accepted on a version 1 file")
	}

	if _, err := schema2test.Rewrite(ctx, files.Parquet, schema2test.Split); err != nil {
		t.Fatal(err)
	}
	if v, err := ParquetSchemaVersion(files.Parquet); err != nil || v != SchemaVersion2 {
		t.Fatalf("rewritten file: version %d, %v", v, err)
	}
	// body_cuts is a list: its nested elements are not columns.
	cols, err = ParquetColumns(files.Parquet)
	want := []string{"rest", "message_at", "line_bytes", "body_offset", "body_length", "body_cuts", "attributes"}
	for _, c := range want {
		if !slices.Contains(cols, c) {
			t.Errorf("version 2 columns %v lack %s (%v)", cols, c, err)
		}
	}
	if slices.Contains(cols, "raw") || slices.Contains(cols, "list") || slices.Contains(cols, "element") {
		t.Errorf("version 2 columns: %v", cols)
	}
	if err := CheckManifestSchema(m, files.Parquet); err == nil {
		t.Error("version 1 manifest accepted on a version 2 file")
	}
	if err := CheckManifestSchema(m2, files.Parquet); err != nil {
		t.Errorf("version 2 manifest on a version 2 file: %v", err)
	}

	// A file whose footer cannot be read has no version, and is not
	// checked.
	bad := filepath.Join(t.TempDir(), "bad.parquet")
	if err := os.WriteFile(bad, []byte("PAR1not a footerPAR1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ParquetSchemaVersion(bad); err == nil {
		t.Error("a version read from a file with no footer")
	}
	if err := CheckManifestSchema(m2, bad); err != nil {
		t.Errorf("unreadable footer: %v", err)
	}
	if _, err := parquetColumns(nil); err == nil {
		t.Error("columns read from nothing")
	}
	// A footer that names more elements than the bound is refused
	// before anything is read for them.
	many := []byte{0x15, 0x02, 0x19, 0xfc, 0xa1, 0x8d, 0x06}
	many = append(many, make([]byte, parquetSchemaElements+1)...)
	if _, err := parquetColumns(many); err == nil {
		t.Error("columns read from a footer with 100,001 schema elements")
	}
	if _, err := parquetColumns(append([]byte{0x15, 0x02, 0x19, 0x2c}, make([]byte, 2)...)); err != nil {
		t.Errorf("two empty elements: %v", err)
	}
}

// A version 2 Parquet that recovery finds in segments/sealed without a
// catalog row is registered as version 2, so archiving it writes a
// version 2 manifest.
func TestRecover_RegistersSchemaVersion(t *testing.T) {
	ctx := context.Background()
	dataDir, _, err := schema2test.MainFixture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	files := LocalFilesIn(filepath.Join(dataDir, "segments", "sealed"), "202605121100")
	if _, err := schema2test.Rewrite(ctx, files.Parquet, schema2test.Split); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dataDir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	if err := cat.DeleteSegment(ctx, "202605121100"); err != nil {
		t.Fatal(err)
	}
	clock := time.Date(2026, 5, 12, 12, 30, 0, 0, time.UTC)
	mgr, err := New(Options{DataDir: dataDir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, "202605121100")
	if err != nil || seg.State != catalog.StateSealed || seg.Schema() != SchemaVersion2 {
		t.Fatalf("registered row: state %s schema %d, %v", seg.State, seg.Schema(), err)
	}
}

func FuzzParquetColumns(f *testing.F) {
	f.Add([]byte{0x15, 0x02, 0x19, 0x2c, 0x48, 0x04, 'r', 'o', 'o', 't', 0x15, 0x02, 0x00, 0x48, 0x03, 'r', 'a', 'w', 0x00})
	f.Add([]byte{0x19, 0xfc, 0xff, 0xff, 0xff, 0x0f})
	f.Fuzz(func(t *testing.T, buf []byte) {
		_, _ = parquetColumns(buf)
	})
}

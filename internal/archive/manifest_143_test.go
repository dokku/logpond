package archive

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/segments"
)

// #143: the manifest of a version 2 segment is manifest version 2, and
// a version 1 segment's stays version 1. The file here has no footer
// to read, so the version is the catalog row's.
func TestManifestFor_SchemaVersion(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "segment-202605121400.parquet")
	if err := os.WriteFile(path, []byte("PAR1xPAR1"), 0o644); err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	for _, c := range []struct{ schema, wantManifest, wantSchema int }{
		{0, segments.ManifestVersion, segments.SchemaVersion1},
		{1, segments.ManifestVersion, segments.SchemaVersion1},
		{2, segments.ManifestVersion2, segments.SchemaVersion2},
	} {
		r := SegmentRef{ID: "202605121400", TimeStart: ts, TimeEnd: ts, RowCount: 1, ParquetPath: path,
			SourceNames: []string{"default"}, SchemaVersion: c.schema}
		m, err := manifestFor(ctx, r, 9, "abc")
		if err != nil {
			t.Fatal(err)
		}
		if m.ManifestVersion != c.wantManifest || m.Schema() != c.wantSchema {
			t.Errorf("schema %d: manifest_version %d schema_version %d", c.schema, m.ManifestVersion, m.SchemaVersion)
		}
		if err := m.Validate(); err != nil {
			t.Errorf("schema %d: %v", c.schema, err)
		}
	}
}

// A crash between a seal's rename and its catalog write leaves an
// active row beside a placed Parquet. Recovery marks the row sealed
// with the version the file's columns tell, and the manifest an
// archive writes takes its version from the file even when the row
// has none.
func TestManifestFor_ActiveRowBesideVersion2Parquet(t *testing.T) {
	ctx := context.Background()
	dataDir, _, err := schema2test.MainFixture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sealedDir := filepath.Join(dataDir, "segments", "sealed")
	src := segments.LocalFilesIn(sealedDir, "202605121100").Parquet
	placed := segments.LocalFilesIn(sealedDir, "202605121200").Parquet
	buf, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(placed, buf, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := schema2test.Rewrite(ctx, placed, schema2test.Split); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dataDir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	if seg, err := cat.GetSegment(ctx, "202605121200"); err != nil || seg.State != catalog.StateActive {
		t.Fatalf("fixture's open segment: state %s, %v", seg.State, err)
	}
	clock := time.Date(2026, 5, 12, 12, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{DataDir: dataDir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, "202605121200")
	if err != nil || seg.State != catalog.StateSealed || seg.Schema() != segments.SchemaVersion2 {
		t.Fatalf("recovered row: state %s schema %d, %v", seg.State, seg.Schema(), err)
	}
	check := func(label string, seg catalog.Segment, want int) {
		t.Helper()
		m, err := manifestFor(ctx, RefFromSegment(seg, nil), seg.SizeBytes, seg.ParquetSHA256.String)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if m.Schema() != want || m.ManifestVersion != segments.ManifestVersionFor(want) {
			t.Errorf("%s: manifest_version %d schema_version %d, want schema %d", label, m.ManifestVersion, m.SchemaVersion, want)
		}
	}
	check("row at version 2", seg, 2)
	// A row registered before the catalog recorded versions.
	seg.SchemaVersion = sql.NullInt64{}
	check("row with no version", seg, 2)
	// A footer that cannot be read: the row's version stands.
	parquetSchemaOf = func(string) (int, error) { return 0, errors.New("unreadable") }
	t.Cleanup(func() { parquetSchemaOf = segments.ParquetSchemaVersion })
	check("unreadable footer, row with no version", seg, 1)
	seg.SchemaVersion = sql.NullInt64{Int64: 2, Valid: true}
	check("unreadable footer, row at version 2", seg, 2)
}

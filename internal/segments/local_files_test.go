package segments

import (
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
)

func TestLocalFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(p string) {
		t.Helper()
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	exists := func(p string) bool { _, err := os.Stat(p); return err == nil }

	in := LocalFilesIn(dir, "202605121300")
	if in.Parquet != filepath.Join(dir, "segment-202605121300.parquet") || in.Manifest != filepath.Join(dir, "segment-202605121300.manifest.json") {
		t.Fatalf("LocalFilesIn: %+v", in)
	}
	if got := LocalFilesBeside(in.Parquet, "202605121300"); got != in {
		t.Errorf("LocalFilesBeside: %+v", got)
	}
	if got := LocalFilesBeside("", "x"); got != (LocalFiles{}) || len(got.Paths()) != 0 || got.Remove() != nil {
		t.Errorf("empty set: %+v", got)
	}

	// Only a rehydrated row keeps a manifest beside its Parquet.
	row := catalog.Segment{ID: "202605121300", State: catalog.StateSealed, LocalPath: sql.NullString{String: in.Parquet, Valid: true}}
	if got := LocalFilesOf(row); got != (LocalFiles{Parquet: in.Parquet}) {
		t.Errorf("sealed row: %+v", got)
	}
	row.State = catalog.StateRehydrated
	if got := LocalFilesOf(row); got != in {
		t.Errorf("rehydrated row: %+v", got)
	}
	row.LocalPath = sql.NullString{}
	if got := LocalFilesOf(row); got != (LocalFiles{}) {
		t.Errorf("row without a local path: %+v", got)
	}

	// Paths are in removal order; a missing file is not a failure.
	if !reflect.DeepEqual(in.Paths(), []string{in.Parquet, in.Manifest}) {
		t.Errorf("Paths: %v", in.Paths())
	}
	write(in.Parquet)
	if err := in.Remove(); err != nil || exists(in.Parquet) {
		t.Errorf("Remove with no manifest: %v", err)
	}
	write(in.Parquet)
	write(in.Manifest)
	if err := in.Remove(); err != nil || exists(in.Parquet) || exists(in.Manifest) {
		t.Errorf("Remove: %v", err)
	}

	// MoveTo places both files, and takes back the Parquet when the
	// manifest cannot be placed.
	stage := LocalFiles{Parquet: filepath.Join(dir, "p.tmp"), Manifest: filepath.Join(dir, "m.tmp")}
	write(stage.Parquet)
	write(stage.Manifest)
	if err := stage.MoveTo(in); err != nil || !exists(in.Parquet) || !exists(in.Manifest) || exists(stage.Parquet) {
		t.Fatalf("MoveTo: %v", err)
	}
	var failed []string
	in.RemoveAll(func(p string, err error) { failed = append(failed, p) })
	if len(failed) != 0 || exists(in.Parquet) || exists(in.Manifest) {
		t.Errorf("RemoveAll: %v", failed)
	}
	write(stage.Parquet)
	if err := stage.MoveTo(in); err == nil {
		t.Fatal("MoveTo with no manifest to move: no error")
	}
	if exists(in.Parquet) {
		t.Error("the Parquet stayed after the manifest failed to move")
	}
}

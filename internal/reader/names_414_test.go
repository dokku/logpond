package reader_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/segments"
)

func manifest414(t *testing.T, dir, parquet string) string {
	t.Helper()
	at := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	b, err := json.Marshal(segments.Manifest{ManifestVersion: 1, SchemaVersion: 1, SegmentID: "a", TimeStart: at, TimeEnd: at.Add(time.Hour),
		ParquetFilename: parquet, ParquetSHA256: "x"})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "x.manifest.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// #414: a manifest names a file in its own folder. The names that lead
// out of it on any OS are refused, though the file they name is there.
func TestRead414_ManifestNamesItsNeighbour(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "in")
	write426(t, filepath.Join(root, "out.parquet"), "out", 1, "")
	write426(t, filepath.Join(dir, "sub", "in.parquet"), "sub", 1, "")
	for _, name := range []string{
		"../out.parquet", "sub/in.parquet", "./in.parquet", filepath.Join(root, "out.parquet"), "sub/", ".", "..",
		`..\out.parquet`, `sub\in.parquet`, `\out.parquet`, `C:\out.parquet`, "C:out.parquet", "z:", `\\host\share\out.parquet`,
		"in.parquet\x00", strings.Repeat("é", 128),
	} {
		_, err := reader.Open(context.Background(), reader.Options{Paths: []string{manifest414(t, dir, name)}})
		if !reader.IsInputError(err) || !strings.Contains(err.Error(), "is not a plain file name") ||
			!strings.HasPrefix(err.Error(), filepath.Join(dir, "x.manifest.json")+": ") {
			t.Errorf("%q: %v", name, err)
		}
	}
	for i, name := range []string{"segment-202605121000.parquet", "..a..parquet", "a b.parquet", "segment-2026-05-12T10:00.parquet", "é.parquet", "[a].parquet"} {
		path := filepath.Join(dir, name)
		id := "n" + string(rune('a'+i))
		write426(t, path, id, 1, "")
		if got := read426(t, false, 0, manifest414(t, dir, name)); len(got) != 4 || !strings.HasPrefix(got[0], path+" api web-1 "+id) {
			t.Errorf("%q: %q", name, got)
		}
	}
}

package segments

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dokku/logpond/internal/catalog"
)

// LocalFiles names the files one segment has on local disk (#143): its
// Parquet and, for a rehydrated or imported segment, the manifest
// beside it. Every place that removes or places a segment's local copy
// goes through it, so a file added to the set is handled by all of
// them. An empty path is a file the segment does not have.
type LocalFiles struct {
	Parquet  string
	Manifest string
}

// LocalFilesIn is segment id's file set under its canonical names in
// dir, the layout of the rehydrated directory.
func LocalFilesIn(dir, id string) LocalFiles {
	return LocalFiles{
		Parquet:  filepath.Join(dir, ParquetFilename(id)),
		Manifest: filepath.Join(dir, ManifestFilename(id)),
	}
}

// LocalFilesBeside is segment id's file set when its Parquet is at
// parquetPath: the manifest is beside it under its canonical name. An
// empty parquetPath gives an empty set.
func LocalFilesBeside(parquetPath, id string) LocalFiles {
	if parquetPath == "" {
		return LocalFiles{}
	}
	return LocalFiles{
		Parquet:  parquetPath,
		Manifest: filepath.Join(filepath.Dir(parquetPath), ManifestFilename(id)),
	}
}

// LocalFilesOf is the file set of a catalog row's local copy. Only a
// rehydrated row (a rehydrate or an import) keeps a manifest beside
// its Parquet; a sealed segment's manifest is written at archive time
// into a scratch folder. A row with no local path has an empty set.
func LocalFilesOf(seg catalog.Segment) LocalFiles {
	if !seg.LocalPath.Valid || seg.LocalPath.String == "" {
		return LocalFiles{}
	}
	if seg.State != catalog.StateRehydrated {
		return LocalFiles{Parquet: seg.LocalPath.String}
	}
	return LocalFilesBeside(seg.LocalPath.String, seg.ID)
}

// Paths lists the set's files in the order they are removed: the
// Parquet first, so a removal that stops part way leaves no Parquet
// without its other files being looked for by the next pass.
func (f LocalFiles) Paths() []string {
	var out []string
	for _, p := range []string{f.Parquet, f.Manifest} {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Remove deletes the set's files in Paths' order and stops at the
// first failure. A file that is already gone is not a failure.
func (f LocalFiles) Remove() error {
	for _, p := range f.Paths() {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("removing %s: %w", p, err)
		}
	}
	return nil
}

// RemoveAll deletes every file of the set, going on past a failure,
// and hands each failure to report (which may be nil). Cleanups that
// have an earlier error to return use it.
func (f LocalFiles) RemoveAll(report func(path string, err error)) {
	for _, p := range f.Paths() {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) && report != nil {
			report(p, err)
		}
	}
}

// MoveTo renames each of the set's files to its place in dst, the
// Parquet first. When a rename fails the files already placed are
// removed and the error returned; the files not yet moved stay where
// they were. A file dst names that f does not have is left alone.
func (f LocalFiles) MoveTo(dst LocalFiles) error {
	pairs := [][2]string{{f.Parquet, dst.Parquet}, {f.Manifest, dst.Manifest}}
	var placed []string
	for _, p := range pairs {
		if p[0] == "" || p[1] == "" {
			continue
		}
		if err := os.Rename(p[0], p[1]); err != nil {
			for _, done := range placed {
				_ = os.Remove(done)
			}
			return err
		}
		placed = append(placed, p[1])
	}
	return nil
}

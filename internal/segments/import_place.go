package segments

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segmentlock"
)

// Placing an import (#411). Every import route stages, hashes and checks
// its files on its own, as long as that takes, and then calls
// PlaceImport, which gives the files their names in rehydrated/ and
// registers the row. That last part runs one at a time for one id.

// ErrImportConflict is an import refused because its id, or the name of
// its files, is taken. Its text says by what.
var ErrImportConflict = errors.New("import conflict")

// ErrImportExists is the ErrImportConflict of an id that is in the
// catalog already.
var ErrImportExists = errors.New("the segment is already in the catalog")

// ErrImportRetry is an import that says nothing against its files: the
// segment is busy, or the catalog could not tell what became of the row.
// The same import can be tried again later.
var ErrImportRetry = errors.New("the import was not made and can be tried again")

// ImportRetryMessage is what the caller is told of an ErrImportRetry,
// whose own text can hold a database error (#416). The files may still be
// registered, so it doesn't say the import was not made.
const ImportRetryMessage = "the import did not finish; if the segment is not in the segment list, import it again; the server log has the details"

// importError is an error with its own text that matches kinds.
type importError struct {
	msg   string
	kinds []error
}

func (e *importError) Error() string   { return e.msg }
func (e *importError) Unwrap() []error { return e.kinds }

func importExists(id string) error {
	return &importError{msg: fmt.Sprintf("segment %s already exists in catalog", id), kinds: []error{ErrImportConflict, ErrImportExists}}
}

func importConflict(format string, args ...any) error {
	return &importError{msg: fmt.Sprintf(format, args...), kinds: []error{ErrImportConflict}}
}

// ImportBusy is the ErrImportRetry of a segment something else holds.
func ImportBusy(id string) error {
	return &importError{msg: fmt.Sprintf("segment %s is busy", id), kinds: []error{ErrImportRetry}}
}

// placeCatalog is what PlaceImport uses of the catalog.
type placeCatalog interface {
	importCatalog
	SegmentsNamed(ctx context.Context, id, file string) ([]catalog.Segment, error)
}

// ImportPlacement is a staged and checked import.
type ImportPlacement struct {
	// Dir is the rehydrated folder; the staging folder is inside it, so
	// a rename can place the files.
	Dir    string
	Staged LocalFiles
	// Segment is the row to insert; PlaceImport sets its LocalPath.
	Segment catalog.ImportedSegment
	// NoWait answers ImportBusy when something holds the id, rather than
	// wait for it.
	NoWait bool
}

// PlaceImport moves p's files to their names in p.Dir and inserts the
// row. It never replaces a file, save an identical one that no row
// names, which an import that stopped before its insert leaves behind.
//
// It holds the id's locks (lockImport) while it does, so of several
// imports of one id one is placed, and the others find its row and never
// get near its files. The holder makes two renames, an insert and a few
// reads of the catalog, and only for a leftover file reads a Parquet, so
// the others wait briefly. Imports of other ids do not wait.
func PlaceImport(ctx context.Context, cat placeCatalog, p ImportPlacement) error {
	id := p.Segment.ID
	// On disk before the row names them, and before the lock: a power
	// loss must not leave a row, or a leftover, with half a file.
	for _, path := range p.Staged.Paths() {
		if err := syncFile(path); err != nil {
			return fmt.Errorf("syncing the staged import: %w", err)
		}
	}
	unlock, err := lockImport(ctx, id, p.NoWait)
	if err != nil {
		return err
	}
	defer unlock()
	final := LocalFilesIn(p.Dir, id)
	if err := checkNameFree(ctx, cat, id, final.Parquet, foldsCase(p.Staged.Parquet)); err != nil {
		return err
	}
	if err := checkLeftover(ctx, final, id, p.Segment.ParquetSHA256); err != nil {
		return err
	}
	if err := p.Staged.MoveTo(final); err != nil {
		return err
	}
	if err := fsyncDir(p.Dir); err != nil {
		final.RemoveAll(nil)
		return err
	}
	p.Segment.LocalPath = final.Parquet
	return RegisterImport(ctx, cat, p.Segment, final.Manifest)
}

// lockImport takes the two locks an import of id is placed under. The
// first is for the name of its files with the case of its letters aside,
// since a disk may ignore it; only imports take it. The second is the
// segment's own, which eviction, retention and rehydrates hold.
func lockImport(ctx context.Context, id string, noWait bool) (unlock func(), err error) {
	// No new id holds a NUL, so the name is not another segment's.
	name := "import\x00" + strings.ToLower(id)
	var unlocks []func()
	release := func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}
	for _, key := range []string{name, id} {
		var u func()
		if noWait {
			ok := false
			if u, ok = segmentlock.TryLock(key); !ok {
				release()
				return nil, ImportBusy(id)
			}
		} else if u, err = segmentlock.Lock(ctx, key); err != nil {
			release()
			return nil, err
		}
		unlocks = append(unlocks, u)
	}
	return release, nil
}

// checkNameFree refuses an import whose id has a row, whatever its
// state, and one whose Parquet, at path, would be another segment's
// file: that of a row that names the file at path, or, where the disk
// ignores case, of a row whose id differs only in that, whether its file
// is there now or not.
func checkNameFree(ctx context.Context, cat placeCatalog, id, path string, folds bool) error {
	rows, err := cat.SegmentsNamed(ctx, id, filepath.Base(path))
	if err != nil {
		return fmt.Errorf("%w: %w", ErrImportRetry, err)
	}
	at, statErr := os.Stat(path)
	for _, row := range rows {
		if row.ID == id {
			return importExists(id)
		}
		if folds && strings.EqualFold(row.ID, id) {
			return importConflict("segment %s already exists in catalog, and this disk does not tell its files from those of %s, whose id differs only in upper and lower case; import it under another segment_id", quoteID(row.ID), id)
		}
		if statErr != nil || !row.LocalPath.Valid {
			continue
		}
		if st, err := os.Stat(row.LocalPath.String); err == nil && os.SameFile(at, st) {
			return importConflict("the file for segment %s already exists: it belongs to segment %s; import it under another segment_id", id, quoteID(row.ID))
		}
	}
	return nil
}

// checkLeftover looks at what is at id's file names when no row names
// them. An import that stopped after it placed its files and before its
// insert leaves them there, complete, so a Parquet with the hash of the
// one being imported may be replaced by it: nothing is lost. A Parquet
// with any other content is not ours to judge, and refuses the import.
// A manifest on its own may be replaced when it describes this id.
func checkLeftover(ctx context.Context, final LocalFiles, id, sha string) error {
	refuse := func(path, why string) error {
		return importConflict("%s already exists in rehydrated/ and %s, though it belongs to no segment: move it away, then import again", filepath.Base(path), why)
	}
	parquet, err := lstatOrNil(final.Parquet)
	if err != nil {
		return err
	}
	if parquet != nil {
		if !parquet.Mode().IsRegular() {
			return refuse(final.Parquet, "is not a regular file")
		}
		sum, err := hashFile(ctx, final.Parquet)
		if err != nil {
			return err
		}
		if !strings.EqualFold(sum, sha) {
			return refuse(final.Parquet, "holds something else than this import")
		}
	}
	manifest, err := lstatOrNil(final.Manifest)
	if err != nil || manifest == nil {
		return err
	}
	if !manifest.Mode().IsRegular() {
		return refuse(final.Manifest, "is not a regular file")
	}
	if parquet == nil {
		if m, err := ReadManifestFile(final.Manifest); err != nil || !strings.EqualFold(m.SegmentID, id) {
			return refuse(final.Manifest, "is not this segment's manifest")
		}
	}
	return nil
}

// lstatOrNil is path's Lstat, or nil when nothing is there.
func lstatOrNil(path string) (fs.FileInfo, error) {
	st, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return st, err
}

// foldsCase reports whether the folder of path, an existing file with a
// lowercase name, ignores the case of names.
func foldsCase(path string) bool {
	a, err := os.Lstat(path)
	if err != nil {
		return false
	}
	b, err := os.Lstat(filepath.Join(filepath.Dir(path), strings.ToUpper(filepath.Base(path))))
	return err == nil && os.SameFile(a, b)
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// hashFile is the hex SHA-256 of the file at path; it stops when ctx
// ends.
func hashFile(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, err := f.Read(buf)
		h.Write(buf[:n])
		if errors.Is(err, io.EOF) {
			return hex.EncodeToString(h.Sum(nil)), nil
		}
		if err != nil {
			return "", err
		}
	}
}

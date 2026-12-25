package segments

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// registerTimeout bounds RegisterImport's insert and the read back
// together, which a cancelled request or a shutdown no longer stops.
// The insert gets insertTimeout of it, so there is time left to read
// what became of it (#411).
var (
	registerTimeout = 30 * time.Second
	insertTimeout   = 20 * time.Second
)

// importCatalog is what RegisterImport uses of the catalog.
type importCatalog interface {
	InsertImportedSegment(ctx context.Context, s catalog.ImportedSegment) error
	GetSegment(ctx context.Context, id string) (catalog.Segment, error)
}

// RegisterImport inserts s, whose files are already at s.LocalPath and
// manifestPath, and removes them when it is not registered (#410). An
// insert that is cancelled can commit and still return an error, and
// removing the files would then leave a row with none. So the insert
// ignores ctx once it has started, and after an error the row is read
// back: the files stay when a row names them. When the catalog cannot
// tell either, they stay for now, the error matches ErrImportRetry, and
// settleImport removes them once the catalog answers that there is no
// row (#411).
//
// PlaceImport calls it with the id's locks held.
func RegisterImport(ctx context.Context, cat importCatalog, s catalog.ImportedSegment, manifestPath string) error {
	files := LocalFiles{Parquet: s.LocalPath, Manifest: manifestPath}
	err := ctx.Err()
	if err == nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), registerTimeout)
		defer cancel()
		ictx, icancel := context.WithTimeout(ctx, insertTimeout)
		err = cat.InsertImportedSegment(ictx, s)
		icancel()
		if err == nil {
			return nil
		}
		row, rerr := cat.GetSegment(ctx, s.ID)
		switch {
		case rerr == nil && sameImport(row, s):
			return nil
		case rerr == nil && row.LocalPath.String == s.LocalPath:
			return err
		case rerr == nil:
			// Something that is no import took the id, as a late seal can.
			err = importExists(s.ID)
		case !errors.Is(rerr, sql.ErrNoRows):
			go settleImport(cat, s.ID, files, statAll(files), registerTimeout, settleWait, settleWaitMax)
			return &importError{
				msg:   fmt.Sprintf("the catalog did not say whether segment %s was imported (%v; reading it back: %v); if it was not, its files in rehydrated/ are removed once the catalog answers, and it can be imported again", s.ID, err, rerr),
				kinds: []error{ErrImportRetry, err, rerr},
			}
		}
	}
	files.RemoveAll(nil)
	return err
}

// settleWait is how long settleImport waits before its first try, and
// settleWaitMax before any.
var (
	settleWait    = 5 * time.Second
	settleWaitMax = time.Minute
)

// settleImport finishes an import whose row could neither be inserted
// nor read: once the catalog answers, files, which were placed when they
// had the Stat in placed, are removed unless a row names them. A later
// import of the same id may have replaced them or taken them over; it
// holds the same locks. It ends when the catalog is closed: what is left
// then is what a stop between the rename and the insert leaves. limit
// bounds a try, and wait, doubled up to most, comes before each.
func settleImport(cat importCatalog, id string, files LocalFiles, placed map[string]os.FileInfo, limit, wait, most time.Duration) {
	try := func() (done bool) {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		unlock, err := lockImport(ctx, id, false)
		if err != nil {
			return false
		}
		defer unlock()
		row, err := cat.GetSegment(ctx, id)
		switch {
		case err == nil && row.LocalPath.String == files.Parquet:
			return true
		case err != nil && !errors.Is(err, sql.ErrNoRows):
			return strings.Contains(err.Error(), "database is closed")
		}
		for path, was := range placed {
			if now, err := os.Lstat(path); err == nil && os.SameFile(was, now) {
				_ = os.Remove(path)
			}
		}
		return true
	}
	for ; ; wait = min(2*wait, most) {
		time.Sleep(wait)
		if try() {
			return
		}
	}
}

// statAll is the Lstat of each of f's files that is there.
func statAll(f LocalFiles) map[string]os.FileInfo {
	out := map[string]os.FileInfo{}
	for _, p := range f.Paths() {
		if st, err := os.Lstat(p); err == nil {
			out[p] = st
		}
	}
	return out
}

// sameImport reports whether row is the one s was inserted as.
func sameImport(row catalog.Segment, s catalog.ImportedSegment) bool {
	evict := !row.EvictAfter.Valid && s.EvictAfter == nil ||
		row.EvictAfter.Valid && s.EvictAfter != nil && row.EvictAfter.Time.Equal(*s.EvictAfter)
	return evict && row.State == catalog.StateRehydrated && row.LocalPath.String == s.LocalPath &&
		strings.EqualFold(row.ParquetSHA256.String, s.ParquetSHA256)
}

// WithFileSize returns m with both sizes set to size, the length of the
// Parquet it describes (#410). max_size adds up the sizes in the
// catalog, so a manifest must not choose them. Logpond writes the file's
// length in both, but a manifest written by hand may give size_bytes as
// the uncompressed size, so a difference is logged and not refused.
func (m Manifest) WithFileSize(size int64, logger interface{ Warn(string, ...any) }) Manifest {
	differs := func(n int64) bool { return n != 0 && n != size } // 0: not given
	if (differs(m.SizeBytes) || differs(m.SizeCompressed)) && logger != nil {
		logger.Warn("the manifest's sizes are not its Parquet file's; using the file's",
			"segment_id", m.SegmentID, "size_bytes", m.SizeBytes, "size_compressed", m.SizeCompressed, "file_bytes", size)
	}
	m.SizeBytes, m.SizeCompressed = size, size
	return m
}

// FileSize returns the length of the file at path.
func FileSize(path string) (int64, error) {
	st, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

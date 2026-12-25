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
const registerTimeout = 30 * time.Second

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
// back: the files stay when a row names them, or when the catalog cannot
// tell.
func RegisterImport(ctx context.Context, cat importCatalog, s catalog.ImportedSegment, manifestPath string) error {
	err := ctx.Err()
	if err == nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), registerTimeout)
		defer cancel()
		err = cat.InsertImportedSegment(ctx, s)
		if err == nil {
			return nil
		}
		row, rerr := cat.GetSegment(ctx, s.ID)
		switch {
		case rerr == nil && sameImport(row, s):
			return nil
		case rerr == nil && row.LocalPath.String == s.LocalPath:
			return err
		case rerr != nil && !errors.Is(rerr, sql.ErrNoRows):
			return fmt.Errorf("%w; the files are kept in rehydrated/, since reading the segment back failed too: %w", err, rerr)
		}
	}
	_ = os.Remove(s.LocalPath)
	_ = os.Remove(manifestPath)
	return err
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

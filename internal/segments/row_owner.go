package segments

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Whose row it is (#418).
//
// An import brings its own segment id, so a row with the id of a file
// this server holds does not show that the file was sealed. sealed_at
// does: every seal and every registration of a Parquet from
// segments/sealed/ sets it, and an import never does, whatever its
// manifest says and whatever state its row moves to later. An import
// sets rehydrated_at instead, which a row this server opened and never
// sealed does not have.

// sealedHere reports whether this server sealed row's segment.
func sealedHere(row catalog.Segment) bool { return row.SealedAt.Valid }

// importedRow reports whether row is an import's: it was never sealed
// here, yet it has been rehydrated. An active row is an open segment's:
// an earlier version could turn an import's lost row active for one.
func importedRow(row catalog.Segment) bool {
	return row.State != catalog.StateActive && !row.SealedAt.Valid && row.RehydratedAt.Valid
}

// errIDTaken is a segment id whose catalog row is not one an open
// segment can have: an import took the id first, or the segment is
// sealed. The caller goes on under another id.
var errIDTaken = errors.New("the segment id already has a catalog row that is not active")

func anyExists(paths []string) bool {
	for _, p := range paths {
		if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
			return true
		}
	}
	return false
}

// idTaken cleans up after id could not be opened because its row is not
// this segment's. Files this open created hold nothing and go. Files
// that were there before are kept and queued for a late seal, which
// gives them a free id. m.openMu is held and the connection closed.
func (m *Manager) idTaken(id, path string, existed bool) {
	m.logger.Warn("a segment id already has a catalog row that is not this server's open segment, as after an import with the same id; using another id",
		"id", id, "files_kept", existed)
	if !existed {
		for _, p := range duckdb.FilePaths(path) {
			_ = os.Remove(p)
		}
		_ = os.RemoveAll(duckdb.SpillDir(path))
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.openPending, id)
	delete(m.unopened, id)
	m.enqueueLocked(leftoverJob{kind: jobLateSeal, id: id})
}

// sealedFile reports whether the reserved late file of job j is already
// sealed: its id's row is this server's seal, with as many events as the
// file holds. It is what lets a restart remove the file after a crash
// between the seal and the removal, and nothing less does (#418).
func (m *Manager) sealedFile(ctx context.Context, j leftoverJob, row catalog.Segment) (bool, error) {
	if !sealedHere(row) {
		return false, nil
	}
	release, err := m.admitWALs(j.path)
	if err != nil {
		return false, err
	}
	defer release()
	o := m.privateOptions(j.lid+".count", 0)
	defer func() { _ = os.RemoveAll(o.TempDir) }()
	n, err := duckdb.CountFilesRaised(ctx, []string{j.path}, o, m.raiseReplay(j.id))
	if err != nil {
		if fileDamaged(ctx, err) {
			err = fmt.Errorf("%w: %w", errUnreadableLateFile, err)
		}
		return false, fmt.Errorf("counting %s before removing it: %w", j.path, err)
	}
	return n[0] == row.RowCount, nil
}

// errUnreadableLateFile is a reserved late file whose id this server has
// sealed and whose events cannot be counted because it is damaged.
var errUnreadableLateFile = errors.New("the reserved late file cannot be read")

// fileDamaged reports whether err, from duckdb.CountFiles, shows that
// the file is damaged: it is not a DuckDB database, it is cut short, a
// block's checksum is wrong, or it has no events table. DuckDB tells
// these from a permission, a lock or a limit on open files only by the
// message. Any other error can pass and is retried, and so is one that
// comes once ctx has ended, since Close may no longer wait for the job
// (#144).
func fileDamaged(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	for _, s := range []string{
		"it is not a valid DuckDB database file",
		"Corrupt database file",
		"Could not read enough bytes from file",
		"Table with name events does not exist",
	} {
		if strings.Contains(err.Error(), s) {
			return true
		}
	}
	return false
}

// orphanReserved moves the reserved late file of job j, which cannot be
// read, and a WAL next to it to orphans/. Its id is sealed here, so its
// events are most likely in that segment, but only the count could show
// it (#418).
func (m *Manager) orphanReserved(j leftoverJob, cause error) error {
	paths := []string{j.path, j.path + ".wal"}
	suffix := m.orphanSuffix(paths)
	dest := func(p string) string { return filepath.Join(m.orphansDir, filepath.Base(p)+suffix) }
	for _, p := range paths {
		if err := os.Rename(p, dest(p)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("moving the unreadable late file %s to orphans/: %w", p, err)
		}
	}
	_ = fsyncDir(m.activeDir)
	m.logger.Error("recovery: a reserved late file cannot be read, so it cannot be compared with the sealed segment that has its id; moved it to orphans/",
		"id", j.id, "late_id", j.lid, "path", j.path, "orphan", dest(j.path), "err", cause)
	return nil
}

// logImportedParquet logs that the Parquet at path, in segments/sealed/,
// has the id of an import's row, so it cannot be registered and no
// search finds its events (#418). An earlier version could leave one. A
// job queued for the window can hold the same events, also under an id
// the Parquet's source got since, and seals them, so the advice to
// rename the Parquet is left out then.
func (m *Manager) logImportedParquet(id, path string) {
	m.mu.Lock()
	window := fileWindow(id)
	queued := m.running != nil && m.running.window == window
	for _, j := range m.queue {
		queued = queued || j.window == window
	}
	m.mu.Unlock()
	if queued {
		m.logger.Error("recovery: a sealed Parquet has the id of an imported segment, so it is kept but not searchable. Leftover files of the same window are about to be sealed and can hold the same events; do not rename the Parquet before comparing the two",
			"id", id, "path", path)
		return
	}
	m.logger.Error("recovery: a sealed Parquet has the id of an imported segment, so it is kept but not searchable. If no other segment holds its events, rename it to segment-<window>-late-<n>.parquet with an <n> that is not in use and restart Logpond",
		"id", id, "path", path, "window", window)
}

// renumberReserved gives the reserved late file of job j, whose id's row
// is not its seal, a new late id and queues its seal under it (#418).
func (m *Manager) renumberReserved(ctx context.Context, j leftoverJob) error {
	m.logger.Warn("a reserved late file's id already has a catalog row that is not its seal, as after an import with the same id; sealing it under a new id",
		"id", j.id, "late_id", j.lid, "path", j.path)
	return m.reserveOne(ctx, j.window, j.path, j.queuedAt)
}

// takenLateInsert handles a failed insert of late id lid's row for the
// Parquet with hash sum that the seal placed at path. It returns nil
// when the row is that seal's after all, and errIDTaken when an import
// has the id; the Parquet is then taken back, as when there is no row.
// When the row cannot be read the Parquet stays, and the next start
// registers it as an unknown sealed one.
func (m *Manager) takenLateInsert(ctx context.Context, lid, path, sum string, placed os.FileInfo, cause error) error {
	row, err := m.catalog.GetSegment(ctx, lid)
	switch {
	case err == nil && sealedHere(row) && row.ParquetSHA256.String == sum:
		return nil
	case err == nil:
		cause = fmt.Errorf("%w: %w", errIDTaken, cause)
	case !errors.Is(err, sql.ErrNoRows):
		return cause
	}
	if st, serr := os.Lstat(path); serr == nil && os.SameFile(placed, st) {
		_ = os.Remove(path)
		_ = fsyncDir(filepath.Dir(path))
	}
	return cause
}

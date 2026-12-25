package segments

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Late seals of a leftover second file (#204).
//
// An active segment is two database files, <id>.duckdb (A) and
// <id>.duckdb.b (B). An older Logpond knows only A: it seals the window
// from A and removes A, leaving B and its rows behind. Recovery seals
// such a B into its own Parquet, segment-<id>-late-<n>.parquet, with its
// own catalog row, every row marked late for the window
// (logpond_late, logpond_intended_segment). The window's own row is not
// touched.
//
// The steps survive a crash at any point: B's WAL is folded into B
// first (duckdb.FoldWAL), then the single file is renamed to
// <id>-late-<n>.duckdb.b, which reserves n; a reserved file is exported,
// registered and removed. Recovery finishes whatever it finds reserved.

// lateMarker separates a window id from a late seal's number.
const lateMarker = "-late-"

// lateID is the id of window id's n-th late seal.
func lateID(id string, n int) string { return id + lateMarker + strconv.Itoa(n) }

// ParseLateID splits a late seal's id into its window id and number.
func ParseLateID(id string) (window string, n int, ok bool) {
	i := strings.LastIndex(id, lateMarker)
	if i < 0 {
		return "", 0, false
	}
	window = id[:i]
	n, err := strconv.Atoi(id[i+len(lateMarker):])
	if err != nil || n < 1 || strconv.Itoa(n) != id[i+len(lateMarker):] {
		return "", 0, false
	}
	if _, err := ParseSegmentID(window); err != nil {
		return "", 0, false
	}
	return window, n, true
}

// ParseSealedID parses a sealed segment's id, a window id or a late
// seal's, back into the start of its window.
func ParseSealedID(id string) (time.Time, error) {
	if window, _, ok := ParseLateID(id); ok {
		id = window
	}
	return ParseSegmentID(id)
}

func isSegmentID(id string) bool {
	_, err := ParseSegmentID(id)
	return err == nil
}

func isSealedID(id string) bool {
	_, err := ParseSealedID(id)
	return err == nil
}

// isFileID reports whether id names an active segment's files: a window
// id, or a late id (#229).
func isFileID(id string) bool { return isSegmentID(id) || isLateID(id) }

func isLateID(id string) bool {
	_, _, ok := ParseLateID(id)
	return ok
}

// pendingLateFiles maps the late id of each reserved file in the active
// folder to its path.
func (m *Manager) pendingLateFiles() (map[string]string, error) {
	return scanIDs(m.activeDir, ".duckdb.b", "", isLateID)
}

// renameStrayLate handles a WAL that sits under B's old name next to a
// reserved late file, which the reserve order never leaves (it folds
// the WAL first) but a fault or a hand-made change could. The reserved
// file is renamed back so the WAL replays into it, and the late seal
// starts over; with several reserved files for the window, the one with
// the highest number, the most recent reservation, is renamed back. A
// reserved file whose late id already has its catalog row or Parquet is
// sealed, and renaming it back would seal its rows twice, so it is
// never picked; when every one is sealed, the files are left as they
// are and logged.
func (m *Manager) renameStrayLate(pending, activeB, known, sealed map[string]string) error {
	byWindow := map[string][]string{}
	for lid := range pending {
		window, _, _ := ParseLateID(lid)
		byWindow[window] = append(byWindow[window], lid)
	}
	for window, lids := range byWindow {
		bPath := filepath.Join(m.activeDir, window+".duckdb.b")
		if _, err := os.Stat(bPath + ".wal"); err != nil {
			continue
		}
		if _, err := os.Stat(bPath); err == nil {
			continue
		}
		var open []string
		for _, lid := range lids {
			_, inCatalog := known[lid]
			_, isSealed := sealed[lid]
			if !inCatalog && !isSealed {
				open = append(open, lid)
			}
		}
		if len(open) == 0 {
			m.logger.Warn("recovery: a WAL was left next to reserved late files that are all sealed already; leaving it",
				"id", window, "wal", bPath+".wal", "reserved", lids)
			continue
		}
		sort.Slice(open, func(i, j int) bool {
			_, a, _ := ParseLateID(open[i])
			_, b, _ := ParseLateID(open[j])
			return a < b
		})
		last := open[len(open)-1]
		m.logger.Warn("recovery: a WAL was left next to reserved late files; renaming the newest back to replay it",
			"id", window, "wal", bPath+".wal", "reserved", lids, "renamed", last)
		if err := os.Rename(pending[last], bPath); err != nil {
			return fmt.Errorf("renaming %s back to %s: %w", pending[last], bPath, err)
		}
		if err := fsyncDir(m.activeDir); err != nil {
			return err
		}
		delete(pending, last)
		activeB[window] = bPath
	}
	return nil
}

// bIsLeftover reports whether a B file with no A belongs to a window
// that is no longer open, and so is sealed late rather than reopened:
// the window has a sealed Parquet here, a catalog row in any state but
// active (sealed, archived, rehydrated, lost), or no row and an end
// before the current window's start less the seal grace.
func (m *Manager) bIsLeftover(id string, known, sealed map[string]string) bool {
	if _, ok := sealed[id]; ok {
		return true
	}
	if state, ok := known[id]; ok {
		return state != catalog.StateActive
	}
	start, err := ParseSealedID(id)
	if err != nil {
		return false
	}
	cutoff := WindowStart(m.now(), m.window).Add(-m.sealGrace)
	return start.Add(m.window).Before(cutoff)
}

// windowClosed reports whether window id has ended. Flush opens only
// the current window, so only an open window's files can be raced.
func (m *Manager) windowClosed(id string) bool {
	start, err := ParseSealedID(id)
	if err != nil {
		return true
	}
	return !start.Add(m.window).After(m.now())
}

// markSealedFromDisk marks an active catalog row sealed from the Parquet
// file at path.
func (m *Manager) markSealedFromDisk(ctx context.Context, id, path string) error {
	rows, lo, hi, sources, err := m.inspectParquet(ctx, path)
	if err != nil {
		return err
	}
	sum, sz, err := hashAndSize(path)
	if err != nil {
		return err
	}
	sourcesJSON, err := json.Marshal(sources)
	if err != nil {
		return err
	}
	start, err := ParseSealedID(id)
	if err != nil {
		return err
	}
	if lo.IsZero() {
		lo = start
	}
	if hi.IsZero() {
		hi = start.Add(m.window)
	}
	return m.catalog.MarkSegmentSealed(ctx, id, catalog.SealedSegmentUpdate{
		RowCount:       rows,
		SizeBytes:      sz,
		SizeCompressed: sz,
		LocalPath:      path,
		ParquetSHA256:  sum,
		SourceNames:    string(sourcesJSON),
		TimeStart:      lo,
		TimeEnd:        hi,
		SchemaVersion:  m.schemaOnDisk(id, path),
	})
}

// reserveLateFile folds the leftover file at path, an A or B of window
// id or of one of its late ids, and renames it to a late id of the
// window, the lowest number nothing uses yet (lateIDFree): no catalog
// row, Parquet, file or segment the manager holds, a live late segment
// included (#229). It returns the late id. The number is picked and the
// file renamed under lateMu, from a catalog read taken under it, so a
// late segment opened meanwhile never gets the same number. The reserved
// name ends in .duckdb.b whichever file it was; the suffix is only a
// name. The fold runs in a private instance that spills to
// segments/tmp/<id>.fold.spill (#144).
func (m *Manager) reserveLateFile(ctx context.Context, id, path string) (string, error) {
	o := m.privateOptions(id+".fold", 0)
	defer func() { _ = os.RemoveAll(o.TempDir) }()
	if m.hooks.fold != nil {
		m.hooks.fold(path)
	}
	if err := duckdb.FoldWALWith(ctx, path, o); err != nil {
		return "", err
	}
	if _, err := os.Stat(path + ".wal"); err == nil {
		return "", fmt.Errorf("a WAL is still next to %s after folding it", path)
	}
	// A fold cannot be interrupted; once Close has stopped waiting for
	// it, nothing more is renamed (#144).
	if err := ctx.Err(); err != nil {
		return "", err
	}
	m.lateMu.Lock()
	defer m.lateMu.Unlock()
	known, err := m.knownSegmentIDs(context.WithoutCancel(ctx))
	if err != nil {
		return "", err
	}
	sealed, err := scanIDs(m.sealedDir, ".parquet", "segment-", isSealedID)
	if err != nil {
		return "", err
	}
	n := 1
	for !m.lateIDFree(lateID(id, n), known, sealed) {
		n++
	}
	lid := lateID(id, n)
	dest := filepath.Join(m.activeDir, lid+".duckdb.b")
	if err := os.Rename(path, dest); err != nil {
		return "", fmt.Errorf("reserving %s as %s: %w", path, dest, err)
	}
	if err := fsyncDir(m.activeDir); err != nil {
		// The file is renamed: its id goes back with the error, so the
		// caller still queues its seal (#392).
		return lid, err
	}
	m.logger.Warn("recovery: sealing a leftover file of a window that is no longer open late",
		"id", id, "path", path, "late_id", lid)
	return lid, nil
}

// sealLate exports the reserved late file at path to its Parquet and
// registers it sealed. It reports false for a file with no rows, which
// writes nothing.
//
// It runs in a private instance set up by o: its spill folder, a cap on
// it, and the seal memory limit (#144). Whenever it fails, the partial
// Parquet and the spill folder are removed.
func (m *Manager) sealLate(ctx context.Context, lid, path string, o duckdb.PrivateOptions) (ok bool, err error) {
	window, _, _ := ParseLateID(lid)
	tmpPath := filepath.Join(m.tmpDir, "segment-"+lid+".parquet.tmp")
	finalPath := filepath.Join(m.sealedDir, "segment-"+lid+".parquet")
	_ = os.Remove(tmpPath)
	defer func() {
		_ = os.RemoveAll(o.TempDir)
		if err != nil {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := os.Stat(path + ".wal"); err == nil {
		if err := duckdb.FoldWALWith(ctx, path, o); err != nil {
			return false, err
		}
	}
	eo := m.sealExportOptions()
	res, err := duckdb.ExportLateParquet(ctx, path, tmpPath, window, o, eo, m.promoted.Snapshot().Fields()...)
	if err != nil {
		return false, err
	}
	if res.Rows > 0 {
		m.observeSealCopy(lid, eo, res.Copy)
	}
	if res.Rows == 0 {
		return false, nil
	}
	sum, sz, err := hashAndSize(tmpPath)
	if err != nil {
		return false, err
	}
	if err := fsyncFile(tmpPath); err != nil {
		return false, fmt.Errorf("fsync %s: %w", tmpPath, err)
	}
	sourcesJSON, err := json.Marshal(res.Sources)
	if err != nil {
		return false, err
	}
	// No rename or catalog write once Close has cancelled the job; the
	// partial Parquet is removed and the next start seals it again.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Never over an existing Parquet (#229): the job fails and is
	// retried, and the next start registers what is there.
	placed, err := m.placeParquet(tmpPath, finalPath)
	if err != nil {
		return false, err
	}
	if err := fsyncDir(m.sealedDir); err != nil {
		if st, serr := os.Lstat(finalPath); serr == nil && os.SameFile(placed, st) {
			_ = os.Remove(finalPath)
		}
		return false, fmt.Errorf("fsync sealedDir: %w", err)
	}
	now := m.now().UTC()
	insert := m.catalog.InsertSegment
	if m.hooks.lateInsert != nil {
		insert = func(ctx context.Context, s catalog.Segment) error {
			if err := m.hooks.lateInsert(s.ID); err != nil {
				return err
			}
			return m.catalog.InsertSegment(ctx, s)
		}
	}
	// The late Parquet's window is its window's, whatever its events'
	// times (#231).
	ws, we := m.windowOf(lid, res.TimeStart, res.TimeEnd)
	if err := insert(context.WithoutCancel(ctx), catalog.Segment{
		ID:             lid,
		State:          catalog.StateSealed,
		TimeStart:      res.TimeStart,
		TimeEnd:        res.TimeEnd,
		WindowStart:    ws,
		WindowEnd:      we,
		RowCount:       res.Rows,
		SizeBytes:      sz,
		SizeCompressed: sql.NullInt64{Int64: sz, Valid: true},
		LocalPath:      sql.NullString{String: finalPath, Valid: true},
		ParquetSHA256:  sql.NullString{String: sum, Valid: true},
		SourceNames:    sql.NullString{String: string(sourcesJSON), Valid: len(res.Sources) > 0},
		CreatedAt:      now,
		SealedAt:       sql.NullTime{Time: now, Valid: true},
	}); err != nil {
		// With no row, the Parquet this seal placed is taken back, so the
		// job's retry starts clean rather than meeting it (#229). When
		// the row cannot be read, the Parquet stays and the next start
		// registers it as an unknown sealed one.
		if _, rerr := m.catalog.GetSegment(context.WithoutCancel(ctx), lid); errors.Is(rerr, sql.ErrNoRows) {
			if st, serr := os.Lstat(finalPath); serr == nil && os.SameFile(placed, st) {
				_ = os.Remove(finalPath)
				_ = fsyncDir(m.sealedDir)
			}
		}
		return false, err
	}
	m.logger.Info("sealed a leftover file late", "id", window, "late_id", lid, "rows", res.Rows, "path", finalPath)
	return true, nil
}

func (m *Manager) removeLateFile(lid, path string) {
	for _, p := range []string{path + ".wal", path} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			m.logger.Warn("removing a late-sealed file", "late_id", lid, "path", p, "err", err)
		}
	}
}

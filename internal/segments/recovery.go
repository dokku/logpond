package segments

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// RecoverResult summarises what the recovery pass did. Useful for
// startup log lines and tests.
type RecoverResult struct {
	ActiveRegistered []string // active DuckDB files registered in catalog
	SealedRegistered []string // sealed Parquet files registered in catalog
	LostMarked       []string // catalog entries whose files vanished
	// Queued are the windows whose leftover files were queued for a copy
	// check or a late seal, run after startup by the seal loop (#144).
	Queued []string
	// Tombstones are the windows whose interrupted removal was finished
	// (or is retried, when it could not finish).
	Tombstones []string
	// Deferred is the number of catalog writes deferred for a full disk,
	// and OpenPending the reopens; both are retried by the seal loop.
	Deferred    int
	OpenPending []string
}

// Recover scans the data directory and reconciles with the catalog per
// PRD §7.2's "Crash recovery" rules. Call before starting to accept
// writes.
//
// An active segment is two files, <id>.duckdb (A) and <id>.duckdb.b (B),
// each with its own WAL (#204). Recovery opens no leftover file: it only
// renames, registers and reopens, and queues the rest for the seal loop
// (#144). The steps, in order:
//
//  1. Tombstones (<id>.duckdb.removing) are finished.
//  2. A WAL left beside reserved late files is handled (renameStrayLate).
//  3. Each id with A or B is classified by its row and Parquet: A next
//     to the window's Parquet (any row state, or no row) is queued for a
//     copy check against the Parquet, and an active row's Parquet is
//     registered first; A next to an archived or rehydrated row is
//     queued for a copy check against its row_count; A next to a sealed
//     row with no Parquet, or a lost row, is queued for a late seal; a
//     lone B that is a leftover (bIsLeftover) is queued for a late seal.
//     Files next to a lost row whose window has not ended are the
//     current hour's: the row is set active and they stay to be
//     reopened. The rest stays.
//  4. Active files and sealed Parquets without a row are registered.
//  5. Reserved late files are queued for their late seal.
//  6. Rows whose files vanished are marked lost; an active row whose id
//     has a queued job, a reserved late file or a deferred reopen
//     counts as present.
//  7. The remaining active segments are reopened; a missing A or B is
//     created empty. A reopen that fails on a full disk is deferred.
//  8. Lone WALs move to orphans/, and scratch (spill folders, partial
//     Parquets) is removed.
//
// A catalog write that fails on a full disk is deferred rather than
// stopping startup; while any is deferred the disk level is flood and
// the seal pass retries them before it seals anything.
func (m *Manager) Recover(ctx context.Context) (RecoverResult, error) {
	var result RecoverResult

	// A late id's A file is a live late segment's, opened because the
	// clock went back into a sealed window (#229); a reserved late file
	// never has one.
	activeFiles, err := scanIDs(m.activeDir, ".duckdb", "", isFileID)
	if err != nil {
		return result, err
	}
	activeB, err := scanIDs(m.activeDir, ".duckdb.b", "", isSegmentID)
	if err != nil {
		return result, err
	}
	sealedFiles, err := scanIDs(m.sealedDir, ".parquet", "segment-", isSealedID)
	if err != nil {
		return result, err
	}
	rows, err := m.catalog.ListSegments(ctx)
	if err != nil {
		return result, err
	}
	knownIDs := make(map[string]string, len(rows))
	rowByID := make(map[string]catalog.Segment, len(rows))
	for _, r := range rows {
		knownIDs[r.ID] = r.State
		rowByID[r.ID] = r
	}
	pending, err := m.pendingLateFiles()
	if err != nil {
		return result, err
	}
	// A late B is a live late segment's when its A is there or its row
	// is active; only the rest are reserved files (#229).
	for lid, p := range pending {
		if _, hasA := activeFiles[lid]; hasA || knownIDs[lid] == catalog.StateActive {
			activeB[lid] = p
			delete(pending, lid)
		}
	}

	// 1. Tombstones.
	tombs, err := scanIDs(m.activeDir, ".duckdb"+tombstoneSuffix, "", isFileID)
	if err != nil {
		return result, err
	}
	for id := range tombs {
		m.finishTombstone(id, filepath.Join(m.activeDir, id+".duckdb"))
		delete(activeFiles, id)
		delete(activeB, id)
		delete(pending, id)
		result.Tombstones = append(result.Tombstones, id)
	}

	// 2. A WAL beside reserved late files.
	if err := m.renameStrayLate(pending, activeB, knownIDs, sealedFiles); err != nil {
		return result, err
	}

	// 3. Classify.
	ids := map[string]bool{}
	for id := range activeFiles {
		ids[id] = true
	}
	for id := range activeB {
		ids[id] = true
	}
	noRowInsert := map[string]bool{}
	for id := range ids {
		_, hasA := activeFiles[id]
		parquet, hasP := sealedFiles[id]
		row, hasRow := rowByID[id]
		leave := func(j leftoverJob) {
			delete(activeFiles, id)
			delete(activeB, id)
			m.enqueue(j)
			result.Queued = append(result.Queued, id)
		}
		// A Parquet next to the files is registered first: marked sealed
		// for an active row, or registered as an unknown sealed one for
		// no row. One that cannot be read goes to orphans/ and the files
		// are classified as if it were not there, so it never stops the
		// start nor holds a job that retries forever (#229).
		if hasP && (!hasRow || row.State == catalog.StateActive) {
			var err error
			if hasRow {
				err = m.markSealedFromDisk(ctx, id, parquet)
			} else {
				err = m.registerSealedFromDisk(ctx, id, parquet)
			}
			switch {
			case err == nil:
				knownIDs[id] = catalog.StateSealed
				if !hasRow {
					result.SealedRegistered = append(result.SealedRegistered, id)
				}
			case diskspace.IsFull(err):
				kind := deferMarkSealed
				if !hasRow {
					kind = deferRegisterSealed
				}
				m.deferAction(deferredAction{kind: kind, id: id, path: parquet}, err)
				knownIDs[id] = catalog.StateSealed
			case !errors.Is(err, errUnreadableParquet):
				return result, fmt.Errorf("registering %s's sealed parquet: %w", id, err)
			default:
				if oerr := m.orphanParquet(id, parquet, err); oerr != nil {
					return result, oerr
				}
				delete(sealedFiles, id)
				parquet, hasP = "", false
			}
		}
		switch {
		case hasP && (hasA || isLateID(id)):
			// A late segment's own Parquet next to its files: a crash
			// after the seal's rename and before its catalog write, or a
			// parked seal, is checked like a window's (#229). Here the
			// files can be the source of that very Parquet, so a matching
			// row count is a copy and a mismatch goes to orphans/ (#219).
			leave(leftoverJob{kind: jobCopyCheck, id: id, parquet: parquet})
		case hasRow && row.State == catalog.StateLost && !m.windowClosed(id):
			// The window is still open, so its files are the current
			// hour's, written after the row was marked lost: reopen them
			// as active, as before #144, and never hand them to a job
			// that a Flush for this hour could race (#219 review).
			if err := m.catalog.UpdateSegmentState(ctx, id, catalog.StateActive); err != nil {
				if !diskspace.IsFull(err) {
					return result, fmt.Errorf("marking %s active again: %w", id, err)
				}
				m.deferAction(deferredAction{kind: deferMarkActive, id: id}, err)
			}
			knownIDs[id] = catalog.StateActive
			activeFiles[id] = filepath.Join(m.activeDir, id+".duckdb")
		case hasA && hasRow && (row.State == catalog.StateArchived || row.State == catalog.StateRehydrated):
			leave(leftoverJob{kind: jobCopyCheck, id: id, rowCount: row.RowCount})
		case hasA && hasRow && (row.State == catalog.StateSealed || row.State == catalog.StateLost):
			leave(leftoverJob{kind: jobLateSeal, id: id})
		case !hasA:
			if !m.bIsLeftover(id, knownIDs, sealedFiles) {
				activeFiles[id] = filepath.Join(m.activeDir, id+".duckdb")
				continue
			}
			leave(leftoverJob{kind: jobLateSeal, id: id})
		}
	}

	// 4. Unknown actives and unknown sealed Parquets.
	for id, ddPath := range activeFiles {
		if _, ok := knownIDs[id]; ok {
			continue
		}
		start, err := ParseSealedID(id)
		if err != nil {
			m.logger.Warn("recovery: ignoring file with unparseable id", "path", ddPath, "err", err)
			continue
		}
		if err := m.catalog.InsertSegment(ctx, catalog.Segment{
			ID:          id,
			State:       catalog.StateActive,
			TimeStart:   start,
			TimeEnd:     start.Add(m.window),
			WindowStart: start,
			WindowEnd:   start.Add(m.window),
			LocalPath:   sql.NullString{String: ddPath, Valid: true},
			CreatedAt:   m.now().UTC(),
		}); err != nil {
			if !diskspace.IsFull(err) {
				return result, fmt.Errorf("registering recovered active %s: %w", id, err)
			}
			m.deferAction(deferredAction{kind: deferInsertActive, id: id, path: ddPath}, err)
			noRowInsert[id] = true
		} else {
			result.ActiveRegistered = append(result.ActiveRegistered, id)
		}
		knownIDs[id] = catalog.StateActive
	}
	for id, parquetPath := range sealedFiles {
		if _, ok := knownIDs[id]; ok {
			continue
		}
		if err := m.registerSealedFromDisk(ctx, id, parquetPath); err != nil {
			if !diskspace.IsFull(err) {
				if !errors.Is(err, errUnreadableParquet) {
					return result, fmt.Errorf("registering recovered sealed %s: %w", id, err)
				}
				// An unreadable Parquet with no row never stops the start
				// (#229).
				if oerr := m.orphanParquet(id, parquetPath, err); oerr != nil {
					return result, oerr
				}
				delete(sealedFiles, id)
				continue
			}
			m.deferAction(deferredAction{kind: deferRegisterSealed, id: id, path: parquetPath}, err)
		} else {
			result.SealedRegistered = append(result.SealedRegistered, id)
		}
		knownIDs[id] = catalog.StateSealed
	}

	// 5. Reserved late files.
	for lid, path := range pending {
		window, _, _ := ParseLateID(lid)
		m.enqueue(leftoverJob{kind: jobSealReserved, id: window, lid: lid, path: path})
		result.Queued = append(result.Queued, lid)
	}

	// 6. Lost.
	present := map[string]string{}
	for id, p := range activeFiles {
		present[id] = p
	}
	m.mu.Lock()
	for id := range m.queued {
		present[id] = ""
	}
	m.mu.Unlock()
	// A window whose only file is a reserved late file is present too;
	// its late seal does not mark it queued (#221).
	for lid := range pending {
		if window, _, ok := ParseLateID(lid); ok {
			if _, ok := present[window]; !ok {
				present[window] = ""
			}
		}
	}
	missing, err := m.findMissingFromDisk(ctx, present, sealedFiles)
	if err != nil {
		return result, err
	}
	for _, id := range missing {
		if err := m.catalog.UpdateSegmentState(ctx, id, catalog.StateLost); err != nil {
			if !diskspace.IsFull(err) {
				return result, fmt.Errorf("marking %s lost: %w", id, err)
			}
			m.deferAction(deferredAction{kind: deferMarkLost, id: id}, err)
			continue
		}
		result.LostMarked = append(result.LostMarked, id)
	}

	// 7. Reopen the rest.
	for id := range activeFiles {
		if _, err := m.open(ctx, id, !noRowInsert[id]); err != nil {
			if !diskspace.IsFull(err) {
				return result, fmt.Errorf("reopening recovered active %s: %w", id, err)
			}
			m.logger.Warn("recovery: reopening a segment failed on a full disk; it is reopened once space frees, and search reports it unavailable meanwhile",
				"id", id, "err", err)
			m.mu.Lock()
			m.openPending[id] = true
			m.mu.Unlock()
			result.OpenPending = append(result.OpenPending, id)
		}
	}

	// 8. Sweeps.
	m.sweep()

	m.mu.Lock()
	result.Deferred = len(m.deferred)
	m.mu.Unlock()
	return result, nil
}

func (m *Manager) knownSegmentIDs(ctx context.Context) (map[string]string, error) {
	segs, err := m.catalog.ListSegments(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(segs))
	for _, s := range segs {
		out[s.ID] = s.State
	}
	return out, nil
}

func (m *Manager) findMissingFromDisk(ctx context.Context, active, sealed map[string]string) ([]string, error) {
	segs, err := m.catalog.ListSegments(ctx)
	if err != nil {
		return nil, err
	}
	var lost []string
	for _, s := range segs {
		switch s.State {
		case catalog.StateActive:
			if _, ok := active[s.ID]; !ok {
				lost = append(lost, s.ID)
			}
		case catalog.StateSealed:
			if _, ok := sealed[s.ID]; !ok {
				lost = append(lost, s.ID)
			}
		}
	}
	return lost, nil
}

func (m *Manager) registerSealedFromDisk(ctx context.Context, id, path string) error {
	rows, lo, hi, sources, err := inspectParquet(ctx, path)
	if err != nil {
		return err
	}
	sum, sz, err := hashAndSize(path)
	if err != nil {
		return err
	}
	start, err := ParseSealedID(id)
	if err != nil {
		return err
	}
	// The row's window is the one its id names; its time bounds are the
	// Parquet's events (#231).
	windowStart, windowEnd := start, start.Add(m.window)
	end := windowEnd
	if !lo.IsZero() {
		start = lo
	}
	if !hi.IsZero() {
		end = hi
	}
	sourcesJSON, err := json.Marshal(sources)
	if err != nil {
		return err
	}
	now := m.now().UTC()
	if err := m.catalog.InsertSegment(ctx, catalog.Segment{
		ID:             id,
		State:          catalog.StateSealed,
		TimeStart:      start,
		TimeEnd:        end,
		WindowStart:    windowStart,
		WindowEnd:      windowEnd,
		RowCount:       rows,
		SizeBytes:      sz,
		SizeCompressed: sql.NullInt64{Int64: sz, Valid: true},
		LocalPath:      sql.NullString{String: path, Valid: true},
		ParquetSHA256:  sql.NullString{String: sum, Valid: true},
		SourceNames:    sql.NullString{String: string(sourcesJSON), Valid: len(sources) > 0},
		CreatedAt:      now,
		SealedAt:       sql.NullTime{Time: now, Valid: true},
	}); err != nil {
		return err
	}
	return nil
}

// scanIDs maps the id of each file in dir named prefix + id + ext to its
// path, for the ids valid accepts.
func scanIDs(dir, ext, prefix string, valid func(string) bool) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]string{}, nil
		}
		return nil, fmt.Errorf("reading %s: %w", dir, err)
	}
	out := map[string]string{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ext) {
			continue
		}
		id := strings.TrimSuffix(name, ext)
		id = strings.TrimPrefix(id, prefix)
		if !valid(id) {
			continue
		}
		out[id] = filepath.Join(dir, name)
	}
	return out, nil
}

// openInspectConn opens inspectParquet's in-memory instance; tests swap
// it to fail.
var openInspectConn = func(ctx context.Context) (*duckdb.Connection, error) {
	return duckdb.Open(ctx, "", "")
}

// unreadable marks a failed read_parquet query as errUnreadableParquet,
// so the file may go to orphans/ (#229). A cancelled context is not the
// file's fault and is never marked.
func unreadable(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return err
	}
	return fmt.Errorf("%w: %w", errUnreadableParquet, err)
}

func inspectParquet(ctx context.Context, path string) (rows int64, lo, hi time.Time, sources []string, err error) {
	// A failure to open the in-memory instance is a memory or resource
	// failure, never the file's: it is not marked unreadable.
	conn, err := openInspectConn(ctx)
	if err != nil {
		return 0, time.Time{}, time.Time{}, nil, fmt.Errorf("opening in-memory duckdb: %w", err)
	}
	defer func() { _ = conn.Close() }()

	q := fmt.Sprintf("SELECT count(*), min(timestamp), max(timestamp) FROM read_parquet('%s')", escapeSingleQuotes(path))
	row := conn.Conn().QueryRowContext(ctx, q)
	var loNT, hiNT sql.NullTime
	if err := row.Scan(&rows, &loNT, &hiNT); err != nil {
		return 0, time.Time{}, time.Time{}, nil, unreadable(ctx, fmt.Errorf("inspecting parquet %s: %w", path, err))
	}
	if loNT.Valid {
		lo = loNT.Time.UTC()
	}
	if hiNT.Valid {
		hi = hiNT.Time.UTC()
	}
	q2 := fmt.Sprintf("SELECT DISTINCT source FROM read_parquet('%s') ORDER BY source", escapeSingleQuotes(path))
	rs, err := conn.Conn().QueryContext(ctx, q2)
	if err != nil {
		return 0, time.Time{}, time.Time{}, nil, unreadable(ctx, fmt.Errorf("listing sources in %s: %w", path, err))
	}
	defer rs.Close()
	for rs.Next() {
		var s sql.NullString
		if err := rs.Scan(&s); err != nil {
			return 0, time.Time{}, time.Time{}, nil, err
		}
		if s.Valid {
			sources = append(sources, s.String)
		}
	}
	if err := rs.Err(); err != nil {
		return 0, time.Time{}, time.Time{}, nil, err
	}
	return rows, lo, hi, sources, nil
}

func escapeSingleQuotes(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

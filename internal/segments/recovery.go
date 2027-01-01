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
	"github.com/dokku/logpond/internal/limits"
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
	// Unopened are the segments whose files need more memory to open
	// than there is (#443); the seal loop tries them again.
	Unopened []string
	// Waiting are those there is no memory to have open beside the others
	// of their window; the seal loop opens them once there is.
	Waiting []string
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
//     reopened. Files next to an import's row are queued for a late
//     seal, whatever the row says (#418). The rest stays.
//  4. Active files and sealed Parquets without a row are registered.
//  5. Reserved late files are queued for their late seal. A sealed
//     Parquet with the id of an import's row stays unregistered and is
//     logged (#418).
//  6. Rows whose files vanished are marked lost; an active row whose id
//     has a queued job, a reserved late file or a deferred reopen
//     counts as present.
//  7. The remaining active segments are reopened; a missing A or B is
//     created empty. A reopen that fails on a full disk is deferred,
//     and one that needs more memory than there is leaves the segment
//     closed (#443).
//  8. Lone WALs move to orphans/, and scratch (spill folders, partial
//     Parquets) is removed.
//
// A catalog write that fails on a full disk is deferred rather than
// stopping startup; while any is deferred the disk level is flood and
// the seal pass retries them before it seals anything.
func (m *Manager) Recover(ctx context.Context) (RecoverResult, error) {
	var result RecoverResult
	m.setRecovering(true)
	defer m.setRecovering(false)
	// Startup's inspections follow the whole sealed-read rule (#255).
	ctx = withInspectCaller(ctx, InspectAtStartup)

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
	imported := map[string]bool{}
	rowByID := make(map[string]catalog.Segment, len(rows))
	for _, r := range rows {
		knownIDs[r.ID] = r.State
		imported[r.ID] = importedRow(r)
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
	if err := m.renameStrayLate(pending, activeB, knownIDs, sealedFiles, imported); err != nil {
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
	// noRowInsert are the ids whose active row is deferred: its insert,
	// or a lost row's return to active.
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
		case hasRow && importedRow(row):
			// The row is an import's, so neither its state nor its
			// row_count says anything about these files (#418).
			leave(leftoverJob{kind: jobLateSeal, id: id})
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
				noRowInsert[id] = true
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
	// Every job is queued now, which logImportedParquet looks at.
	for id, path := range sealedFiles {
		if imported[id] {
			m.logImportedParquet(id, path)
		}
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
	for _, id := range m.openOrder(activeFiles) {
		if m.waitForRoom(id) {
			result.Waiting = append(result.Waiting, id)
			continue
		}
		if _, err := m.open(ctx, id, !noRowInsert[id]); err != nil {
			if needsMemory(err) {
				result.Unopened = append(result.Unopened, id)
				continue
			}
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
	rows, lo, hi, sources, err := m.inspectParquet(ctx, path)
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
	if rows > 0 {
		start, end = lo, hi
	}
	sourcesJSON, err := json.Marshal(sources)
	if err != nil {
		return err
	}
	var schema sql.NullInt64
	if v := m.schemaOnDisk(id, path); v > SchemaVersion1 {
		schema = sql.NullInt64{Int64: int64(v), Valid: true}
	}
	now := m.now().UTC()
	if err := m.catalog.InsertSegment(ctx, catalog.Segment{
		ID:             id,
		SchemaVersion:  schema,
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

// openInspectConn opens inspectParquet's in-memory instance under the
// floor; tests swap it to fail.
var openInspectConn = func(ctx context.Context) (*duckdb.Connection, error) {
	return duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: duckdbKiB(inspectFloor)})
}

// The inspect reader's share of the sealed-read rule (#173, #255). Its
// statements read only timestamp and source, no body column, so their
// need is the need's fixed term (internal/query's needBase) plus the
// file's footer, which DuckDB reads into one buffer under memory_limit
// (#304); the footer's parsed copy, about 3.4 times its size, is
// allocated outside memory_limit. They are aggregations, so the first
// thread takes the floor.
const (
	// inspectNeed is the statements' one-thread need, n: 16MiB.
	inspectNeed = 16 << 20
	// inspectFloor is the least an aggregation's first thread is given,
	// DuckDB's 64MB.
	inspectFloor = limits.SealedReadFloor
	// inspectFooterHeadroom is what a limit sized by the footer adds:
	// the reads measured at 4MiB past their footer terms (#304).
	inspectFooterHeadroom = 16 << 20
)

// inspectGrant is the memory_limit and threads inspectParquet runs under
// at startup on a file of rowGroups row groups, by the sealed-read rule:
// first = min(L_read, max(64MB, n)), step = n, threads = min(maxThreads,
// row groups, 1 + (L_read - first) / step) and at least one, memory
// first + (threads - 1) × step. A limit of 0 is the floor; maxThreads 0
// is one thread (unlike an open segment, where 0 lets DuckDB pick).
func inspectGrant(limit int64, maxThreads, rowGroups int) (memory int64, threads int) {
	return inspectGrantFooter(limit, maxThreads, rowGroups, 0)
}

// inspectGrantFooter is inspectGrant for a file whose footer is footer
// bytes, which the first thread adds once (#304): first = min(L_read,
// max(64MB, n) + footer).
func inspectGrantFooter(limit int64, maxThreads, rowGroups int, footer int64) (memory int64, threads int) {
	if limit <= 0 {
		limit = inspectFloor
	}
	first := min(limit, max(int64(inspectFloor), inspectNeed)+footer)
	step := int64(inspectNeed)
	threads = max(maxThreads, 1)
	threads = min(threads, max(rowGroups, 1))
	threads = min(threads, 1+int((limit-first)/step))
	threads = max(threads, 1)
	return first + int64(threads-1)*step, threads
}

// duckdbKiB formats bytes for a DuckDB size setting, in KiB rounded up.
func duckdbKiB(n int64) string { return fmt.Sprintf("%dKiB", (n+1023)/1024) }

// inspectStmtHook, when set, is called with each attempt's memory_limit
// and threads after they are set and before the statements run, on the
// instance's connection; an error from it is the attempt's. Tests set it.
var inspectStmtHook func(ctx context.Context, conn *sql.Conn, memoryLimit int64, threads, attempt int) error

// InspectCaller says which kind of caller ran an inspection (#255).
type InspectCaller int

const (
	// InspectAtRuntime: a seal, a late seal or a deferred catalog write,
	// on one thread at the floor. After a restart Recover inspects the
	// file itself.
	InspectAtRuntime InspectCaller = iota
	// InspectAtStartup: Recover, by the whole rule with the retry.
	InspectAtStartup
	// InspectInQueue: the leftover queue's copy check, on one thread at
	// the floor, after a restart too.
	InspectInQueue
)

// inspectCallerKey carries an InspectCaller in a context: Recover and
// copyCheck mark theirs; any other is a runtime caller.
type inspectCallerKey struct{}

func withInspectCaller(ctx context.Context, c InspectCaller) context.Context {
	return context.WithValue(ctx, inspectCallerKey{}, c)
}

func inspectCallerOf(ctx context.Context) InspectCaller {
	c, _ := ctx.Value(inspectCallerKey{}).(InspectCaller)
	return c
}

// InspectOutOfMemoryError is an inspection that ran out of memory, with
// the file and the limit it last ran at. It is never
// errUnreadableParquet.
type InspectOutOfMemoryError struct {
	Path        string
	MemoryLimit int64 // the last attempt's memory_limit
	SealedReads int64 // memory_limits.sealed_reads, 0 when unset
	Caller      InspectCaller
	Err         error
}

func (e *InspectOutOfMemoryError) Error() string {
	const moveIt = "if the file is damaged, move it out of segments/sealed/"
	// At runtime the deferred write or the copy check keeps failing on
	// a moved file until a restart, which no longer sees it.
	const moveAndRestart = moveIt + " and restart Logpond; it is then not registered"
	var remedy string
	switch e.Caller {
	case InspectAtStartup:
		remedy = "raise memory_limits.sealed_reads, or, " + moveIt + " and it is not registered"
	case InspectInQueue:
		// The copy check runs at the floor after a restart too, so
		// neither a restart nor the setting changes it.
		remedy = "this check always runs at 64MB (more for a file with a large footer), whatever memory_limits.sealed_reads is, so " + moveAndRestart
	default:
		remedy = "restart Logpond, whose startup check can use all of memory_limits.sealed_reads (raise it if that runs out too), or, " + moveAndRestart
	}
	return fmt.Sprintf("checking the sealed parquet %s ran out of memory at %s (memory_limits.sealed_reads is %s): %s: %v",
		e.Path, decimalMB(e.MemoryLimit), decimalMB(max(e.SealedReads, inspectFloor)), remedy, e.Err)
}

func (e *InspectOutOfMemoryError) Unwrap() error { return e.Err }

// decimalMB formats bytes in DuckDB's decimal MB, rounded up.
func decimalMB(n int64) string { return fmt.Sprintf("%dMB", (n+999_999)/1_000_000) }

// unreadable marks a failed read_parquet query as errUnreadableParquet,
// so the file may go to orphans/ (#229). A cancelled context is not the
// file's fault and is never marked, nor is running out of memory (#255).
func unreadable(ctx context.Context, err error) error {
	if ctx.Err() != nil || duckdb.IsOutOfMemory(err) {
		return err
	}
	return fmt.Errorf("%w: %w", errUnreadableParquet, err)
}

// inspectParquet reads a sealed Parquet's row count, time range and
// sources on an in-memory instance with no spill. At startup (Recover)
// it runs by the sealed-read rule (inspectGrant), and one that runs out
// of memory is retried once on one thread with the whole of
// memory_limits.sealed_reads, as a sealed statement is. At runtime (a
// seal, a late seal, a queued check, a deferred catalog write) it runs
// on one thread at the 64MB floor, or the footer plus 32MiB when that
// is more (#304), outside the pool, with no retry. Running out of memory is an *InspectOutOfMemoryError, never
// errUnreadableParquet.
func (m *Manager) inspectParquet(ctx context.Context, path string) (rows int64, lo, hi time.Time, sources []string, err error) {
	// A failure to open the in-memory instance is a memory or resource
	// failure, never the file's: it is not marked unreadable.
	conn, err := openInspectConn(ctx)
	if err != nil {
		return 0, time.Time{}, time.Time{}, nil, fmt.Errorf("opening in-memory duckdb: %w", err)
	}
	defer func() { _ = conn.Close() }()
	c := conn.Conn()
	caller := inspectCallerOf(ctx)
	startup := caller == InspectAtStartup
	limit := max(m.sealedReadLimit, inspectFloor)
	oom := func(memory int64, err error) error {
		return &InspectOutOfMemoryError{Path: path, MemoryLimit: memory, SealedReads: m.sealedReadLimit, Caller: caller, Err: err}
	}

	// The footer's size (#304). A file whose tail cannot be read is
	// left to the statements, which report it as before.
	footer, ferr := duckdb.ParquetFooterBytes(path)
	if ferr != nil {
		footer = 0
	}
	// At runtime the statements run on one thread at the floor, or at
	// the footer plus their need and headroom when that is more; like
	// the floor, outside the pool.
	memory, threads := max(int64(inspectFloor), footer+inspectNeed+inspectFooterHeadroom), 1
	if startup {
		// The footer step reads parquet_metadata with a DISTINCT, which
		// needs about three times the footer plus 4MiB (#304's
		// measurement); one thread, no spill, outside the pool.
		step := max(int64(inspectFloor), 3*footer+inspectFooterHeadroom)
		if err := inspectSettings(ctx, c, step, 1); err != nil {
			return 0, time.Time{}, time.Time{}, nil, err
		}
		var rowGroups int
		q := fmt.Sprintf("SELECT count(DISTINCT row_group_id) FROM parquet_metadata('%s')", escapeSingleQuotes(path))
		if err := c.QueryRowContext(ctx, q).Scan(&rowGroups); err != nil {
			if duckdb.IsOutOfMemory(err) && ctx.Err() == nil {
				return 0, time.Time{}, time.Time{}, nil, oom(step, err)
			}
			return 0, time.Time{}, time.Time{}, nil, unreadable(ctx, fmt.Errorf("reading parquet %s's footer: %w", path, err))
		}
		memory, threads = inspectGrantFooter(limit, m.maxThreads, rowGroups, footer)
	}
	for attempt := 0; ; attempt++ {
		rows, lo, hi, sources, err = inspectWith(ctx, c, path, memory, threads, attempt)
		if err == nil || ctx.Err() != nil || !duckdb.IsOutOfMemory(err) {
			return rows, lo, hi, sources, err
		}
		if !startup || attempt > 0 || (memory == limit && threads == 1) {
			return 0, time.Time{}, time.Time{}, nil, oom(memory, err)
		}
		// The retry runs both statements again.
		m.logger.Warn("checking a sealed parquet ran out of memory; retrying on one thread with the whole of memory_limits.sealed_reads",
			"path", path, "memory_limit_bytes", memory, "threads", threads, "err", err)
		memory, threads = limit, 1
	}
}

// inspectSettings sets the instance's memory_limit and threads, and no
// spill: a statement that would spill runs out of memory instead. They
// are raw SETs on c, outside the Connection's own tracking of its
// limit, which is fine for a one-shot instance that only ever uses c.
func inspectSettings(ctx context.Context, c *sql.Conn, memory int64, threads int) error {
	for _, s := range []string{
		"SET memory_limit = '" + duckdbKiB(memory) + "'",
		fmt.Sprintf("SET threads = %d", threads),
		"SET temp_directory = ''",
	} {
		if _, err := c.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("setting the inspect reader's limits (%s): %w", s, err)
		}
	}
	return nil
}

// inspectWith sets memory_limit and threads on c and runs inspectParquet's
// statements.
func inspectWith(ctx context.Context, c *sql.Conn, path string, memory int64, threads, attempt int) (rows int64, lo, hi time.Time, sources []string, err error) {
	if err := inspectSettings(ctx, c, memory, threads); err != nil {
		return 0, time.Time{}, time.Time{}, nil, err
	}
	if inspectStmtHook != nil {
		if err := inspectStmtHook(ctx, c, memory, threads, attempt); err != nil {
			return 0, time.Time{}, time.Time{}, nil, err
		}
	}

	// The check has to read the pages: a copy of the rows may be deleted
	// on its word. DuckDB 1.5 answers count, min and max from the footer
	// alone; bit_xor needs every value and has no statistics (#449). A
	// file from elsewhere can have its times in nanoseconds, which the
	// functions do not all take (#453).
	q := fmt.Sprintf("SELECT count(*), min(ts), max(ts), bit_xor(epoch_us(ts)) FROM (SELECT %s AS ts FROM read_parquet('%s'))",
		duckdb.MicrosAnyTypeSQL, escapeSingleQuotes(path))
	row := c.QueryRowContext(ctx, q)
	var loNT, hiNT sql.NullTime
	var read sql.NullInt64
	if err := row.Scan(&rows, &loNT, &hiNT, &read); err != nil {
		return 0, time.Time{}, time.Time{}, nil, unreadable(ctx, fmt.Errorf("inspecting parquet %s: %w", path, err))
	}
	if loNT.Valid {
		lo = loNT.Time.UTC()
	}
	if hiNT.Valid {
		hi = hiNT.Time.UTC()
	}
	q2 := fmt.Sprintf("SELECT DISTINCT source FROM read_parquet('%s') ORDER BY source", escapeSingleQuotes(path))
	rs, err := c.QueryContext(ctx, q2)
	if err != nil {
		return 0, time.Time{}, time.Time{}, nil, unreadable(ctx, fmt.Errorf("listing sources in %s: %w", path, err))
	}
	defer rs.Close()
	for rs.Next() {
		var s sql.NullString
		if err := rs.Scan(&s); err != nil {
			return 0, time.Time{}, time.Time{}, nil, fmt.Errorf("listing sources in %s: %w", path, err)
		}
		if s.Valid {
			sources = append(sources, s.String)
		}
	}
	if err := rs.Err(); err != nil {
		return 0, time.Time{}, time.Time{}, nil, fmt.Errorf("listing sources in %s: %w", path, err)
	}
	return rows, lo, hi, sources, nil
}

func escapeSingleQuotes(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// schemaOnDisk is the row schema version the columns of the sealed
// Parquet at path tell (#143), for the catalog row of a file found on
// disk. A footer whose schema cannot be read is logged and counts as
// version 1; an archive reads the file again for its manifest.
func (m *Manager) schemaOnDisk(id, path string) int {
	v, err := ParquetSchemaVersion(path)
	if err != nil {
		m.logger.Warn("recovery: reading a sealed parquet's schema version failed; its catalog row is left at version 1",
			"id", id, "path", path, "err", err)
		return SchemaVersion1
	}
	return v
}

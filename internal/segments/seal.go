package segments

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// errSealDelayed is what sealOne returns when the pre-seal check found
// too little free disk; the seal pass stops and the next one retries.
var errSealDelayed = errors.New("seal delayed: not enough free disk")

// sealOutcome is how a seal ended, which decides what its deferred
// function does with the segment.
type sealOutcome int

const (
	sealFailed sealOutcome = iota
	sealDone
	sealParked // moved to m.sealUnresolved
	// sealHandedOff: the segment is closed and its files handed, kept,
	// to a leftover job (#229).
	sealHandedOff
)

// errSealHandedOff ends a seal whose segment was handed to a leftover
// job: its row was no longer active, or a Parquet was already at its
// path (#229). The seal pass goes on.
var errSealHandedOff = errors.New("segment handed to a leftover job")

// errParquetExists is placeParquet's refusal to replace a Parquet.
var errParquetExists = errors.New("a Parquet is already at the path")

// errUnreadableParquet is a Parquet that cannot be read to register it
// (#229).
var errUnreadableParquet = errors.New("the Parquet cannot be read")

// retentionTimeout bounds the retention pass a seal short of space runs
// first, including its wait for the retention lock.
const retentionTimeout = 5 * time.Minute

// delayWarnEvery is how often a delayed seal's warning repeats.
const delayWarnEvery = 10 * time.Minute

// sealOne seals the open segment id. Before the segment leaves m.active
// it checks the seal fits on the disk (#144); a seal that does not fit
// is delayed and the segment stays open and searchable. A seal that
// fails puts the segment back in m.active, reopened and thawed, with a
// backoff; a seal whose catalog write cannot be confirmed parks it in
// m.sealUnresolved.
func (m *Manager) sealOne(ctx context.Context, id string) (err error) {
	m.mu.Lock()
	seg, ok := m.active[id]
	m.mu.Unlock()
	if !ok {
		return nil
	}
	sizes := seg.conn.FileBytes()
	if !m.preSealCheck(ctx, seg, sizes.Total()) {
		return errSealDelayed
	}

	// The segment moves to the sealing set and is frozen before anything
	// reads it, so the count, the export and the catalog row all see the
	// same rows, and a late event that races the seal start is written
	// to the current segment instead (#208). holdMu waits for a restore of
	// its full memory limit in progress, which would otherwise lift the
	// seal's limit (#409).
	m.holdMu.Lock()
	m.mu.Lock()
	if cur, still := m.active[id]; !still || cur != seg || m.closing {
		m.mu.Unlock()
		m.holdMu.Unlock()
		return nil
	}
	delete(m.active, id)
	delete(m.held, seg)
	m.sealing[id] = seg
	// Reads wait from here until the checkpoint at freeze has ended,
	// then go to the segment's reader (#209).
	seg.startSealingLocked()
	m.mu.Unlock()
	m.holdMu.Unlock()

	start := time.Now()
	tmpPath := filepath.Join(m.tmpDir, "segment-"+id+".parquet.tmp")
	finalPath := filepath.Join(m.sealedDir, "segment-"+id+".parquet")
	release := m.holdSealSpace(seg, sizes, tmpPath)
	// tr times the steps below in soaksample builds (#129) and does
	// nothing otherwise.
	tr := newSealTrace(m.logger, id)
	out := sealFailed
	var handoff leftoverJob
	defer func() {
		release()
		switch out {
		case sealDone:
			tr.step("close")
			m.finishSeal(seg)
		case sealFailed:
			m.failSeal(ctx, seg, tmpPath, err)
		case sealHandedOff:
			_ = os.Remove(tmpPath)
			m.handOff(seg, handoff)
		}
		tr.done(err)
		d := time.Since(start)
		if m.sealObs != nil && out != sealHandedOff {
			m.sealObs.ObserveSeal(out == sealDone, d)
		}
		if out == sealDone {
			m.disk.ObserveSealDuration(d)
		}
	}()

	tr.step("freeze")
	if err := seg.conn.Freeze(ctx); err != nil {
		return err
	}
	// The freeze holds the writer's read gate: no read runs on the
	// seal's instance from here (#209). The seal limit applies from now
	// on, to the checkpoint at freeze and the counts as to the export.
	limit := m.sealLimitFor()
	if m.soakSealLimit != "" {
		limit = m.soakSealLimit
	}
	if limit != "" {
		if err := seg.conn.SetMemoryLimit(ctx, limit); err != nil {
			return err
		}
	}
	if m.hooks.sealLimitSet != nil {
		m.hooks.sealLimitSet(id)
	}
	tr.step("checkpoint_frozen")
	if err := m.checkpointAtFreeze(ctx, seg); err != nil {
		return err
	}
	m.readerReady(seg)
	if m.hooks.sealReady != nil {
		m.hooks.sealReady(id)
	}

	// A segment whose row is no longer active is never exported under
	// its own name, which would replace or shadow the Parquet its row
	// points at: its files are sealed late instead (#229).
	tr.step("row")
	switch row, rerr := m.sealRow(context.WithoutCancel(ctx), id); {
	case errors.Is(rerr, sql.ErrNoRows):
	case rerr != nil:
		return fmt.Errorf("reading segment %s's catalog row before its seal: %w", id, rerr)
	case row.State != catalog.StateActive:
		m.logger.Error("sealing segment: its catalog row is no longer active; sealing its files late instead",
			"id", id, "row_state", row.State)
		handoff = leftoverJob{kind: jobLateSeal, id: id}
		out = sealHandedOff
		return errSealHandedOff
	}

	tr.step("rows")
	rows, err := seg.conn.RowCount(ctx)
	if err != nil {
		return err
	}
	if rows == 0 {
		out, err = m.sealEmpty(ctx, seg)
		return err
	}
	tr.step("time_range")
	timeStart, timeEnd, _, err := seg.conn.TimeRange(ctx)
	if err != nil {
		return err
	}
	tr.step("sources")
	sources, err := seg.conn.SourceNames(ctx)
	if err != nil {
		return err
	}
	tr.step("counts")
	counts := m.sealCounts(ctx, seg)
	_ = os.Remove(tmpPath)

	tr.step("hold_checkpoints")
	defer m.holdCheckpoints(ctx)()
	promoted := m.promoted.Snapshot().Fields()
	if err := m.capSealSpill(ctx, seg); err != nil {
		return err
	}
	tr.step("export")
	eo := m.sealExportOptions()
	res, err := seg.conn.ExportParquetWith(ctx, tmpPath, eo, promoted...)
	if m.hooks.exportErr != nil {
		if herr := m.hooks.exportErr(id); herr != nil {
			err = herr
		}
	}
	if err == nil {
		m.observeSealCopy(id, eo, res)
	}
	if err != nil && limit != "" && m.retryAtOpenLimit(limit) && duckdb.IsOutOfMemory(err) {
		_ = os.Remove(tmpPath)
		if duckdb.IsTempSpaceExhausted(err) {
			// The seal would have spilled into the reserve. More memory
			// spills less: retry once at the open limit, from a fresh
			// database so the first attempt's spill is gone and the cap
			// is measured afresh (#144).
			m.logger.Warn("sealing segment reached its spill cap, retrying at the configured limit",
				"id", id, "seal_limit", limit, "limit", m.memoryLimit, "err", err)
			// Its reader closes first: nothing may have the files open
			// while the writer reopens (#209). Reads wait, and go to a
			// new reader once the writer is attached again.
			m.closeReader(seg)
			if rerr := seg.conn.Reopen(context.WithoutCancel(ctx)); rerr != nil {
				return rerr
			}
			m.readerReady(seg)
			if err := m.capSealSpill(ctx, seg); err != nil {
				return err
			}
		} else {
			// Very wide events (several KB each) can need more than the
			// seal limit; seal them under the segment's own limit instead.
			m.logger.Warn("sealing segment ran out of memory, retrying at the configured limit",
				"id", id, "seal_limit", limit, "limit", m.memoryLimit, "err", err)
		}
		if m.memoryLimit != "" {
			if err := seg.conn.SetMemoryLimit(ctx, m.memoryLimit); err != nil {
				return err
			}
		} else if err := seg.conn.ResetMemoryLimit(ctx); err != nil {
			return err
		}
		// The retry copies on one thread, whatever duckdb.seal_threads
		// says (#141): it already runs under a different limit, and a
		// seal that ran out of memory once is not given more threads.
		if err = seg.conn.ExportParquet(ctx, tmpPath, promoted...); err == nil {
			m.observeSealCopy(id, duckdb.SealExportOptions{}, duckdb.SealExportResult{CopyThreads: 1})
		}
	}
	if m.hooks.afterExport != nil {
		m.hooks.afterExport(id)
	}
	if err != nil {
		return err
	}
	tr.step("hash")
	sum, sz, err := hashAndSize(tmpPath)
	if err != nil {
		return err
	}
	tr.step("fsync")
	if err := fsyncFile(tmpPath); err != nil {
		return fmt.Errorf("fsync %s: %w", tmpPath, err)
	}
	sourcesJSON, err := json.Marshal(sources)
	if err != nil {
		return fmt.Errorf("encoding source_names: %w", err)
	}

	// From the rename on, the steps are short and must finish, and a
	// context error from the catalog write does not prove it did not
	// commit, so the loop's context no longer applies (#144).
	wctx := context.WithoutCancel(ctx)
	tr.step("rename")
	placed, err := m.placeParquet(tmpPath, finalPath)
	if errors.Is(err, errParquetExists) {
		// Never replaced (#229): an identical export finishes the seal;
		// any other file stays, and the segment's rows, new data, are
		// sealed late; an unreadable one goes to orphans/ and this seal's
		// Parquet takes its place.
		var verdict parquetVerdict
		verdict, err = m.parquetInTheWay(wctx, id, finalPath, sum)
		switch {
		case err != nil:
			return err
		case verdict == parquetIdentical:
			_ = os.Remove(tmpPath)
			out = sealDone
			m.logger.Info("sealed segment: an identical Parquet was already at its path", "id", id, "rows", rows, "path", finalPath)
			return nil
		case verdict == parquetForeign:
			handoff = leftoverJob{kind: jobLateSeal, id: id}
			out = sealHandedOff
			return errSealHandedOff
		}
		placed, err = m.placeParquet(tmpPath, finalPath)
	}
	if err != nil {
		return err
	}
	if err := fsyncDir(m.sealedDir); err != nil {
		m.rollbackParquet(id, finalPath, tmpPath, placed)
		return fmt.Errorf("fsync sealedDir: %w", err)
	}

	tr.step("catalog")
	err = m.catalog.MarkSegmentSealed(wctx, id, catalog.SealedSegmentUpdate{
		RowCount:       rows,
		SizeBytes:      sz,
		SizeCompressed: sz,
		LocalPath:      finalPath,
		ParquetSHA256:  sum,
		SourceNames:    string(sourcesJSON),
		TimeStart:      timeStart,
		TimeEnd:        timeEnd,
		Counts:         counts,
		SchemaVersion:  SchemaVersion2,
	})
	if m.hooks.markSealed != nil {
		err = m.hooks.markSealed(id, err)
	}
	if err != nil {
		row, rerr := m.getSegment(wctx, id)
		switch {
		case rerr != nil && !errors.Is(rerr, sql.ErrNoRows):
			m.logger.Warn("sealing segment: the catalog write failed and the row cannot be read; the seal is resolved on a later pass",
				"id", id, "path", finalPath, "err", err, "read_err", rerr)
			m.parkSeal(seg, unresolvedSeal{hash: sum, parquet: finalPath, tmp: tmpPath, placed: placed})
			out = sealParked
			return err
		case rerr == nil && row.State == catalog.StateSealed && row.ParquetSHA256.String == sum:
			m.logger.Info("sealing segment: the catalog write returned an error but committed", "id", id, "err", err)
		default:
			state := "no row"
			if rerr == nil {
				state = row.State
			}
			m.logger.Warn("sealing segment: the catalog write failed; removing the Parquet and putting the segment back",
				"id", id, "row_state", state, "err", err)
			m.rollbackParquet(id, finalPath, tmpPath, placed)
			if rerr != nil {
				if ierr := m.ensureCatalogRow(wctx, id, seg.timeStart, seg.timeEnd, seg.conn.Path()); ierr != nil {
					m.logger.Warn("re-inserting the catalog row of a segment whose seal failed", "id", id, "err", ierr)
				}
			}
			return err
		}
	}
	out = sealDone
	m.logger.Info("sealed segment",
		"id", id,
		"rows", rows,
		"bytes", sz,
		"path", finalPath,
		"duration", time.Since(start),
	)
	return nil
}

// sealEmpty finishes the seal of a segment with no rows: the catalog row
// goes first, and the files only once it is gone, so a failure never
// puts the segment back with its file unlinked (#144).
func (m *Manager) sealEmpty(ctx context.Context, seg *activeSegment) (sealOutcome, error) {
	wctx := context.WithoutCancel(ctx)
	err := m.deleteSegment(wctx, seg.id)
	if err != nil {
		_, rerr := m.getSegment(wctx, seg.id)
		switch {
		case errors.Is(rerr, sql.ErrNoRows):
			m.logger.Info("deleting an empty segment's row returned an error but committed", "id", seg.id, "err", err)
		case rerr != nil:
			m.logger.Warn("deleting an empty segment's row failed and the row cannot be read; resolved on a later pass",
				"id", seg.id, "err", err, "read_err", rerr)
			m.parkSeal(seg, unresolvedSeal{empty: true})
			return sealParked, err
		default:
			return sealFailed, fmt.Errorf("deleting empty segment %s: %w", seg.id, err)
		}
	}
	m.logger.Info("sealed empty segment", "id", seg.id)
	return sealDone, nil
}

func (m *Manager) getSegment(ctx context.Context, id string) (catalog.Segment, error) {
	if m.hooks.getSegment != nil {
		if err := m.hooks.getSegment(id); err != nil {
			return catalog.Segment{}, err
		}
	}
	return m.catalog.GetSegment(ctx, id)
}

func (m *Manager) deleteSegment(ctx context.Context, id string) error {
	del := func() error { return m.catalog.DeleteSegment(ctx, id) }
	if m.hooks.deleteSegment != nil {
		return m.hooks.deleteSegment(id, del)
	}
	return del()
}

// rollbackParquet takes a Parquet whose registration failed out of
// sealed/: renamed back to segments/tmp and removed, or unlinked in
// place if the rename fails, so a segment that takes writes again never
// has a Parquet beside it. Only the file this seal placed (placed) is
// touched: anything else at the path is left alone (#229).
func (m *Manager) rollbackParquet(id, finalPath, tmpPath string, placed os.FileInfo) {
	if st, err := os.Lstat(finalPath); err != nil || placed == nil || !os.SameFile(placed, st) {
		if err == nil {
			m.logger.Warn("rolling back a seal: the file at its Parquet's path is not the one it placed; leaving it",
				"id", id, "path", finalPath)
		}
		return
	}
	if err := os.Rename(finalPath, tmpPath); err != nil {
		if rerr := os.Remove(finalPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			m.logger.Warn("removing the Parquet of a seal that failed", "id", id, "path", finalPath, "err", rerr)
		}
		return
	}
	_ = os.Remove(tmpPath)
	_ = fsyncDir(m.sealedDir)
}

// preSealCheck reports whether the seal of seg, a bytes on disk, fits:
// free − reserved ≥ need + F. If not, it runs one retention pass and
// measures again; a seal that still does not fit is delayed with a
// warning (at most once per segment per 10 minutes) and counted.
func (m *Manager) preSealCheck(ctx context.Context, seg *activeSegment, a int64) bool {
	if m.disk == nil {
		return true
	}
	d := m.disk.SealFits(a)
	if !d.OK && m.retentionPass != nil {
		rctx, cancel := context.WithTimeout(ctx, retentionTimeout)
		if err := m.retentionPass(rctx); err != nil {
			m.logger.Warn("retention pass before a seal short of disk", "id", seg.id, "err", err)
		}
		cancel()
		d = m.disk.SealFits(a)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if d.OK {
		delete(m.delayed, seg.id)
		seg.delayedAt = time.Time{}
		return true
	}
	if seg.delayedAt.IsZero() {
		seg.delayedAt = m.now()
	}
	last, warned := m.delayed[seg.id]
	if now := time.Now(); !warned || now.Sub(last) >= delayWarnEvery {
		m.delayed[seg.id] = now
		m.logger.Warn("sealing delayed: not enough free disk",
			"id", seg.id, "need_bytes", d.Need, "free_bytes", d.Free, "reserved_bytes", d.Reserved, "reserve_bytes", d.Reserve)
	}
	if m.diskObs != nil {
		m.diskObs.ObserveSealDelayed("disk")
	}
	return false
}

// holdSealSpace reserves the seal's remaining need while it runs: its
// need less what it has already written, its spill folder's growth and
// the Parquet being written, which are already out of free space.
func (m *Manager) holdSealSpace(seg *activeSegment, sizes duckdb.FileSizes, tmpPath string) func() {
	if m.disk == nil {
		return func() {}
	}
	need := m.disk.SealNeed(sizes.Total())
	spill := duckdb.SpillDir(seg.conn.Path())
	return m.disk.Hold(func() int64 {
		written := max(0, duckdb.DirBytes(spill)-sizes.Spill)
		if st, err := os.Stat(tmpPath); err == nil {
			written += st.Size()
		}
		return need - written
	})
}

// capSealSpill caps the sealing database's spill at what the disk can
// give it without reaching the reserve (#144), from a fresh measurement.
// The cap counts the whole spill folder, and what is already spilled is
// already out of free space, so the cap is that plus the room left;
// DuckDB refuses a cap below what is already used.
func (m *Manager) capSealSpill(ctx context.Context, seg *activeSegment) error {
	if m.disk == nil {
		return nil
	}
	sizes := seg.conn.FileBytes()
	room := m.disk.TempCap(sizes.Files)
	if m.hooks.tempCap != nil {
		room = m.hooks.tempCap(seg.id, room)
	}
	return seg.conn.SetMaxTempDirectorySize(ctx, sizes.Spill+room)
}

// checkpointAtFreeze checkpoints the frozen writer's files (#209), so
// the reader attaches files with no WAL to replay, and reopens the
// writer, still frozen. DuckDB 1.5.6 reads every string of a block for
// each row a filter picks from rows the same instance wrote, which made
// a seal of 32KB events take twice as long; a new instance reads only
// the picked rows (#449). The freeze lets no new read run on the writer
// and the reader is not open yet, so the reopen waits only for rows a
// search was given before the freeze, for as long as that search takes
// to read them.
//
// A checkpoint that fails leaves the WAL for the reader to replay, and
// the writer as it is; one that invalidated the database reopens the
// writer too, which replays the WAL without checkpointing. Only a failed
// reopen fails the seal.
func (m *Manager) checkpointAtFreeze(ctx context.Context, seg *activeSegment) error {
	var err error
	invalidated := false
	if m.hooks.checkpointFrozen != nil {
		invalidated, err = m.hooks.checkpointFrozen(seg.id)
	}
	if err == nil {
		err = seg.conn.CheckpointFrozen(ctx)
		invalidated = duckdb.IsInvalidated(err)
	}
	if err == nil {
		if seg.conn.Path() == "" {
			return nil // a reopen would lose an in-memory segment
		}
		if rerr := seg.conn.Reopen(context.WithoutCancel(ctx)); rerr != nil {
			return fmt.Errorf("reopening segment %s after its checkpoint at freeze: %w", seg.id, rerr)
		}
		return nil
	}
	if ctx.Err() != nil {
		return err
	}
	if !invalidated {
		m.logger.Warn("checkpointing a segment at its seal's start failed; its reader replays the WAL",
			"id", seg.id, "wal_bytes", seg.conn.WALBytes(), "err", err)
		return nil
	}
	m.logger.Warn("checkpointing a segment at its seal's start invalidated it; reopening it",
		"id", seg.id, "wal_bytes", seg.conn.WALBytes(), "err", err)
	if rerr := seg.conn.Reopen(context.WithoutCancel(ctx)); rerr != nil {
		return fmt.Errorf("reopening segment %s after its checkpoint at freeze failed: %w", seg.id, rerr)
	}
	return nil
}

// finishSeal ends a successful seal. The segment is retired (#209): the
// queries that hold it (Lease) go on reading it through its reader, and
// the reaper closes the reader and removes the files once none does,
// which for one that none holds is right here. Its writer is closed now,
// without a checkpoint: the files are about to go, and a close that
// writes nothing does not disturb the reader. Once Close has begun the
// segment is closed and its files removed at once.
func (m *Manager) finishSeal(seg *activeSegment) {
	if m.hooks.beforeRetire != nil {
		m.hooks.beforeRetire(seg.id)
	}
	m.mu.Lock()
	delete(m.sealing, seg.id)
	delete(m.sealUnresolved, seg.id)
	delete(m.backoff, seg.id)
	delete(m.delayed, seg.id)
	delete(m.stores, seg.id)
	m.clearLateLocked(seg.id)
	retire := !m.closing
	if retire {
		seg.retiredAt = m.now()
		m.retired[seg.id] = seg
	}
	m.mu.Unlock()
	if err := seg.conn.DisableCheckpointOnShutdown(context.Background()); err != nil {
		// Its close may checkpoint: the reader goes first, and the
		// queries that hold the segment lose it (they report it gone).
		m.logger.Warn("turning a sealed segment's checkpoint on close off failed; closing it now, under the queries that read it",
			"id", seg.id, "err", err)
		retire = false
		m.mu.Lock()
		delete(m.retired, seg.id)
		m.mu.Unlock()
	}
	if !retire {
		m.closeReader(seg)
	}
	_ = seg.conn.Close()
	if !retire {
		m.removeSegmentFiles(seg.id, seg.conn.Path())
		m.mu.Lock()
		seg.setStateLocked(readerNone)
		m.mu.Unlock()
		return
	}
	m.reapRetired(false)
}

// handOff ends a seal by handing the segment's files, kept, to leftover
// job j (#229). The segment leaves m.sealing and its files are marked
// queued in the same critical section, so a Flush in between never
// opens them: it sees the segment sealing, or open refuses it.
func (m *Manager) handOff(seg *activeSegment, j leftoverJob) {
	m.closeReader(seg)
	_ = seg.conn.Close()
	if m.hooks.handOff != nil {
		m.hooks.handOff(seg.id)
	}
	m.mu.Lock()
	delete(m.sealing, seg.id)
	delete(m.sealUnresolved, seg.id)
	delete(m.backoff, seg.id)
	delete(m.delayed, seg.id)
	delete(m.stores, seg.id)
	m.clearLateLocked(seg.id)
	m.enqueueLocked(j)
	seg.setStateLocked(readerNone)
	m.mu.Unlock()
}

// parquetVerdict is what a seal does about a Parquet already at its
// path (#229).
type parquetVerdict int

const (
	// parquetIdentical: the file is this seal's export byte for byte
	// (same SHA-256); it is registered and the seal is done.
	parquetIdentical parquetVerdict = iota
	// parquetForeign: another readable Parquet, left in place and
	// registered when the segment's row is still active; the segment's
	// rows are new data and are sealed late.
	parquetForeign
	// parquetOrphaned: an unreadable file, moved to orphans/; the seal
	// places its own Parquet.
	parquetOrphaned
)

// parquetInTheWay decides what the seal of id, whose export hashes to
// sum, does about the file already at finalPath. Row counts say nothing
// here: placeParquet has just shown the file is not this seal's, so the
// segment's rows are never treated as a copy of it unless the bytes are
// the same.
func (m *Manager) parquetInTheWay(ctx context.Context, id, finalPath, sum string) (parquetVerdict, error) {
	row, rerr := m.sealRow(ctx, id)
	if rerr != nil && !errors.Is(rerr, sql.ErrNoRows) {
		return 0, fmt.Errorf("reading segment %s's catalog row: %w", id, rerr)
	}
	if rerr == nil && importedRow(row) {
		// An import took the id: neither Parquet can be registered under
		// it, so the segment's rows are sealed late (#418).
		return parquetForeign, nil
	}
	active := rerr == nil && row.State == catalog.StateActive
	existing, _, err := hashAndSize(finalPath)
	if err != nil {
		return 0, fmt.Errorf("hashing the Parquet already at %s: %w", finalPath, err)
	}
	if existing == sum {
		switch {
		case active:
			err = m.markSealedFromDisk(ctx, id, finalPath)
		case rerr != nil:
			err = m.registerSealedFromDisk(ctx, id, finalPath)
		}
		if err != nil {
			return 0, fmt.Errorf("registering the identical Parquet at %s: %w", finalPath, err)
		}
		return parquetIdentical, nil
	}
	if active {
		if err := m.markSealedFromDisk(ctx, id, finalPath); err != nil {
			if !errors.Is(err, errUnreadableParquet) {
				return 0, fmt.Errorf("registering the Parquet already at %s: %w", finalPath, err)
			}
			if oerr := m.orphanParquet(id, finalPath, err); oerr != nil {
				return 0, oerr
			}
			return parquetOrphaned, nil
		}
	}
	m.logger.Error("sealing segment: another Parquet is already at its path; leaving it and sealing the segment's rows late",
		"id", id, "path", finalPath, "row_registered", active)
	return parquetForeign, nil
}

// orphanParquet moves a Parquet that cannot be read or registered,
// found at path, to orphans/ under a name no earlier orphan has, so it
// neither blocks a seal nor stops a start (#229).
func (m *Manager) orphanParquet(id, path string, cause error) error {
	dest := filepath.Join(m.orphansDir, filepath.Base(path)+m.orphanSuffix([]string{path}))
	if err := os.Rename(path, dest); err != nil {
		return fmt.Errorf("moving the unreadable Parquet %s to orphans/: %w", path, err)
	}
	_ = fsyncDir(filepath.Dir(path))
	m.logger.Error("a Parquet at a segment's path cannot be read or registered; moved it to orphans/",
		"id", id, "path", path, "orphan", dest, "err", cause)
	return nil
}

// placeParquet moves the Parquet at tmp to final, never over a file
// already there (errParquetExists), and returns what it placed, for
// rollbackParquet. Only the seal loop writes segments/sealed/ and the
// data directory is locked against a second process (#234), so the
// check and the rename do not race; no hard link is needed, which some
// filesystems lack.
func (m *Manager) placeParquet(tmp, final string) (os.FileInfo, error) {
	if m.hooks.placeParquet != nil {
		m.hooks.placeParquet(final)
	}
	if _, err := os.Lstat(final); err == nil {
		return nil, fmt.Errorf("placing %s: %w", final, errParquetExists)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("checking %s: %w", final, err)
	}
	if err := os.Rename(tmp, final); err != nil {
		return nil, fmt.Errorf("renaming %s -> %s: %w", tmp, final, err)
	}
	st, err := os.Lstat(final)
	if err != nil {
		return nil, fmt.Errorf("checking %s: %w", final, err)
	}
	return st, nil
}

// sealRow reads id's catalog row for the seal's check (#229).
func (m *Manager) sealRow(ctx context.Context, id string) (catalog.Segment, error) {
	if m.hooks.sealRow != nil {
		if err := m.hooks.sealRow(id); err != nil {
			return catalog.Segment{}, err
		}
	}
	return m.catalog.GetSegment(ctx, id)
}

// failSeal puts a segment whose seal failed back: the partial Parquet
// goes, the database is reopened (dropping the export's settings, TEMP
// table and spill) and thawed, and the segment moves back to m.active
// with a backoff, capped at capLimit unless it takes writes again. At
// shutdown, or once Close has begun, it is closed instead; its rows are
// in its files for the next start.
func (m *Manager) failSeal(ctx context.Context, seg *activeSegment, tmpPath string, cause error) {
	_ = os.Remove(tmpPath)
	if ctx.Err() != nil || m.isClosing() {
		m.dropSealing(seg)
		return
	}
	m.recordFailure(seg.id, cause)
	if needsMemory(cause) {
		m.closeReader(seg)
		m.closeUnopened(seg, m.sealing, cause) // its reopen just failed (#443)
		return
	}
	m.reopenAndRestore(ctx, seg, m.sealing)
}

// reopenAndRestore reopens seg and moves it from the map from (sealing,
// reopenPending or sealUnresolved) back to m.active; a reopen that
// fails leaves it in m.reopenPending. It reports whether seg is back.
//
// A segment that takes the current window's writes again, after a failed
// seal on demand, gets its full memory limit; any other is capped as
// shrinkClosed does, and currentTarget lifts the cap if it takes writes
// later (#409).
func (m *Manager) reopenAndRestore(ctx context.Context, seg *activeSegment, from map[string]*activeSegment) bool {
	// Nothing may have the files open while the writer reopens (#209).
	m.closeReader(seg)
	wctx := context.WithoutCancel(ctx)
	err := error(nil)
	if m.hooks.beforeReopen != nil {
		err = m.hooks.beforeReopen(seg.id)
	}
	if err == nil {
		err = seg.conn.Reopen(wctx)
	}
	if needsMemory(err) {
		m.closeUnopened(seg, from, err)
		return false
	}
	if err != nil {
		m.mu.Lock()
		if m.closing {
			m.mu.Unlock()
			m.dropSealing(seg)
			return false
		}
		delete(from, seg.id)
		seg.reopenErr = err
		m.reopenPending[seg.id] = seg
		seg.setStateLocked(readerNone)
		m.mu.Unlock()
		m.logger.Warn("reopening a segment whose seal failed; its rows are hidden from search until it reopens",
			"id", seg.id, "err", err)
		return false
	}
	m.mu.Lock()
	target := m.isTargetLocked(seg, m.now().UTC())
	m.mu.Unlock()
	if target {
		if err := m.restoreMemoryLimit(wctx, seg); err != nil {
			m.logger.Warn("restoring the memory limit of a segment whose seal failed", "id", seg.id, "err", err)
			target = false // still capped; currentTarget tries again
		}
	} else if limit := m.capLimit(); limit != "" {
		if err := seg.conn.SetMemoryLimit(wctx, limit); err != nil {
			m.logger.Warn("capping a segment whose seal failed", "id", seg.id, "err", err)
		}
	}
	seg.conn.Thaw()
	m.holdMu.Lock()
	defer m.holdMu.Unlock()
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		m.dropSealing(seg)
		return false
	}
	delete(from, seg.id)
	seg.shrunk = !target
	seg.reopenErr = nil
	m.active[seg.id] = seg
	// Reads waiting while it sealed go back to its writer.
	seg.setStateLocked(readerNone)
	m.mu.Unlock()
	m.holdNew(wctx, seg)
	return true
}

// dropSealing closes seg and forgets it, for a seal ending at shutdown.
func (m *Manager) dropSealing(seg *activeSegment) {
	m.closeReader(seg)
	m.mu.Lock()
	delete(m.sealing, seg.id)
	delete(m.reopenPending, seg.id)
	delete(m.sealUnresolved, seg.id)
	seg.setStateLocked(readerNone)
	m.mu.Unlock()
	_ = seg.conn.Close()
}

func (m *Manager) isClosing() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closing
}

// sealBackoff keeps a failed segment out of SealableNow for a while.
type sealBackoff struct {
	failures int
	until    time.Time
	disk     bool
}

const (
	backoffMin = time.Minute
	backoffMax = 30 * time.Minute
)

func (m *Manager) recordFailure(id string, cause error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.backoff[id]
	if b == nil {
		b = &sealBackoff{}
		m.backoff[id] = b
	}
	b.failures++
	for _, set := range []map[string]*activeSegment{m.active, m.sealing, m.sealUnresolved} {
		if s := set[id]; s != nil {
			s.sealFailed = true
		}
	}
	d := backoffMin << min(b.failures-1, 5)
	if d > backoffMax {
		d = backoffMax
	}
	b.until = m.now().Add(d)
	b.disk = isDiskCause(cause)
	if needsMemory(cause) {
		return // closeUnopened logs it: the segment does not stay open (#443)
	}
	kind := "other"
	switch {
	case b.disk:
		kind = "disk"
	case duckdb.IsOutOfMemory(cause):
		kind = "memory"
	}
	m.logger.Warn("sealing segment failed; it stays open and searchable and is retried",
		"id", id, "cause", kind, "failures", b.failures, "retry_in", d, "err", cause)
}

// unresolvedSeal is a seal whose catalog write could not be confirmed.
type unresolvedSeal struct {
	seg     *activeSegment
	hash    string // the Parquet's hash; "" for an empty segment
	parquet string
	tmp     string
	empty   bool
	placed  os.FileInfo // the Parquet this seal placed, for the rollback
}

// parkSeal moves seg from m.sealing to m.sealUnresolved, frozen and
// open, until a later pass can read its catalog row. Its reader stays:
// nothing writes the files while it is parked (#209).
func (m *Manager) parkSeal(seg *activeSegment, u unresolvedSeal) {
	u.seg = seg
	m.mu.Lock()
	delete(m.sealing, seg.id)
	m.unresolved[seg.id] = u
	m.sealUnresolved[seg.id] = seg
	m.mu.Unlock()
}

// resolveSeals re-reads the row of each seal in m.sealUnresolved: one
// that committed is finished; anything else is rolled back and put
// back; one whose row still cannot be read waits for the next pass.
func (m *Manager) resolveSeals(ctx context.Context) {
	m.mu.Lock()
	var us []unresolvedSeal
	for _, u := range m.unresolved {
		us = append(us, u)
	}
	m.mu.Unlock()
	wctx := context.WithoutCancel(ctx)
	for _, u := range us {
		row, err := m.getSegment(wctx, u.seg.id)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			continue
		}
		committed := false
		state := "no row"
		if err == nil {
			state = row.State
		}
		if u.empty {
			committed = errors.Is(err, sql.ErrNoRows)
		} else {
			committed = err == nil && row.State == catalog.StateSealed && row.ParquetSHA256.String == u.hash
		}
		m.mu.Lock()
		delete(m.unresolved, u.seg.id)
		m.mu.Unlock()
		if committed {
			m.logger.Info("resolved a seal whose catalog write had failed: it committed", "id", u.seg.id)
			m.finishSeal(u.seg)
			continue
		}
		m.logger.Warn("resolved a seal whose catalog write had failed: rolling it back", "id", u.seg.id, "row_state", state)
		if !u.empty {
			m.rollbackParquet(u.seg.id, u.parquet, u.tmp, u.placed)
		}
		if errors.Is(err, sql.ErrNoRows) && !u.empty {
			if ierr := m.ensureCatalogRow(wctx, u.seg.id, u.seg.timeStart, u.seg.timeEnd, u.seg.conn.Path()); ierr != nil {
				m.logger.Warn("re-inserting the catalog row of a segment whose seal failed", "id", u.seg.id, "err", ierr)
			}
		}
		if m.isClosing() {
			m.dropSealing(u.seg)
			continue
		}
		m.recordFailure(u.seg.id, errors.New("catalog write did not commit"))
		m.reopenAndRestore(ctx, u.seg, m.sealUnresolved)
	}
}

// retryReopens retries the reopen of each segment in m.reopenPending.
func (m *Manager) retryReopens(ctx context.Context) {
	m.mu.Lock()
	var segs []*activeSegment
	for _, s := range m.reopenPending {
		segs = append(segs, s)
	}
	m.mu.Unlock()
	for _, s := range segs {
		if m.reopenAndRestore(ctx, s, m.reopenPending) {
			m.logger.Info("reopened a segment whose seal failed; it is searchable again", "id", s.id)
		}
	}
}

// isDiskCause reports whether a seal failed for lack of disk.
func isDiskCause(err error) bool {
	return err != nil && (duckdb.IsTempSpaceExhausted(err) || diskspace.IsFull(err))
}

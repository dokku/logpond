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
	"github.com/dokku/logpond/internal/limits"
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
)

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
	// to the current segment instead (#208).
	m.mu.Lock()
	if cur, still := m.active[id]; !still || cur != seg || m.closing {
		m.mu.Unlock()
		return nil
	}
	delete(m.active, id)
	delete(m.held, seg)
	m.sealing[id] = seg
	m.mu.Unlock()

	start := time.Now()
	tmpPath := filepath.Join(m.tmpDir, "segment-"+id+".parquet.tmp")
	finalPath := filepath.Join(m.sealedDir, "segment-"+id+".parquet")
	release := m.holdSealSpace(seg, sizes, tmpPath)
	// tr times the steps below in soaksample builds (#129) and does
	// nothing otherwise.
	tr := newSealTrace(m.logger, id)
	out := sealFailed
	defer func() {
		release()
		switch out {
		case sealDone:
			tr.step("close")
			m.finishSeal(seg)
		case sealFailed:
			m.failSeal(ctx, seg, tmpPath, err)
		}
		tr.done(err)
		d := time.Since(start)
		if m.sealObs != nil {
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
	_ = os.Remove(tmpPath)

	tr.step("hold_checkpoints")
	defer m.holdCheckpoints(ctx)()
	promoted := m.promoted.Snapshot().Fields()
	limit := m.sealLimitFor()
	if limit != "" {
		if err := seg.conn.SetMemoryLimit(ctx, limit); err != nil {
			return err
		}
	}
	if err := m.capSealSpill(ctx, seg); err != nil {
		return err
	}
	tr.step("export")
	err = seg.conn.ExportParquet(ctx, tmpPath, promoted...)
	if err != nil && limit != "" && m.retryAtOpenLimit(limit) && duckdb.IsOutOfMemory(err) {
		_ = os.Remove(tmpPath)
		if duckdb.IsTempSpaceExhausted(err) {
			// The seal would have spilled into the reserve. More memory
			// spills less: retry once at the open limit, from a fresh
			// database so the first attempt's spill is gone and the cap
			// is measured afresh (#144).
			m.logger.Warn("sealing segment reached its spill cap, retrying at the configured limit",
				"id", id, "seal_limit", limit, "limit", m.memoryLimit, "err", err)
			if rerr := seg.conn.Reopen(context.WithoutCancel(ctx)); rerr != nil {
				return rerr
			}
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
		err = seg.conn.ExportParquet(ctx, tmpPath, promoted...)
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
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("renaming %s -> %s: %w", tmpPath, finalPath, err)
	}
	if err := fsyncDir(m.sealedDir); err != nil {
		m.rollbackParquet(id, finalPath, tmpPath)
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
			m.parkSeal(seg, unresolvedSeal{hash: sum, parquet: finalPath, tmp: tmpPath})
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
			m.rollbackParquet(id, finalPath, tmpPath)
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
// has a Parquet beside it.
func (m *Manager) rollbackParquet(id, finalPath, tmpPath string) {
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
		return true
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
	return seg.conn.SetMaxTempDirectorySize(ctx, limits.FormatDuckDB(sizes.Spill+room))
}

// finishSeal ends a successful seal: the connection is closed and the
// files removed through the tombstone.
func (m *Manager) finishSeal(seg *activeSegment) {
	_ = seg.conn.Close()
	m.removeSegmentFiles(seg.id, seg.conn.Path())
	m.mu.Lock()
	delete(m.sealing, seg.id)
	delete(m.sealUnresolved, seg.id)
	delete(m.backoff, seg.id)
	delete(m.delayed, seg.id)
	m.mu.Unlock()
}

// failSeal puts a segment whose seal failed back: the partial Parquet
// goes, the database is reopened (dropping the export's settings, TEMP
// table and spill), capped at capLimit and thawed, and the segment moves
// back to m.active with a backoff. At shutdown, or once Close has
// begun, it is closed instead; its rows are in its files for the next
// start.
func (m *Manager) failSeal(ctx context.Context, seg *activeSegment, tmpPath string, cause error) {
	_ = os.Remove(tmpPath)
	if ctx.Err() != nil || m.isClosing() {
		m.dropSealing(seg)
		return
	}
	m.recordFailure(seg.id, cause)
	m.reopenAndRestore(ctx, seg, m.sealing)
}

// reopenAndRestore reopens seg and moves it from the map from (sealing,
// reopenPending or sealUnresolved) back to m.active; a reopen that
// fails leaves it in m.reopenPending. It reports whether seg is back.
func (m *Manager) reopenAndRestore(ctx context.Context, seg *activeSegment, from map[string]*activeSegment) bool {
	wctx := context.WithoutCancel(ctx)
	err := error(nil)
	if m.hooks.beforeReopen != nil {
		err = m.hooks.beforeReopen(seg.id)
	}
	if err == nil {
		err = seg.conn.Reopen(wctx)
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
		m.mu.Unlock()
		m.logger.Warn("reopening a segment whose seal failed; its rows are hidden from search until it reopens",
			"id", seg.id, "err", err)
		return false
	}
	if limit := m.capLimit(); limit != "" {
		if err := seg.conn.SetMemoryLimit(wctx, limit); err != nil {
			m.logger.Warn("capping a segment whose seal failed", "id", seg.id, "err", err)
		}
	}
	seg.conn.Thaw()
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		m.dropSealing(seg)
		return false
	}
	delete(from, seg.id)
	seg.shrunk = true
	seg.reopenErr = nil
	m.active[seg.id] = seg
	m.mu.Unlock()
	return true
}

// dropSealing closes seg and forgets it, for a seal ending at shutdown.
func (m *Manager) dropSealing(seg *activeSegment) {
	m.mu.Lock()
	delete(m.sealing, seg.id)
	delete(m.reopenPending, seg.id)
	delete(m.sealUnresolved, seg.id)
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
	d := backoffMin << min(b.failures-1, 5)
	if d > backoffMax {
		d = backoffMax
	}
	b.until = m.now().Add(d)
	b.disk = isDiskCause(cause)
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
}

// parkSeal moves seg from m.sealing to m.sealUnresolved, frozen and
// open, until a later pass can read its catalog row.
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
			m.rollbackParquet(u.seg.id, u.parquet, u.tmp)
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

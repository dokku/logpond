package segments

import (
	"context"
	"database/sql"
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

// The leftover queue (#144). Recovery at startup only renames,
// registers and reopens; whatever opens a leftover file (a copy check,
// a late seal) is queued and run later by the seal loop, one job per
// turn after the seal pass, so ingest is accepted at once and a large
// restored backup cannot hold up startup.

type jobKind int

const (
	// jobCopyCheck counts a window's leftover A and B and compares them
	// with the window's copy: its Parquet, or its row's row_count.
	jobCopyCheck jobKind = iota
	// jobLateSeal reserves a window's leftover A and B as late files.
	jobLateSeal
	// jobSealReserved seals one reserved late file into its own Parquet.
	jobSealReserved
)

func (k jobKind) String() string {
	switch k {
	case jobCopyCheck:
		return "copy_check"
	case jobLateSeal:
		return "late_seal"
	default:
		return "seal_reserved"
	}
}

// leftoverJob is one queued job.
type leftoverJob struct {
	kind jobKind
	// id is the window id; lid and path the reserved late file, for
	// jobSealReserved.
	id   string
	lid  string
	path string
	// The copy check's reference: the window's Parquet, or (parquet "")
	// the row's row_count.
	parquet  string
	rowCount int64

	failures  int
	notBefore time.Time
}

// errQueued refuses to open a window whose files a leftover job owns.
// The Flush is retried; the job runs at the next seal pass.
var errQueued = errors.New("its leftover files are queued for recovery")

// errJobDelayed is a job that did not start for lack of disk.
var errJobDelayed = errors.New("leftover job delayed: not enough free disk")

// jobCloseWait is how long Close waits for a running job. A fold cannot
// be interrupted (DuckDB replays and checkpoints to the end), so a
// multi-gigabyte WAL could otherwise hold shutdown past the container's
// stop timeout.
var jobCloseWait = 20 * time.Second

// enqueue adds j to the queue.
func (m *Manager) enqueue(j leftoverJob) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queue = append(m.queue, j)
	m.queued[j.id] = true
}

// QueueLen is the number of queued leftover jobs.
func (m *Manager) QueueLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.queue)
}

// RunQueueOnce runs at most one queued job: not while Close has begun,
// recovery actions are deferred, or a closed window is sealable or
// delayed (the seal pass finishes it first). It reports whether a job
// ran.
func (m *Manager) RunQueueOnce(ctx context.Context) bool {
	return m.runQueueOnce(ctx, true)
}

// runQueueOnce is RunQueueOnce; behind false skips the wait for closed
// windows, for tests.
func (m *Manager) runQueueOnce(ctx context.Context, behind bool) bool {
	if ctx.Err() != nil {
		return false
	}
	m.mu.Lock()
	if m.closing || m.stopping || len(m.queue) == 0 || len(m.deferred) > 0 || len(m.openPending) > 0 || (behind && len(m.delayed) > 0) {
		m.mu.Unlock()
		return false
	}
	m.mu.Unlock()
	if behind && len(m.SealableNow()) > 0 {
		return false
	}
	now := m.now()
	m.mu.Lock()
	idx := -1
	for i, j := range m.queue {
		if !now.Before(j.notBefore) {
			idx = i
			break
		}
	}
	if idx < 0 {
		m.mu.Unlock()
		return false
	}
	// Close may have begun since the first check; a job started now
	// would not be waited for (#219 review).
	if m.closing || m.stopping {
		m.mu.Unlock()
		return false
	}
	j := m.queue[idx]
	m.queue = append(m.queue[:idx:idx], m.queue[idx+1:]...)
	jctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	m.jobMu.Lock()
	m.jobStop, m.jobDone = cancel, done
	m.jobMu.Unlock()
	m.mu.Unlock()

	// The job runs in its own goroutine so the seal loop returns on
	// shutdown while an uninterruptible fold goes on; Close then waits
	// for it at most jobCloseWait (#219 review).
	go func() {
		defer close(done)
		defer cancel()
		if m.hooks.queueJob != nil {
			m.hooks.queueJob(j)
		}
		release := m.holdCheckpoints(context.WithoutCancel(jctx))
		err := m.runJob(jctx, j)
		release()
		m.finishJob(j, err)
		m.jobMu.Lock()
		if m.jobDone == done {
			m.jobStop, m.jobDone = nil, nil
		}
		m.jobMu.Unlock()
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	return true
}

// finishJob puts a failed or delayed job back with its back-off, and
// otherwise clears its window from m.queued once no job for it remains.
func (m *Manager) finishJob(j leftoverJob, err error) {
	if err != nil {
		if errors.Is(err, errJobDelayed) {
			j.notBefore = m.now().Add(backoffMin)
		} else {
			j.failures++
			d := backoffMin << min(j.failures-1, 5)
			j.notBefore = m.now().Add(min(d, backoffMax))
			m.logger.Warn("recovery: a leftover job failed; its files are left in place and it is retried",
				"job", j.kind.String(), "id", j.id, "late_id", j.lid, "retry_in", min(d, backoffMax), "err", err)
		}
		m.mu.Lock()
		m.queue = append(m.queue, j)
		m.mu.Unlock()
		return
	}
	m.mu.Lock()
	still := false
	for _, q := range m.queue {
		if q.id == j.id {
			still = true
		}
	}
	if !still {
		delete(m.queued, j.id)
	}
	m.mu.Unlock()
}

// stopJobs stops the queue for Close: no job starts from now on, and a
// running one is cancelled and waited for, at most jobCloseWait.
func (m *Manager) stopJobs() {
	m.mu.Lock()
	m.stopping = true
	m.mu.Unlock()
	m.jobMu.Lock()
	stop, done := m.jobStop, m.jobDone
	m.jobMu.Unlock()
	if stop == nil {
		return
	}
	stop()
	select {
	case <-done:
	case <-time.After(jobCloseWait):
		m.logger.Warn("closing: a leftover job is still running (a WAL fold cannot be interrupted); exiting without it, and the next start runs it again",
			"waited", jobCloseWait)
	}
}

func (m *Manager) runJob(ctx context.Context, j leftoverJob) error {
	if j.kind != jobSealReserved {
		m.mu.Lock()
		_, live := m.active[j.id]
		m.mu.Unlock()
		if live {
			// Open refuses a queued id, so this is a backstop: never fold
			// or rename a file a live connection holds.
			m.logger.Warn("recovery: dropping a leftover job for a window that is open", "job", j.kind.String(), "id", j.id)
			return nil
		}
	}
	switch j.kind {
	case jobCopyCheck:
		return m.copyCheck(ctx, j)
	case jobLateSeal:
		return m.reserveLate(ctx, j.id)
	default:
		return m.sealReserved(ctx, j)
	}
}

// privateOptions sets up a job's private DuckDB instance: its own spill
// folder in segments/tmp (removed by the next start's sweep after a
// crash), a spill cap at the free space above the reserve, and the seal
// memory limit.
// own is the bytes the job itself holds, which its spill may use: they
// are added back, so the cap is free − F − the other reservations.
func (m *Manager) privateOptions(name string, own int64) duckdb.PrivateOptions {
	o := duckdb.PrivateOptions{TempDir: filepath.Join(m.tmpDir, name+".spill"), MemoryLimit: m.sealLimitFor()}
	if m.disk != nil {
		s := m.disk.Sample()
		o.MaxTempDirectorySize = limits.FormatDuckDB(max(64<<20, s.Free-(s.Reserved-own)-s.Reserve))
	}
	return o
}

// admitWALs checks that the job's WALs fit above the reserve and holds
// them; the fold or the count replays them.
func (m *Manager) admitWALs(paths ...string) (func(), error) {
	var wal int64
	for _, p := range paths {
		if st, err := os.Stat(p + ".wal"); err == nil {
			wal += st.Size()
		}
	}
	if m.disk == nil {
		return func() {}, nil
	}
	s := m.disk.Sample()
	if s.Level == diskspace.LevelFlood || s.Free-s.Reserved < s.Reserve+wal {
		return nil, errJobDelayed
	}
	return m.disk.HoldBytes(wal), nil
}

// copyCheck counts the window's leftover files and compares them with
// the window's copy: equal to A + B, they are copies and go through
// the tombstone; equal to A alone, an older Logpond sealed A, so B is
// reserved for a late seal and A goes; otherwise, against a Parquet the
// files move to orphans/, and against an archived or rehydrated row
// both are sealed late.
func (m *Manager) copyCheck(ctx context.Context, j leftoverJob) error {
	a := filepath.Join(m.activeDir, j.id+".duckdb")
	paths := duckdb.FilePaths(a)
	release, err := m.admitWALs(paths[0], paths[2])
	if err != nil {
		return err
	}
	defer release()
	o := m.privateOptions(j.id+".count", 0)
	defer func() { _ = os.RemoveAll(o.TempDir) }()
	counts, err := duckdb.CountFiles(ctx, []string{paths[0], paths[2]}, o)
	if err != nil {
		return err
	}
	ref := j.rowCount
	if j.parquet != "" {
		if ref, _, _, _, err = inspectParquet(ctx, j.parquet); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	switch {
	case counts[0]+counts[1] == ref:
		m.logger.Info("recovery: a window's leftover files are copies of its sealed rows; removing them",
			"id", j.id, "rows", ref)
		m.removeSegmentFiles(j.id, a)
		return nil
	case counts[0] == ref:
		m.logger.Info("recovery: a window's leftover first file is a copy of its sealed rows; sealing its second file late",
			"id", j.id, "rows", ref, "second_file_rows", counts[1])
		if err := m.reserveOne(ctx, j.id, paths[2]); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		m.removeSegmentFiles(j.id, a)
		return nil
	case j.parquet != "":
		if m.hooks.orphaned != nil {
			m.hooks.orphaned(j.id)
		}
		m.logger.Warn("recovery: a window's leftover files do not match its Parquet; moving them to orphans/",
			"id", j.id, "parquet_rows", ref, "first_file_rows", counts[0], "second_file_rows", counts[1])
		// The spill folder holds nothing to keep, and renaming it onto an
		// earlier orphan's would fail every retry (#219 review).
		_ = os.RemoveAll(duckdb.SpillDir(a))
		suffix := m.orphanSuffix(paths)
		for _, p := range paths {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := os.Stat(p); err != nil {
				continue
			}
			if err := os.Rename(p, filepath.Join(m.orphansDir, filepath.Base(p)+suffix)); err != nil {
				return fmt.Errorf("orphaning %s: %w", p, err)
			}
		}
		return nil
	default:
		m.logger.Warn("recovery: a window's leftover files do not match its archived copy; sealing them late (search may show rows twice if they are an older copy)",
			"id", j.id, "row_count", ref, "first_file_rows", counts[0], "second_file_rows", counts[1])
		return m.reserveLate(ctx, j.id)
	}
}

// reserveLate reserves window id's leftover B, then its A, as late
// files, and queues each for its late seal. A crash between the two
// renames leaves A, which the next start classifies again.
func (m *Manager) reserveLate(ctx context.Context, id string) error {
	a := filepath.Join(m.activeDir, id+".duckdb")
	for _, p := range []string{a + ".b", a} {
		if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.reserveOne(ctx, id, p); err != nil {
			return err
		}
	}
	_ = os.RemoveAll(duckdb.SpillDir(a))
	return nil
}

// reserveOne folds the file at path, renames it to the window's next
// free late id and queues its late seal.
func (m *Manager) reserveOne(ctx context.Context, id, path string) error {
	release, err := m.admitWALs(path)
	if err != nil {
		return err
	}
	defer release()
	known, err := m.knownSegmentIDs(context.WithoutCancel(ctx))
	if err != nil {
		return err
	}
	sealed, err := scanIDs(m.sealedDir, ".parquet", "segment-", isSealedID)
	if err != nil {
		return err
	}
	pending, err := m.pendingLateFiles()
	if err != nil {
		return err
	}
	lid, err := m.reserveLateFile(ctx, id, path, known, sealed, pending)
	if err != nil {
		return err
	}
	m.enqueue(leftoverJob{kind: jobSealReserved, id: id, lid: lid, path: filepath.Join(m.activeDir, lid+".duckdb.b")})
	return nil
}

// sealReserved seals a reserved late file. It is admitted like a
// rehydrate: its need, LateSealFactor × the file's size, must fit above
// the reserve beside the pending seal and the open window's end, and is
// held while it runs.
func (m *Manager) sealReserved(ctx context.Context, j leftoverJob) error {
	// Sealed only when the row is not there: a row means an earlier run
	// committed, and any other read error could hide one whose Parquet
	// the seal would replace (#219 review).
	switch _, err := m.getSegment(context.WithoutCancel(ctx), j.lid); {
	case err == nil:
		m.removeLateFile(j.lid, j.path)
		return nil
	case !errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("reading %s's catalog row: %w", j.lid, err)
	}
	var size int64
	for _, p := range []string{j.path, j.path + ".wal"} {
		if st, err := os.Stat(p); err == nil {
			size += st.Size()
		}
	}
	if _, err := os.Stat(j.path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	need := diskspace.LateSealFactor * size
	if m.disk != nil {
		d := m.disk.JobFits(need)
		if !d.OK {
			m.logger.Warn("sealing delayed: not enough free disk",
				"id", j.id, "late_id", j.lid, "need_bytes", need, "free_bytes", d.Free, "reserved_bytes", d.Reserved, "reserve_bytes", d.Reserve)
			if m.diskObs != nil {
				m.diskObs.ObserveSealDelayed("disk")
			}
			return errJobDelayed
		}
		defer m.disk.HoldBytes(need)()
	}
	ok, err := m.sealLate(ctx, j.lid, j.path, m.privateOptions(j.lid+".late", need))
	if err != nil {
		return err
	}
	if ok {
		m.logger.Info("recovery: sealed a leftover file late", "id", j.id, "late_id", j.lid)
		if m.hooks.lateSealed != nil {
			m.hooks.lateSealed(j.lid)
		}
	}
	if err := ctx.Err(); err != nil {
		// The next start finds the late row and removes the file.
		return err
	}
	m.removeLateFile(j.lid, j.path)
	return nil
}

// hasActiveRow reports whether known says id's row is active.
func hasActiveRow(known map[string]string, id string) bool {
	return known[id] == catalog.StateActive
}

// orphanSuffix is "" when none of paths' names is taken in orphans/,
// and otherwise a timestamp suffix, the same for every file of the set,
// so an earlier orphan of the same name is never overwritten (#219
// review).
func (m *Manager) orphanSuffix(paths []string) string {
	for _, p := range paths {
		if _, err := os.Lstat(filepath.Join(m.orphansDir, filepath.Base(p))); err == nil {
			return "." + m.now().UTC().Format("20060102T150405.000000000")
		}
	}
	return ""
}

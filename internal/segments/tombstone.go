package segments

import (
	"errors"
	"os"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The tombstone (#144). A sealed segment's files are removed by first
// renaming A to <id>.duckdb.removing, then removing B's WAL, B, A's WAL
// and the spill folder, and the tombstone last, only once all of those
// are gone. A crash part way leaves the tombstone, which recovery
// finishes, so it never leaves A or B alone next to the Parquet, where
// it would read as an older Logpond's leftover.

const tombstoneSuffix = ".removing"

// removalWarnEvery is how often a removal that cannot finish is warned
// about again.
const removalWarnEvery = 10 * time.Minute

// tombstonePath is the tombstone of the segment whose A is path.
func tombstonePath(path string) string { return path + tombstoneSuffix }

// sealRemovalOrder is what goes after A is renamed to its tombstone:
// B's WAL, B, A's WAL, the spill folder, and the tombstone last.
func sealRemovalOrder(path string) []string {
	p := duckdb.FilePaths(path)
	return []string{p[3], p[2], p[1], duckdb.SpillDir(path), tombstonePath(path)}
}

// removeSegmentFiles removes a sealed segment's files through the
// tombstone. A rename that fails leaves every file, which the next
// start's recovery checks against the Parquet.
//
// When A is already gone (ErrNotExist) it goes on to remove B without a
// tombstone in place. That is safe because every caller has already
// shown B is not needed: a seal's rows from both files are in its
// Parquet, the copy check found both files' rows in the window's copy,
// or it reserved B as a late file first. A caller that has not must not
// use it.
func (m *Manager) removeSegmentFiles(id, path string) {
	if err := os.Rename(path, tombstonePath(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
		m.logger.Warn("removing a sealed segment's files: renaming its database to the tombstone failed; the next start checks them against the Parquet",
			"id", id, "path", path, "err", err)
		return
	}
	_ = fsyncDir(m.activeDir)
	m.finishTombstone(id, path)
}

// finishTombstone removes the files a tombstone stands for and then the
// tombstone. It reports whether everything is gone; if not, the id is
// kept in m.removals, warned about at most every 10 minutes, and retried
// by the seal loop.
func (m *Manager) finishTombstone(id, path string) bool {
	ok := true
	var firstErr error
	for _, p := range sealRemovalOrder(path) {
		if !ok {
			break
		}
		var err error
		if p == duckdb.SpillDir(path) {
			err = os.RemoveAll(p)
		} else {
			err = os.Remove(p)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			ok = false
			firstErr = err
		}
	}
	m.mu.Lock()
	defer func() {
		n := len(m.removals)
		m.mu.Unlock()
		if m.diskObs != nil {
			m.diskObs.ObserveRemovalsPending(n)
		}
	}()
	if ok {
		delete(m.removals, id)
		return true
	}
	r, seen := m.removals[id]
	if !seen || time.Since(r.warned) >= removalWarnEvery {
		m.logger.Warn("could not finish removing a sealed segment's files; their disk space is held until they go, and the removal is retried",
			"id", id, "tombstone", tombstonePath(path), "err", firstErr)
		r.warned = time.Now()
	}
	r.path = path
	m.removals[id] = r
	return false
}

type pendingRemoval struct {
	path   string
	warned time.Time
}

// retryRemovals retries every unfinished tombstone.
func (m *Manager) retryRemovals() {
	m.mu.Lock()
	todo := map[string]string{}
	for id, r := range m.removals {
		todo[id] = r.path
	}
	m.mu.Unlock()
	for id, path := range todo {
		m.finishTombstone(id, path)
	}
}

// tombstoneID returns the id of a tombstone file name, or "".
func tombstoneID(name string) string {
	if !strings.HasSuffix(name, ".duckdb"+tombstoneSuffix) {
		return ""
	}
	return strings.TrimSuffix(name, ".duckdb"+tombstoneSuffix)
}

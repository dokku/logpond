package segments

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Recovery on a full disk (#144). A catalog write at startup that fails
// for lack of disk is deferred instead of stopping startup, and so is a
// reopen; the seal pass retries them before it seals anything, and
// while any remain the disk level is flood.

type deferKind int

const (
	deferInsertActive deferKind = iota
	deferMarkSealed
	deferRegisterSealed
	deferMarkLost
	deferMarkActive
)

func (k deferKind) String() string {
	switch k {
	case deferInsertActive:
		return "insert_active_row"
	case deferMarkSealed:
		return "mark_sealed"
	case deferRegisterSealed:
		return "register_sealed"
	case deferMarkActive:
		return "mark_active"
	default:
		return "mark_lost"
	}
}

type deferredAction struct {
	kind deferKind
	id   string
	path string
}

func (m *Manager) deferAction(a deferredAction, err error) {
	m.logger.Warn("recovery: a catalog write failed on a full disk; it is retried once space frees, and ingest is paused meanwhile",
		"action", a.kind.String(), "id", a.id, "err", err)
	m.mu.Lock()
	m.deferred = append(m.deferred, a)
	m.mu.Unlock()
}

func (m *Manager) runDeferred(ctx context.Context, a deferredAction) error {
	switch a.kind {
	case deferInsertActive:
		start, err := ParseSealedID(a.id)
		if err != nil {
			return err
		}
		err = m.ensureCatalogRow(ctx, a.id, start, start.Add(m.window), a.path)
		if errors.Is(err, errIDTaken) {
			// Its seal finds the row and seals the files late instead.
			m.logger.Warn("recovery: an import took the id of an open segment while its catalog row waited for disk; search finds its events once it has sealed under a new id",
				"id", a.id)
			return nil
		}
		return err
	case deferMarkSealed:
		err := m.markSealedFromDisk(ctx, a.id, a.path)
		if errors.Is(err, catalog.ErrNotActive) {
			return nil
		}
		return err
	case deferRegisterSealed:
		if row, err := m.catalog.GetSegment(ctx, a.id); err == nil {
			if importedRow(row) {
				// The import came while the row waited for disk.
				m.logImportedParquet(a.id, a.path)
			}
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		return m.registerSealedFromDisk(ctx, a.id, a.path)
	case deferMarkActive:
		return m.catalog.UpdateSegmentState(ctx, a.id, catalog.StateActive)
	default:
		return m.catalog.UpdateSegmentState(ctx, a.id, catalog.StateLost)
	}
}

// retryDeferred retries the deferred catalog writes, then the deferred
// reopens. It reports whether none remain.
func (m *Manager) retryDeferred(ctx context.Context) bool {
	m.mu.Lock()
	todo := m.deferred
	m.deferred = nil
	m.mu.Unlock()
	wctx := context.WithoutCancel(ctx)
	var left []deferredAction
	for _, a := range todo {
		if err := m.runDeferred(wctx, a); err != nil {
			var oom *InspectOutOfMemoryError
			switch {
			case errors.As(err, &oom):
				// It stays queued, so seals and the job queue wait and
				// ingest stays paused until it succeeds (#255).
				m.logger.Error("recovery: a deferred catalog write could not check its sealed parquet in memory; seals wait and ingest stays paused until it can. Restart Logpond, raising memory_limits.sealed_reads if startup's check runs out too, or move a damaged file out of segments/sealed/ and restart",
					"action", a.kind.String(), "id", a.id, "path", oom.Path, "memory_limit_bytes", oom.MemoryLimit, "err", err)
			case !diskspace.IsFull(err):
				m.logger.Warn("recovery: retrying a deferred catalog write failed", "action", a.kind.String(), "id", a.id, "err", err)
			}
			left = append(left, a)
			continue
		}
		m.logger.Info("recovery: finished a catalog write deferred for a full disk", "action", a.kind.String(), "id", a.id)
	}
	m.mu.Lock()
	m.deferred = append(left, m.deferred...)
	insertPending := map[string]bool{}
	for _, a := range m.deferred {
		if a.kind == deferInsertActive || a.kind == deferMarkActive {
			insertPending[a.id] = true
		}
	}
	opens := make(map[string]string, len(m.openPending))
	for id := range m.openPending {
		opens[id] = ""
	}
	m.mu.Unlock()
	for _, id := range m.openOrder(opens) {
		if ctx.Err() != nil {
			break
		}
		if m.waitForRoom(id) {
			continue
		}
		if _, err := m.open(wctx, id, !insertPending[id]); err != nil {
			m.logger.Debug("recovery: a deferred reopen failed again", "id", id, "err", err)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.deferred) == 0 && len(m.openPending) == 0
}

// Deferred is the number of recovery actions waiting for free space.
func (m *Manager) Deferred() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.deferred) + len(m.openPending)
}

// sweep moves lone WALs to orphans/ and removes scratch: the spill
// folder of an id with no files, an interrupted seal's parts in the
// spill folder of an id with files, and every partial Parquet and
// private spill folder in segments/tmp. A lone WAL can hold rows, so it is kept.
func (m *Manager) sweep() {
	entries, err := os.ReadDir(m.activeDir)
	if err != nil {
		m.logger.Warn("recovery: reading the active folder for the sweep", "err", err)
		return
	}
	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name()] = true
	}
	hasFiles := func(id string) bool {
		if names[id+".duckdb"] || names[id+".duckdb.b"] || names[id+".duckdb"+tombstoneSuffix] {
			return true
		}
		for n := range names {
			if strings.HasPrefix(n, id+lateMarker) && strings.HasSuffix(n, ".duckdb.b") {
				return true
			}
		}
		return false
	}
	for _, e := range entries {
		name := e.Name()
		path := filepath.Join(m.activeDir, name)
		if file, ok := duckdb.IsReplayMarker(name); ok {
			if !names[file] {
				_ = os.Remove(path) // its segment is gone (#443)
			}
			continue
		}
		switch {
		case e.IsDir() && strings.HasSuffix(name, ".duckdb.tmp"):
			id := strings.TrimSuffix(name, ".duckdb.tmp")
			if hasFiles(id) {
				// Only an interrupted seal's parts (#162): the rest may be
				// the spill of the WAL replay that opened the segment.
				parts := filepath.Join(path, duckdb.SealPartsDir)
				if _, err := os.Stat(parts); err == nil {
					if err := os.RemoveAll(parts); err == nil {
						m.logger.Info("recovery: removed the parts of an interrupted seal", "path", parts)
					}
				}
				continue
			}
			if err := os.RemoveAll(path); err == nil {
				m.logger.Info("recovery: removed a spill folder with no segment", "path", path)
			}
		case !e.IsDir() && (strings.HasSuffix(name, ".duckdb.wal") || strings.HasSuffix(name, ".duckdb.b.wal")):
			base := strings.TrimSuffix(strings.TrimSuffix(name, ".wal"), ".b")
			base = strings.TrimSuffix(base, ".duckdb")
			if isLateID(base) {
				// A reserved late file (B), or a live late segment (A
				// and B) whose reopen may have been deferred (#229).
				if names[base+".duckdb.b"] || names[base+".duckdb"] {
					continue
				}
			} else if !isSegmentID(base) || hasFiles(base) {
				continue
			}
			dest := filepath.Join(m.orphansDir, name+m.orphanSuffix([]string{path}))
			if err := os.Rename(path, dest); err != nil {
				m.logger.Warn("recovery: moving a WAL with no database file to orphans/", "path", path, "err", err)
				continue
			}
			m.logger.Warn("recovery: moved a WAL with no database file to orphans/; it may hold rows", "path", path, "orphan", dest)
		}
	}
	tmp, err := os.ReadDir(m.tmpDir)
	if err != nil {
		return
	}
	for _, e := range tmp {
		name := e.Name()
		if !strings.HasSuffix(name, ".parquet.tmp") && !strings.HasSuffix(name, ".spill") {
			continue
		}
		path := filepath.Join(m.tmpDir, name)
		if err := os.RemoveAll(path); err == nil {
			m.logger.Info("recovery: removed scratch left by an interrupted seal", "path", path)
		}
	}
}

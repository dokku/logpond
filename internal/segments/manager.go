// Package segments implements the active-segment write path and the
// sealing lifecycle described in PRD §7.2. The Manager keeps one open
// DuckDB file per UTC time window, routes flushed events into the right
// window, and a background goroutine seals closed windows into Parquet
// files registered with the catalog.
package segments

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// SegmentIDFormat is the canonical UTC segment id (PRD §7.2).
const SegmentIDFormat = "200601021504"

// Options configures a Manager.
type Options struct {
	DataDir     string
	Window      time.Duration
	SealGrace   time.Duration // how long after window close before sealing eligible
	MemoryLimit string        // DuckDB memory_limit pragma value
	// SealMemoryLimit is the DuckDB memory_limit a segment seals under
	// (#192). "" keeps the rule before #192: MemoryLimit, or
	// duckdb.SealMemoryLimit when that is lower.
	SealMemoryLimit string
	// RowGroupSize is the active files' row group size in rows; 0 is
	// duckdb.ActiveRowGroupSize.
	RowGroupSize int
	// CheckpointBytes is the WAL size at which an open segment
	// checkpoints; 0 is duckdb.DefaultCheckpointBytes.
	CheckpointBytes int64
	// SealCheckpointBytes is the WAL size at which the open segments
	// checkpoint while another seals; 0 is sealCheckpointThreshold.
	SealCheckpointBytes int64
	Catalog             *catalog.Catalog
	Logger              *slog.Logger
	Now                 func() time.Time // injectable clock for tests
	// Promoted holds the attribute fields sealing writes as columns
	// (PRD §7.2). Each seal reads the list current at that moment, so a
	// config reload applies from the next seal on. Nil promotes nothing.
	Promoted *promote.Set
	// SealObserver, when set, is told how long each seal took and
	// whether it succeeded. Nil records nothing.
	SealObserver SealObserver
	// CheckpointObserver, when set, is told about every background
	// checkpoint of an open segment, every write that waited for one and
	// every write past the WAL cap (#204). The manager also logs them.
	// Nil records nothing.
	CheckpointObserver duckdb.CheckpointObserver
}

// SealObserver receives one call per seal attempt. Kept as an
// interface so this package doesn't import prometheus.
type SealObserver interface {
	ObserveSeal(ok bool, duration time.Duration)
}

// Manager owns the open active segments and the sealing loop.
type Manager struct {
	dataDir     string
	activeDir   string
	sealedDir   string
	orphansDir  string
	tmpDir      string
	window      time.Duration
	sealGrace   time.Duration
	memoryLimit string
	// sealLimit is Options.SealMemoryLimit; see sealLimitFor.
	sealLimit       string
	rowGroupSize    int
	checkpointBytes int64
	catalog         *catalog.Catalog
	logger          *slog.Logger
	now             func() time.Time
	promoted        *promote.Set
	sealObs         SealObserver
	ckptObs         duckdb.CheckpointObserver

	// shrinking is set while a shrinkClosed pass runs in the background,
	// so Flush starts at most one; shrinkWG lets Close wait for it.
	shrinking atomic.Bool
	shrinkWG  sync.WaitGroup

	// holdThreshold and holdMemory are what holdCheckpoints sets on the
	// open segments during a seal: sealCheckpointThreshold, and the seal
	// memory limit when holdMemory is "" ("off" leaves the limit alone).
	// Soak builds can override them (hold_override.go).
	holdThreshold string
	holdMemory    string

	hooks testHooks

	// openMu serializes opening a segment file, so no file is ever open
	// twice (#208). It is taken only when the id is not open yet, before
	// mu.
	openMu sync.Mutex

	mu     sync.Mutex
	active map[string]*activeSegment // id -> open file
	// sealing holds the segments whose seal has started, frozen
	// (duckdb.Connection.Freeze), until the seal ends. They take no
	// writes, and openOrCreate refuses their ids (#208).
	sealing map[string]*activeSegment
	closing bool // set during Close to refuse new writes
}

// errSealing is what writing to, or opening, a segment whose seal has
// started returns. Flush writes such events to the current segment as
// late events.
var errSealing = errors.New("segment is sealing")

type activeSegment struct {
	id        string
	timeStart time.Time
	timeEnd   time.Time
	conn      *duckdb.Connection
	shrunk    bool // shrinkClosed has run on it; guarded by Manager.mu
}

// New constructs a Manager. The data layout (active/sealed/orphans/tmp
// subdirs) is materialized eagerly so Flush calls don't race a mkdir.
func New(opts Options) (*Manager, error) {
	if opts.DataDir == "" {
		return nil, errors.New("DataDir is required")
	}
	if opts.Window <= 0 {
		return nil, errors.New("Window must be > 0")
	}
	if opts.Catalog == nil {
		return nil, errors.New("Catalog is required")
	}
	if opts.SealGrace <= 0 {
		opts.SealGrace = 60 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}

	m := &Manager{
		dataDir:     opts.DataDir,
		activeDir:   filepath.Join(opts.DataDir, "segments", "active"),
		sealedDir:   filepath.Join(opts.DataDir, "segments", "sealed"),
		orphansDir:  filepath.Join(opts.DataDir, "orphans"),
		tmpDir:      filepath.Join(opts.DataDir, "segments", "tmp"),
		window:      opts.Window,
		sealGrace:   opts.SealGrace,
		memoryLimit: opts.MemoryLimit,
		sealLimit:   opts.SealMemoryLimit,
		catalog:     opts.Catalog,
		logger:      opts.Logger,
		now:         opts.Now,
		promoted:    opts.Promoted,
		sealObs:     opts.SealObserver,
		ckptObs:     opts.CheckpointObserver,
		active:      map[string]*activeSegment{},
		sealing:     map[string]*activeSegment{},

		holdThreshold:   sealCheckpointThreshold,
		rowGroupSize:    opts.RowGroupSize,
		checkpointBytes: opts.CheckpointBytes,
	}
	if opts.SealCheckpointBytes > 0 {
		m.holdThreshold = fmt.Sprintf("%dB", opts.SealCheckpointBytes)
	}
	soakHoldOverrides(m)

	for _, d := range []string{m.activeDir, m.sealedDir, m.orphansDir, m.tmpDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, fmt.Errorf("creating %s: %w", d, err)
		}
	}
	return m, nil
}

// SegmentID returns the canonical id of the window that contains t,
// expressed in UTC. The window is the floor of t to the configured
// width.
func (m *Manager) SegmentID(t time.Time) string {
	return SegmentID(t.UTC(), m.window)
}

// SegmentID computes the window id for t given window width w.
func SegmentID(t time.Time, w time.Duration) string {
	return WindowStart(t, w).UTC().Format(SegmentIDFormat)
}

// WindowStart returns the start of the window containing t.
func WindowStart(t time.Time, w time.Duration) time.Time {
	return t.UTC().Truncate(w)
}

// CurrentSegmentID returns the segment id for the manager's "now".
func (m *Manager) CurrentSegmentID() string { return m.SegmentID(m.now()) }

// FlushError is the error Flush returns when some of its events were not
// stored. Each segment's share of a batch is written in one transaction,
// so an event is either in Stored or in Unstored, and retrying Unstored
// (the events as they were passed in) stores no event twice (#165).
type FlushError struct {
	Stored   []ingest.Event
	Unstored []ingest.Event
	Err      error
}

func (e *FlushError) Error() string {
	return fmt.Sprintf("%d of %d events not stored: %v", len(e.Unstored), len(e.Stored)+len(e.Unstored), e.Err)
}

func (e *FlushError) Unwrap() error { return e.Err }

// Flush routes events into their target segments. PRD §7.2: events
// outside any currently-open active window land in the current segment
// with the `logpond_late` / `logpond_intended_segment` attributes set.
// A segment whose seal has started takes no writes: its share of the
// flush is written to the current segment as late events instead
// (#208). On error it returns a *FlushError naming the events that were
// and were not stored. A segment's checkpoints run in the background
// (#204), so a flush never waits for one.
func (m *Manager) Flush(ctx context.Context, events []ingest.Event) error {
	if len(events) == 0 {
		return nil
	}

	cur, err := m.openOrCreate(ctx, m.CurrentSegmentID())
	if err != nil {
		return &FlushError{Unstored: events, Err: err}
	}

	type group struct {
		seg  *activeSegment
		rows []ingest.Event // annotated for storage
		orig []ingest.Event // as passed in
	}
	groups := map[string]*group{}
	var ids []string
	for _, ev := range events {
		evID := m.SegmentID(ev.Timestamp)
		seg, late := m.resolveTarget(evID, cur)
		g := groups[seg.id]
		if g == nil {
			g = &group{seg: seg}
			groups[seg.id] = g
			ids = append(ids, seg.id)
		}
		g.orig = append(g.orig, ev)
		if late {
			ev = annotateLate(ev, evID)
		}
		g.rows = append(g.rows, ev)
	}
	sort.Strings(ids)
	if m.hooks.afterResolve != nil {
		m.hooks.afterResolve(ids)
	}

	// Stored lists the groups actually written, rerouted ones included;
	// Unstored the rest, as passed in, so a retry resolves them afresh
	// and stores nothing twice (#165).
	var stored, unstored []ingest.Event
	var firstErr error
	for _, id := range ids {
		g := groups[id]
		if firstErr != nil {
			unstored = append(unstored, g.orig...)
			continue
		}
		err := m.insert(ctx, g.seg, g.rows)
		if errors.Is(err, errSealing) && g.seg != cur {
			m.logger.Debug("segment started sealing; writing its late events to the current segment",
				"id", id, "current", cur.id, "count", len(g.orig))
			err = m.insert(ctx, cur, annotateAllLate(g.orig, id))
		}
		if err != nil {
			firstErr = err
			unstored = append(unstored, g.orig...)
			continue
		}
		stored = append(stored, g.orig...)
	}
	m.startShrinkClosed(ctx)
	if firstErr != nil {
		return &FlushError{Stored: stored, Unstored: unstored, Err: firstErr}
	}
	return nil
}

// insert writes one segment's share of a flush. A segment whose seal
// has started returns errSealing.
func (m *Manager) insert(ctx context.Context, seg *activeSegment, rows []ingest.Event) error {
	if m.hooks.beforeInsert != nil {
		if err := m.hooks.beforeInsert(seg.id); err != nil {
			return fmt.Errorf("writing %d events to segment %s: %w", len(rows), seg.id, err)
		}
	}
	if err := seg.conn.InsertBatch(ctx, rows); err != nil {
		if errors.Is(err, duckdb.ErrFrozen) {
			return fmt.Errorf("writing %d events to segment %s: %w", len(rows), seg.id, errSealing)
		}
		return fmt.Errorf("writing %d events to segment %s: %w", len(rows), seg.id, err)
	}
	return nil
}

// startShrinkClosed runs shrinkClosed in the background, unless a pass
// is already running, so a flush never waits for a closed segment's
// checkpoints (#204).
func (m *Manager) startShrinkClosed(ctx context.Context) {
	if !m.shrinking.CompareAndSwap(false, true) {
		return
	}
	// Close waits for the pass; it is not started once Close has begun.
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		m.shrinking.Store(false)
		return
	}
	m.shrinkWG.Add(1)
	m.mu.Unlock()
	// The flush's time decides which windows have closed, so the pass
	// does not read the clock after Flush has returned.
	now := m.now().UTC()
	go func() {
		defer m.shrinkWG.Done()
		defer m.shrinking.Store(false)
		m.shrinkClosed(context.WithoutCancel(ctx), now)
	}()
}

// shrinkClosed releases the memory of segments whose window has closed
// but which are not sealed yet (#116). Such a segment stays open for the
// seal grace period and until the next seal pass, a minute or two, next
// to the new window's segment, and its database still caches up to its
// whole memory limit of blocks (about 90MB at the end of an hour at
// 1,000 events a second). Each one is shrunk once: checkpointed, emptied
// of cached blocks, and capped at the seal limit, so it only takes what
// late events and the seal need. A failure is logged and leaves the
// segment as it was. now is the flush's time.
func (m *Manager) shrinkClosed(ctx context.Context, now time.Time) {
	limit := m.capLimit()
	if limit == "" {
		return
	}
	var segs []*activeSegment
	m.mu.Lock()
	for _, s := range m.active {
		if !s.shrunk && !s.timeEnd.After(now) {
			s.shrunk = true
			segs = append(segs, s)
		}
	}
	m.mu.Unlock()
	for _, s := range segs {
		start := time.Now()
		if err := s.conn.ReleaseMemory(ctx, limit); err != nil {
			if errors.Is(err, duckdb.ErrFrozen) {
				continue // its seal started; the seal sets its limit
			}
			m.logger.Warn("releasing a closed segment's memory", "id", s.id, "err", err)
			continue
		}
		m.logger.Info("released a closed segment's memory", "id", s.id, "memory_limit", limit, "duration", time.Since(start))
	}
}

// resolveTarget returns the open segment for an event of window evID,
// or the current segment and true when that window is not open (sealed,
// sealing, never opened, or ahead of the clock). The insert writes to
// the segment returned here; it never opens one by id (#208).
func (m *Manager) resolveTarget(evID string, cur *activeSegment) (*activeSegment, bool) {
	m.mu.Lock()
	seg, ok := m.active[evID]
	m.mu.Unlock()
	if ok {
		return seg, false
	}
	return cur, evID != cur.id
}

func annotateAllLate(evs []ingest.Event, intended string) []ingest.Event {
	out := make([]ingest.Event, len(evs))
	for i, ev := range evs {
		out[i] = annotateLate(ev, intended)
	}
	return out
}

func annotateLate(ev ingest.Event, intended string) ingest.Event {
	cp := make(map[string]any, len(ev.Attributes)+2)
	for k, v := range ev.Attributes {
		cp[k] = v
	}
	cp["logpond_late"] = true
	cp["logpond_intended_segment"] = intended
	ev.Attributes = cp
	return ev
}

// openOrCreate returns the open segment with id, opening or creating
// its file when it is not open. Opening is serialized by openMu, so a
// file is never open twice, and an id whose seal has started is refused
// with errSealing (#208). Flush calls it for the current window only,
// Recover before writes start.
func (m *Manager) openOrCreate(ctx context.Context, id string) (*activeSegment, error) {
	if s, found, err := m.lookupOpen(id); found {
		return s, err
	}
	if m.hooks.beforeOpenLock != nil {
		m.hooks.beforeOpenLock(id)
	}
	m.openMu.Lock()
	defer m.openMu.Unlock()
	if s, found, err := m.lookupOpen(id); found {
		return s, err
	}

	start, err := ParseSegmentID(id)
	if err != nil {
		return nil, err
	}
	end := start.Add(m.window)

	path := filepath.Join(m.activeDir, id+".duckdb")
	if m.hooks.beforeOpen != nil {
		m.hooks.beforeOpen(id)
	}
	openOpts := duckdb.OpenOptions{
		MemoryLimit:     m.memoryLimit,
		RowGroupSize:    m.rowGroupSize,
		CheckpointBytes: m.checkpointBytes,
	}
	if hook := m.hooks.beforeCheckpoint; hook != nil {
		openOpts.BeforeCheckpoint = func(string) { hook(id) }
	}
	openOpts.Observer = &segmentCheckpointObserver{id: id, logger: m.logger, next: m.ckptObs}
	conn, err := duckdb.OpenWith(ctx, path, openOpts)
	if err != nil {
		return nil, fmt.Errorf("opening active segment %s: %w", id, err)
	}

	seg := &activeSegment{id: id, timeStart: start, timeEnd: end, conn: conn}

	if err := m.ensureCatalogRow(ctx, id, start, end, path); err != nil {
		_ = conn.Close()
		return nil, err
	}

	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		_ = conn.Close()
		return nil, errors.New("manager is closing")
	}
	m.active[id] = seg
	m.mu.Unlock()
	return seg, nil
}

// lookupOpen reports whether openOrCreate is done with id without
// opening anything: the segment is open, sealing (errSealing), or the
// manager is closing.
func (m *Manager) lookupOpen(id string) (*activeSegment, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return nil, true, errors.New("manager is closing")
	}
	if s, ok := m.active[id]; ok {
		return s, true, nil
	}
	if _, ok := m.sealing[id]; ok {
		return nil, true, fmt.Errorf("opening segment %s: %w", id, errSealing)
	}
	return nil, false, nil
}

func (m *Manager) ensureCatalogRow(ctx context.Context, id string, start, end time.Time, path string) error {
	if _, err := m.catalog.GetSegment(ctx, id); err == nil {
		return nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("looking up segment %s: %w", id, err)
	}
	if err := m.catalog.InsertSegment(ctx, catalog.Segment{
		ID:        id,
		State:     catalog.StateActive,
		TimeStart: start,
		TimeEnd:   end,
		LocalPath: sql.NullString{String: path, Valid: true},
		CreatedAt: m.now().UTC(),
	}); err != nil {
		return fmt.Errorf("inserting segment %s: %w", id, err)
	}
	return nil
}

// ParseSegmentID parses an `YYYYMMDDhhmm` id back into a UTC time.
func ParseSegmentID(id string) (time.Time, error) {
	t, err := time.ParseInLocation(SegmentIDFormat, id, time.UTC)
	if err != nil {
		return time.Time{}, fmt.Errorf("parsing segment id %q: %w", id, err)
	}
	return t, nil
}

// Close flushes any open segments and closes their DuckDB connections.
// It does not seal them — the sealing loop owns sealing. Used during
// orderly shutdown so the next start can recover.
func (m *Manager) Close() error {
	m.mu.Lock()
	m.closing = true
	segs := make([]*activeSegment, 0, len(m.active))
	for _, s := range m.active {
		segs = append(segs, s)
	}
	m.active = map[string]*activeSegment{}
	m.mu.Unlock()
	m.shrinkWG.Wait()

	var firstErr error
	for _, s := range segs {
		if err := s.conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing segment %s: %w", s.id, err)
		}
	}
	return firstErr
}

// QueryActive runs a SQL statement against the active segment with id.
// Returns (rows, true, nil) on success and (nil, false, nil) if the
// segment is not currently open as active — callers fall back to a
// catalog-based lookup in that case (it may have just sealed).
//
// Each segment's DuckDB pool keeps three connections for readers next
// to the writer's and the checkpointer's, so concurrent reader queries
// don't wait on either.
func (m *Manager) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	m.mu.Lock()
	seg, ok := m.active[id]
	m.mu.Unlock()
	if !ok {
		return nil, false, nil
	}
	rows, err := seg.conn.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, err)
	}
	return rows, true, nil
}

// SealableNow returns the active segments whose window closed at least
// sealGrace ago, oldest-first.
func (m *Manager) SealableNow() []string {
	cutoff := m.now().UTC().Add(-m.sealGrace)
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []string{}
	for id, s := range m.active {
		if !s.timeEnd.After(cutoff) {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// SealOnce processes every currently-sealable segment serially. Returns
// the ids that sealed successfully before any error.
func (m *Manager) SealOnce(ctx context.Context) ([]string, error) {
	ids := m.SealableNow()
	var sealed []string
	for _, id := range ids {
		if err := m.sealOne(ctx, id); err != nil {
			m.logger.Error("sealing segment failed", "id", id, "err", err)
			return sealed, err
		}
		sealed = append(sealed, id)
	}
	return sealed, nil
}

func (m *Manager) sealOne(ctx context.Context, id string) (err error) {
	// The segment moves to the sealing set and is frozen before anything
	// reads it, so the count, the export and the catalog row all see the
	// same rows, and a late event that races the seal start is written
	// to the current segment instead (#208).
	m.mu.Lock()
	seg, ok := m.active[id]
	if ok {
		delete(m.active, id)
		m.sealing[id] = seg
	}
	m.mu.Unlock()
	if !ok {
		return nil
	}
	start := time.Now()
	// tr times the steps below in soaksample builds (#129) and does
	// nothing otherwise.
	tr := newSealTrace(m.logger, id)
	defer func() {
		tr.step("close")
		_ = seg.conn.Close()
		m.mu.Lock()
		delete(m.sealing, id)
		m.mu.Unlock()
		tr.done(err)
		if m.sealObs != nil {
			m.sealObs.ObserveSeal(err == nil, time.Since(start))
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
		m.removeActiveFiles(id, seg.conn.Path())
		if err := m.catalog.DeleteSegment(ctx, id); err != nil {
			return fmt.Errorf("deleting empty segment %s: %w", id, err)
		}
		m.logger.Info("sealed empty segment", "id", id)
		return nil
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

	tmpPath := filepath.Join(m.tmpDir, "segment-"+id+".parquet.tmp")
	finalPath := filepath.Join(m.sealedDir, "segment-"+id+".parquet")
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
	tr.step("export")
	err = seg.conn.ExportParquet(ctx, tmpPath, promoted...)
	if err != nil && limit != "" && m.retryAtOpenLimit(limit) && duckdb.IsOutOfMemory(err) {
		// Very wide events (several KB each) can need more than the
		// seal limit; seal them under the segment's own limit instead.
		m.logger.Warn("sealing segment ran out of memory, retrying at the configured limit",
			"id", id, "seal_limit", limit, "limit", m.memoryLimit, "err", err)
		if m.memoryLimit != "" {
			if err := seg.conn.SetMemoryLimit(ctx, m.memoryLimit); err != nil {
				return err
			}
		} else if err := seg.conn.ResetMemoryLimit(ctx); err != nil {
			return err
		}
		_ = os.Remove(tmpPath)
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
	tr.step("rename")
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("renaming %s -> %s: %w", tmpPath, finalPath, err)
	}
	if err := fsyncDir(m.sealedDir); err != nil {
		return fmt.Errorf("fsync sealedDir: %w", err)
	}

	tr.step("catalog")
	sourcesJSON, err := json.Marshal(sources)
	if err != nil {
		return fmt.Errorf("encoding source_names: %w", err)
	}
	if err := m.catalog.MarkSegmentSealed(ctx, id, catalog.SealedSegmentUpdate{
		RowCount:       rows,
		SizeBytes:      sz,
		SizeCompressed: sz,
		LocalPath:      finalPath,
		ParquetSHA256:  sum,
		SourceNames:    string(sourcesJSON),
		TimeStart:      timeStart,
		TimeEnd:        timeEnd,
	}); err != nil {
		return err
	}

	tr.step("remove")
	m.removeActiveFiles(id, seg.conn.Path())
	m.logger.Info("sealed segment",
		"id", id,
		"rows", rows,
		"bytes", sz,
		"path", finalPath,
		"duration", time.Since(start),
	)
	return nil
}

// sealCheckpointThreshold is the WAL size at which the open segments
// checkpoint (duckdb.Connection.CheckpointIfDue) while another segment
// seals, twice the usual duckdb.DefaultCheckpointBytes (#161). #116 held
// checkpoints for the whole seal at 256MB, sized for a 20s seal; a
// segment keeps its un-checkpointed rows in memory, so with seals of 70s
// to 7 minutes it grew by about 1MB a second until the seal ended. At
// 32MB the rows a seal can pile up are bounded (about 20-50s of events
// at 1,000 a second), and the checkpoints that do run during a seal are
// half as frequent as usual.
const sealCheckpointThreshold = "32MB"

// holdCheckpoints readies the open segments for a seal and returns the
// function that undoes it. While a segment seals, the open segments
// checkpoint at sealCheckpointThreshold instead of the default (#116,
// #161), and run under the seal memory limit (sealMemoryLimit), which
// evicts the blocks they cache beyond it (#161). A seal takes up to the
// seal limit next to them, and with 1KB events an open segment's cached
// blocks fill its own limit within minutes, so the two together went
// well over PRD §8.2's 256MB. Segments whose window has closed
// (shrinkClosed) already run under the seal limit and keep it. Failures
// are logged and otherwise ignored.
func (m *Manager) holdCheckpoints(ctx context.Context) func() {
	limit := m.capLimit()
	if m.holdMemory != "" {
		limit = m.holdMemory
		if limit == "off" {
			limit = ""
		}
	}
	m.mu.Lock()
	segs := make([]*activeSegment, 0, len(m.active))
	var capped []*activeSegment
	for _, s := range m.active {
		segs = append(segs, s)
		if limit != "" && limit != m.memoryLimit && !s.shrunk {
			capped = append(capped, s)
		}
	}
	m.mu.Unlock()
	for _, s := range segs {
		if err := s.conn.SetCheckpointThreshold(ctx, m.holdThreshold); err != nil {
			m.logger.Warn("holding checkpoints during a seal", "id", s.id, "err", err)
		}
	}
	for _, s := range capped {
		if err := s.conn.SetMemoryLimit(ctx, limit); err != nil {
			m.logger.Warn("capping an open segment's memory during a seal", "id", s.id, "err", err)
		}
	}
	return func() {
		ctx := context.Background()
		for _, s := range segs {
			if err := s.conn.SetCheckpointThreshold(ctx, ""); err != nil {
				m.logger.Debug("restoring checkpoints after a seal", "id", s.id, "err", err)
			}
		}
		for _, s := range capped {
			if m.isShrunk(s) {
				continue
			}
			if err := m.restoreMemoryLimit(ctx, s); err != nil {
				m.logger.Warn("restoring an open segment's memory limit after a seal", "id", s.id, "err", err)
				continue
			}
			// The window may have closed while the limit was restored;
			// shrinkClosed's limit wins.
			if m.isShrunk(s) {
				if err := s.conn.SetMemoryLimit(ctx, m.capLimit()); err != nil {
					m.logger.Warn("restoring a closed segment's memory limit after a seal", "id", s.id, "err", err)
				}
			}
		}
	}
}

func (m *Manager) isShrunk(s *activeSegment) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return s.shrunk
}

// restoreMemoryLimit puts an open segment back on the configured memory
// limit, or DuckDB's default when none is configured.
func (m *Manager) restoreMemoryLimit(ctx context.Context, s *activeSegment) error {
	if m.memoryLimit != "" {
		return s.conn.SetMemoryLimit(ctx, m.memoryLimit)
	}
	return s.conn.ResetMemoryLimit(ctx)
}

// sealLimitFor is the memory limit a segment seals under: the
// derived or explicit seal limit (#192), or sealMemoryLimit's rule when
// none is set.
func (m *Manager) sealLimitFor() string {
	if m.sealLimit != "" {
		return m.sealLimit
	}
	return sealMemoryLimit(m.memoryLimit)
}

// capLimit is the limit open segments run under during a seal and
// after their window closes: the lower of the open and seal limits
// (#192). With large events the seal limit is the higher one, and the
// open segments keep their own limit.
func (m *Manager) capLimit() string {
	seal := m.sealLimitFor()
	if m.sealLimit == "" || m.memoryLimit == "" || seal == "" {
		return seal
	}
	open, err1 := config.ParseDuckDBSize(m.memoryLimit)
	sb, err2 := config.ParseDuckDBSize(seal)
	if err1 != nil || err2 != nil || open > sb {
		return seal
	}
	return m.memoryLimit
}

// retryAtOpenLimit reports whether a seal that ran out of memory under
// limit is retried under the open limit: only when that is higher.
func (m *Manager) retryAtOpenLimit(limit string) bool {
	if limit == m.memoryLimit {
		return false
	}
	if m.sealLimit == "" || m.memoryLimit == "" {
		return true
	}
	open, err1 := config.ParseDuckDBSize(m.memoryLimit)
	sb, err2 := config.ParseDuckDBSize(limit)
	return err1 != nil || err2 != nil || open > sb
}

// sealMemoryLimit is the memory limit a segment seals under: the
// configured limit, or duckdb.SealMemoryLimit when that is lower (or no
// limit is configured). It returns "" to leave the limit alone when the
// configured value does not parse.
func sealMemoryLimit(configured string) string {
	sealBytes, _ := config.ParseSize(duckdb.SealMemoryLimit)
	if configured == "" {
		return duckdb.SealMemoryLimit
	}
	n, err := config.ParseSize(configured)
	if err != nil {
		return ""
	}
	if n > sealBytes {
		return duckdb.SealMemoryLimit
	}
	return configured
}

// RunSealLoop blocks until ctx is cancelled, calling SealOnce on each
// tick. interval defaults to the manager's seal grace period.
func (m *Manager) RunSealLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = m.sealGrace
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := m.SealOnce(ctx); err != nil {
				m.logger.Warn("sealing pass failed", "err", err)
			}
		}
	}
}

// removeActiveFiles removes a sealed segment's database files and WALs:
// B's WAL, B, A's WAL, then A (#204). B goes first, so a crash part way
// leaves A, or A and B, next to the Parquet, never B alone, which
// recovery reads as an older Logpond's leftover (see Recover).
func (m *Manager) removeActiveFiles(id, path string) {
	for _, p := range sealRemovalOrder(path) {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			m.logger.Warn("removing sealed duckdb file", "id", id, "path", p, "err", err)
		}
	}
}

// sealRemovalOrder is the order a sealed segment's files go in: B's
// WAL, B, A's WAL, A. A crash part way leaves A, or A and its WAL, which
// recovery treats as an orphan next to the Parquet; B is never left
// alone next to it, which recovery would read as a downgrade's leftover
// and seal again as a late Parquet (#204).
func sealRemovalOrder(path string) []string {
	p := duckdb.FilePaths(path)
	return []string{p[3], p[2], p[1], p[0]}
}

// segmentCheckpointObserver logs an open segment's background
// checkpoints and passes them on to the metrics (#204).
type segmentCheckpointObserver struct {
	id     string
	logger *slog.Logger
	next   duckdb.CheckpointObserver
}

func (o *segmentCheckpointObserver) ObserveCheckpoint(file string, walBytes int64, d time.Duration, err error) {
	if err != nil {
		o.logger.Warn("checkpointing segment failed; its rows stay in the WAL",
			"id", o.id, "file", file, "wal_bytes", walBytes, "duration", d, "reopened", duckdb.IsInvalidated(err), "err", err)
	} else {
		o.logger.Debug("checkpointed segment", "id", o.id, "file", file, "wal_bytes", walBytes, "duration", d)
	}
	if o.next != nil {
		o.next.ObserveCheckpoint(file, walBytes, d, err)
	}
}

func (o *segmentCheckpointObserver) ObserveCheckpointWait(d time.Duration) {
	o.logger.Debug("write waited for a checkpoint at the WAL cap", "id", o.id, "duration", d)
	if o.next != nil {
		o.next.ObserveCheckpointWait(d)
	}
}

func (o *segmentCheckpointObserver) ObserveOverCap(file string, walBytes int64, warn bool, lastErr error) {
	if warn {
		o.logger.Warn("writing past the WAL cap; checkpoints are falling behind or failing",
			"id", o.id, "file", file, "wal_bytes", walBytes, "last_checkpoint_err", lastErr)
	}
	if o.next != nil {
		o.next.ObserveOverCap(file, walBytes, warn, lastErr)
	}
}

func (o *segmentCheckpointObserver) ObserveHeldReads(open int, reads []string, d time.Duration) {
	o.logger.Warn("reads still hold the segment's old database; its reopen or close waits for them, and writes wait meanwhile",
		"id", o.id, "open_connections", open, "reads", reads, "waited", d)
	if o.next != nil {
		o.next.ObserveHeldReads(open, reads, d)
	}
}

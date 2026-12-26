package segments

import (
	"context"
	"database/sql"
	"sort"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// TestHooks are the #208 seams; see testHooks.
type TestHooks struct {
	AfterResolve   func(ids []string)
	BeforeInsert   func(id string) error
	BeforeOpenLock func(id string)
	BeforeOpen     func(id string)
	AfterExport    func(id string)
	// BeforeCheckpoint runs just before each checkpoint of a segment
	// opened after it is set.
	BeforeCheckpoint func(id string)
	// TimeRangeFails runs as an open reads the segment's event times;
	// an error fails that read (#210).
	TimeRangeFails func(id string) error
	// BeforeShrink runs at the start of each background shrink pass a
	// Flush starts after it is set (#405).
	BeforeShrink func()
	// BeforeRestore runs as a segment gets its full memory limit back
	// because it takes writes again, before the limit is set (#409).
	BeforeRestore func(id string)
}

// WaitForShrink waits for a shrinkClosed pass that Flush started in
// the background.
func WaitForShrink(m *Manager) { m.shrinkWG.Wait() }

// SetTestHooks installs h on m. Call it before the goroutines it stops
// start.
func SetTestHooks(m *Manager, h TestHooks) {
	m.hooks = testHooks{
		afterResolve:     h.AfterResolve,
		beforeInsert:     h.BeforeInsert,
		beforeOpenLock:   h.BeforeOpenLock,
		beforeOpen:       h.BeforeOpen,
		afterExport:      h.AfterExport,
		beforeCheckpoint: h.BeforeCheckpoint,
		timeRange:        h.TimeRangeFails,
		beforeShrink:     h.BeforeShrink,
		beforeRestore:    h.BeforeRestore,
	}
}

// SealRemovalOrder is sealRemovalOrder for tests.
func SealRemovalOrder(path string) []string { return sealRemovalOrder(path) }

// RecoverAllResult is Recover's result plus what the leftover queue did.
type RecoverAllResult struct {
	RecoverResult
	LateSealed   []string // late ids sealed by the queue
	OrphansMoved []string // windows whose files a copy check moved to orphans/
}

// RecoverAll runs Recover and then the leftover queue until it has
// nothing to run, without waiting for closed windows to seal.
func RecoverAll(ctx context.Context, m *Manager) (RecoverAllResult, error) {
	var out RecoverAllResult
	rec, err := m.Recover(ctx)
	out.RecoverResult = rec
	if err != nil {
		return out, err
	}
	DrainQueue(ctx, m, &out)
	return out, nil
}

// DrainQueue runs the leftover queue until no job can run, recording
// what it did in out when out is not nil.
func DrainQueue(ctx context.Context, m *Manager, out *RecoverAllResult) {
	ls, or := m.hooks.lateSealed, m.hooks.orphaned
	defer func() { m.hooks.lateSealed, m.hooks.orphaned = ls, or }()
	if out != nil {
		m.hooks.lateSealed = func(lid string) {
			out.LateSealed = append(out.LateSealed, lid)
			sort.Strings(out.LateSealed)
		}
		m.hooks.orphaned = func(id string) { out.OrphansMoved = append(out.OrphansMoved, id) }
	}
	for i := 0; i < 100 && m.runQueueOnce(ctx, false, false); i++ {
	}
}

// DiskHooks are the #144 seams; see testHooks.
type DiskHooks struct {
	MarkSealed    func(id string, err error) error
	GetSegment    func(id string) error
	DeleteSegment func(id string, del func() error) error
	BeforeReopen  func(id string) error
	BeforeAttach  func(id string) error
	OpenFile      func(path string) error
	Fold          func(path string)
	QueueJob      func(kind string)
	TempCap       func(id string, capBytes int64) int64
}

// SetDiskHooks installs h on m, keeping the #208 hooks.
func SetDiskHooks(m *Manager, h DiskHooks) {
	m.hooks.markSealed = h.MarkSealed
	m.hooks.getSegment = h.GetSegment
	m.hooks.deleteSegment = h.DeleteSegment
	m.hooks.beforeReopen = h.BeforeReopen
	m.hooks.beforeAttach = h.BeforeAttach
	m.hooks.openFile = h.OpenFile
	m.hooks.fold = h.Fold
	m.hooks.tempCap = h.TempCap
	if h.QueueJob != nil {
		m.hooks.queueJob = func(j leftoverJob) { h.QueueJob(j.kind.String()) }
	} else {
		m.hooks.queueJob = nil
	}
}

// DescribeUnopened is describeUnopened (#443).
var DescribeUnopened = describeUnopened

// ReplayGrant443 is the grant of a raised replay of segment id, released.
func ReplayGrant443(m *Manager, id string) duckdb.ReplayGrant {
	g := m.raiseReplay(id)()
	g.Release()
	return g
}

// State lists the ids in each of m's maps, sorted.
type State struct {
	Active, Sealing, ReopenPending, Unresolved, OpenPending, Removals []string
}

// StateOf returns m's maps.
func StateOf(m *Manager) State {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := func(n int, add func(func(string))) []string {
		out := make([]string, 0, n)
		add(func(id string) { out = append(out, id) })
		sort.Strings(out)
		return out
	}
	return State{
		Active: keys(len(m.active), func(f func(string)) {
			for id := range m.active {
				f(id)
			}
		}),
		Sealing: keys(len(m.sealing), func(f func(string)) {
			for id := range m.sealing {
				f(id)
			}
		}),
		ReopenPending: keys(len(m.reopenPending), func(f func(string)) {
			for id := range m.reopenPending {
				f(id)
			}
		}),
		Unresolved: keys(len(m.sealUnresolved), func(f func(string)) {
			for id := range m.sealUnresolved {
				f(id)
			}
		}),
		OpenPending: keys(len(m.openPending), func(f func(string)) {
			for id := range m.openPending {
				f(id)
			}
		}),
		Removals: keys(len(m.removals), func(f func(string)) {
			for id := range m.removals {
				f(id)
			}
		}),
	}
}

// Conn returns the connection of open segment id, or nil.
func Conn(m *Manager, id string) *duckdb.Connection {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.active[id]; ok {
		return s.conn
	}
	return nil
}

// HoldCheckpoints is holdCheckpoints for tests.
func HoldCheckpoints(m *Manager) func() { return m.holdCheckpoints(context.Background()) }

// SetJobCloseWait sets how long Close waits for a running job.
func SetJobCloseWait(d time.Duration) func() {
	old := jobCloseWait
	jobCloseWait = d
	return func() { jobCloseWait = old }
}

// EnqueueLateSeal queues a late seal of window id's own files, as
// recovery does.
func EnqueueLateSeal(m *Manager, id string) { m.enqueue(leftoverJob{kind: jobLateSeal, id: id}) }

// EnqueueCopyCheck queues a copy check of file id's own files against
// parquet or, when that is "", rowCount, as recovery does.
func EnqueueCopyCheck(m *Manager, id, parquet string, rowCount int64) {
	m.enqueue(leftoverJob{kind: jobCopyCheck, id: id, parquet: parquet, rowCount: rowCount})
}

// ClockHooks are the #229 seams; see testHooks.
type ClockHooks struct {
	WindowLookup func(id string)
	SealRow      func(id string) error
	PlaceParquet func(final string)
	LateInsert   func(lid string) error
	HandOff      func(id string)
}

// SetClockHooks installs h on m, keeping the other hooks.
func SetClockHooks(m *Manager, h ClockHooks) {
	m.hooks.windowLookup = h.WindowLookup
	m.hooks.sealRow = h.SealRow
	m.hooks.placeParquet = h.PlaceParquet
	m.hooks.lateInsert = h.LateInsert
	m.hooks.handOff = h.HandOff
}

// IsShrunk reports whether open segment id is marked as shrunk.
func IsShrunk(m *Manager, id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.active[id]
	return ok && s.shrunk
}

// ReserveLateFile is reserveLateFile for tests.
func ReserveLateFile(ctx context.Context, m *Manager, window, path string) (string, error) {
	return m.reserveLateFile(ctx, window, path)
}

// OpenSegment opens segment id's files as Flush does for the current
// window, without the #229 check of its row: what an older Logpond, or a
// file restored by hand, leaves next to a sealed row.
func OpenSegment(ctx context.Context, m *Manager, id string) error {
	_, err := m.open(ctx, id, false)
	return err
}

// SetInspectOpen runs fn before inspectParquet opens its in-memory
// instance; an error from fn fails that open. The instance opens on a
// context that is never cancelled, so fn can cancel the caller's context
// to fail the read_parquet query instead (#229 R2-1). Undo it with the
// returned func.
func SetInspectOpen(fn func(ctx context.Context) error) (undo func()) {
	orig := openInspectConn
	openInspectConn = func(ctx context.Context) (*duckdb.Connection, error) {
		if err := fn(ctx); err != nil {
			return nil, err
		}
		return orig(context.WithoutCancel(ctx))
	}
	return func() { openInspectConn = orig }
}

// RunDeferredInsertActive runs the deferred insert of an active row for
// id, as recovery queues it on a full disk (#144), for #231's test.
func RunDeferredInsertActive(ctx context.Context, m *Manager, id, path string) error {
	return m.runDeferred(ctx, deferredAction{kind: deferInsertActive, id: id, path: path})
}

// InspectGrant is inspectGrant, for #255's tests.
func InspectGrant(limit int64, maxThreads, rowGroups int) (int64, int) {
	return inspectGrant(limit, maxThreads, rowGroups)
}

// InspectParquet is inspectParquet as caller runs it, for #304's tests.
func InspectParquet(ctx context.Context, m *Manager, path string, caller InspectCaller) (int64, error) {
	rows, _, _, _, err := m.inspectParquet(withInspectCaller(ctx, caller), path)
	return rows, err
}

// ErrUnreadableParquet is errUnreadableParquet, for #255's tests.
var ErrUnreadableParquet = errUnreadableParquet

// SetInspectStmt runs fn after inspectParquet sets each attempt's
// memory_limit and threads and before its statements, on the instance's
// connection; an error from fn is the attempt's (#255). Undo it with
// the returned func.
func SetInspectStmt(fn func(ctx context.Context, conn *sql.Conn, memoryLimit int64, threads, attempt int) error) (undo func()) {
	orig := inspectStmtHook
	inspectStmtHook = fn
	return func() { inspectStmtHook = orig }
}

// RetryDeferredRegisterSealed queues the registration of the sealed
// Parquet at path for id, as a full disk defers it, runs the retry the
// seal pass runs, and returns how many actions are still queued (#255).
func RetryDeferredRegisterSealed(ctx context.Context, m *Manager, id, path string) int {
	m.mu.Lock()
	m.deferred = append(m.deferred, deferredAction{kind: deferRegisterSealed, id: id, path: path})
	m.mu.Unlock()
	return RetryDeferred(ctx, m)
}

// RetryDeferred runs the seal pass's retry of deferred actions and
// returns how many are still queued.
func RetryDeferred(ctx context.Context, m *Manager) int {
	m.retryDeferred(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.deferred)
}

// SetReleaseHook makes shrinkClosed run fn for each segment it releases,
// handing it the real release (#297).
func SetReleaseHook(m *Manager, fn func(id string, rel func() error) error) {
	m.releaseHook.Store(&fn)
}

// SealingHooks are the #209 seams; see testHooks.
type SealingHooks struct {
	Route            func(id string)
	RouteActive      func(id string)
	SealingGrant     func(id string, g SealingGrant)
	OpenReader       func(id string) error
	CheckpointFrozen func(id string) (invalidated bool, err error)
	ExportErr        func(id string) error
	SealReady        func(id string)
	BeforeRetire     func(id string)
	LeasesOff        bool
}

// SetSealingHooks installs h on m, keeping the other hooks. Call it
// after SetTestHooks, which replaces every hook.
func SetSealingHooks(m *Manager, h SealingHooks) {
	m.hooks.route = h.Route
	m.hooks.routeActive = h.RouteActive
	m.hooks.sealingGrant = h.SealingGrant
	m.hooks.openReader = h.OpenReader
	m.hooks.checkpointFrozen = h.CheckpointFrozen
	m.hooks.exportErr = h.ExportErr
	m.hooks.sealReady = h.SealReady
	m.hooks.beforeRetire = h.BeforeRetire
	m.hooks.leasesOff = h.LeasesOff
}

// RetiredIDs lists m's retired segments, sorted (#209).
func RetiredIDs(m *Manager) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.retired))
	for id := range m.retired {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// ReaderOpen reports whether the segment id m holds has its reader open.
func ReaderOpen(m *Manager, id string) bool {
	m.mu.Lock()
	var s *activeSegment
	for _, set := range []map[string]*activeSegment{m.sealing, m.sealUnresolved, m.retired} {
		if x, ok := set[id]; ok {
			s = x
		}
	}
	m.mu.Unlock()
	if s == nil {
		return false
	}
	s.rd.mu.Lock()
	defer s.rd.mu.Unlock()
	return s.rd.r != nil
}

// RetiredMax is retiredMax for tests.
const RetiredMax = retiredMax

// SortSegmentIDs sorts file ids oldest first, late segments by number
// (#392).
func SortSegmentIDs(ids []string) { sortSegmentIDs(ids) }

// EnqueueSealReserved queues the seal of window's reserved late file
// lid, as recovery does.
func EnqueueSealReserved(m *Manager, window, lid, path string) {
	m.enqueue(leftoverJob{kind: jobSealReserved, id: window, lid: lid, path: path})
}

// MaxSealCalls is maxSealCalls for tests.
const MaxSealCalls = maxSealCalls

// SealWaiters is the number of SealNow calls waiting (#392).
func SealWaiters(m *Manager) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sealWaiters)
}

// SetSealBudgetClock sets the clock SealNow's budget runs on (#415).
func SetSealBudgetClock(m *Manager, now func() time.Time) { m.sealBudget.now = now }

// SealBudgetMax and SealBudgetEvery are the budget's size and pace.
const (
	SealBudgetMax     = sealBudgetMax
	SealBudgetEvery   = sealBudgetEvery
	SealBudgetCallers = sealBudgetCallers
)

// SealingConn returns the connection of sealing segment id.
func SealingConn(m *Manager, id string) *duckdb.Connection {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sealing[id].conn
}

// SetReplayNeedsMemory443 makes each fold of segment id fail for memory.
func SetReplayNeedsMemory443(m *Manager, id string) {
	next := m.hooks.openFile
	m.hooks.openFile = func(path string) error {
		if strings.HasSuffix(path, "/"+id+".duckdb") {
			err := &duckdb.ReplayMemoryError{Path: path, Need: 2, Ceiling: 1}
			m.markUnopened(id, err)
			return err
		}
		if next != nil {
			return next(path)
		}
		return nil
	}
}

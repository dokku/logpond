// Package retention implements the local-disk retention policy
// described in PRD §7.8. The evaluator inspects sealed, archived (with
// a local file), and rehydrated segments and decides which can be
// removed under the configured max_age / max_size policy. Rehydrated
// segments, imports among them, are subject to max_size only, which
// takes them before any other; their TTL handles age. Active
// segments are never touched, and segments sealed within the protected
// window (default one hour) are spared regardless of policy.
package retention

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
)

// Default tunables. ProtectedWindow matches §7.8 ("segments sealed
// within the last hour"). EvaluationInterval matches §7.8's "every 5
// minutes (configurable)" default.
const (
	DefaultProtectedWindow    = time.Hour
	DefaultEvaluationInterval = 5 * time.Minute
)

// Action verbs reported in Result.Actions. The wording matches the
// example in PRD §13.21.
const (
	ActionDelete            = "delete"
	ActionArchiveThenDelete = "archive_then_delete"
)

// Action describes what the evaluator decided to do (or would do, in
// dry-run mode) for a single segment.
type Action struct {
	SegmentID string    `json:"segment_id"`
	Action    string    `json:"action"`
	Reason    string    `json:"reason"`
	SizeBytes int64     `json:"size_bytes"`
	TimeEnd   time.Time `json:"time_end"`
	// WindowEnd is the end of the segment's window, the time max_age
	// counts from (#231); TimeEnd is its latest event.
	WindowEnd time.Time `json:"window_end"`
	State     string    `json:"state"`
	NextState string    `json:"next_state,omitempty"`

	// Executed records whether the action was actually performed
	// during Run(); always false for dry runs and for actions that
	// require archival (which Phase 7 cannot perform).
	Executed bool   `json:"executed"`
	Error    string `json:"error,omitempty"`
	// Skipped is why a run left the action for the next run without
	// failing, for example "segment is being rehydrated" while a
	// rehydrate job holds the segment (#156). Executed stays false and
	// Error empty.
	Skipped string `json:"skipped,omitempty"`

	// localPath is the segment's local_path when planned, so a run can
	// tell the row changed before it acted.
	localPath string
}

// SkippedRehydrating is Action.Skipped for a segment a rehydrate job
// holds.
const SkippedRehydrating = "segment is being rehydrated"

// SkippedChanged is Action.Skipped for a segment whose state or local
// file changed between planning and acting, for example a rehydrate
// that finished in between (#156). The next run plans it afresh.
const SkippedChanged = "segment changed since planning"

// SkippedBusy is Action.Skipped for a segment a query reads, an export
// among them (#230). For archive_then_delete the archive is done and the
// local copy kept; a later pass deletes it.
const SkippedBusy = "segment is being read by a query"

// errBusy is a removal's answer when a query holds the segment.
var errBusy = errors.New(SkippedBusy)

// SetHold sets Options.Hold. Call it before the first pass.
func (e *Evaluator) SetHold(hold func(id string) (release func(), ok bool)) {
	e.opts.Hold = hold
}

// holdRetry is how long a refused hold waits before its one retry.
var holdRetry = 100 * time.Millisecond

// hold takes the removal hold on id (Options.Hold), or errBusy when a
// query reads it. The returned release is never nil. The hold is also
// refused while another remover holds it, but only for a moment: the
// evictor and the rehydrated deletes take it and then try the segment
// lock, which the pass holds, so they give it back at once. One retry
// after holdRetry tells the two apart.
func (e *Evaluator) hold(id string) (func(), error) {
	if e.opts.Hold == nil {
		return func() {}, nil
	}
	release, ok := e.opts.Hold(id)
	if !ok {
		time.Sleep(holdRetry)
		release, ok = e.opts.Hold(id)
	}
	if !ok {
		return nil, errBusy
	}
	return release, nil
}

// Result is the response envelope returned by Plan and Run.
type Result struct {
	Evaluated int      `json:"evaluated"`
	Actions   []Action `json:"actions"`
	DryRun    bool     `json:"dry_run"`
}

// Policy is the part of the retention config a reload can change
// (#207). The evaluator holds the current Policy and every pass takes
// one snapshot of it.
type Policy struct {
	// MaxAge zero disables the age policy.
	MaxAge time.Duration
	// MaxSize zero disables the size policy. Bytes.
	MaxSize int64
	// ArchiveBeforeDelete mirrors the config field of the same name.
	ArchiveBeforeDelete bool
	// Interval is how often scheduled passes run; zero or less means
	// DefaultEvaluationInterval.
	Interval time.Duration
}

// Configured reports whether at least one policy axis is set.
func (p Policy) Configured() bool { return p.MaxAge > 0 || p.MaxSize > 0 }

// normalized returns p with its effective interval.
func (p Policy) normalized() Policy {
	if p.Interval <= 0 {
		p.Interval = DefaultEvaluationInterval
	}
	return p
}

// policyState is the current policy plus when its schedule last changed.
// changedAt is scheduling time, taken with time.Now so it keeps the
// monotonic reading; Options.Now is for planning only.
type policyState struct {
	policy    Policy
	changedAt time.Time
}

// Options configures an Evaluator.
type Options struct {
	Catalog *catalog.Catalog

	// MaxAge, MaxSize, ArchiveBeforeDelete and EvaluationInterval are
	// the initial Policy; SetPolicy replaces it.
	//
	// MaxAge zero disables the age policy.
	MaxAge time.Duration
	// MaxSize zero disables the size policy. Bytes.
	MaxSize int64
	// EvaluationInterval is how often RunLoop runs a pass; zero means
	// DefaultEvaluationInterval.
	EvaluationInterval time.Duration
	// ProtectedWindow defaults to one hour when zero (§7.8).
	ProtectedWindow time.Duration
	// ArchiveBeforeDelete mirrors the config field of the same name.
	// When true and a segment is not yet archived, the evaluator archives
	// via Backend before deleting locally.
	ArchiveBeforeDelete bool
	// BackendActive is true when an archive backend is configured (i.e.
	// `archive.backend` is not `none`). When false, archive_before_delete
	// is treated as best-effort: nothing gets archived, so the only safe
	// path is to keep the segments around. Plan() still emits
	// `archive_then_delete` actions so the operator sees the stuck state.
	BackendActive bool
	// Backend, when set, is invoked for `archive_then_delete` actions
	// during Run(). Nil means archive is a no-op (Plan still reports the
	// action; Run skips the segment). An *archive.Live is resolved once
	// per pass, so a pass keeps the backend it started with (#207).
	Backend archive.Backend

	// Hold is query.Executor.HoldForRemoval. When set, a segment a query
	// reads (an export holds its segments for the whole download) is not
	// removed: the pass skips it (SkippedBusy) and a later pass deletes
	// it (#230). Under max_size the skipped bytes are not made up from
	// other segments in that pass. Nil removes without checking.
	Hold func(id string) (release func(), ok bool)

	Now    func() time.Time
	Logger *slog.Logger

	// Audit, when set, records scheduled runs that archive or delete
	// as the system actor (#157). Manual runs are recorded by the API
	// middleware, so Run itself never records.
	Audit *audit.Recorder
}

// Evaluator owns the retention policy state. New goroutines may call
// Plan/Run concurrently; the catalog mediates writes.
type Evaluator struct {
	opts Options

	state atomic.Pointer[policyState]
	// setMu serialises SetPolicy so concurrent calls cannot lose a wake
	// or a changedAt; readers only Load.
	setMu sync.Mutex
	// wake tells RunLoop the schedule changed.
	wake chan struct{}

	// onScheduledPass, when set, is called as each scheduled pass
	// starts (tests).
	onScheduledPass func()

	// runLock serialises every run: RunLoop's ticks, RunScheduled and
	// the manual run (#144). It is a channel so a waiting run can give
	// up when its context ends.
	runLock chan struct{}
}

// snapshot is what one pass works from: the policy and the archive
// backend current when it started.
type snapshot struct {
	policy  Policy
	backend archive.Backend
}

// New constructs an Evaluator. Catalog is required; other fields fall
// back to defaults documented on Options.
func New(opts Options) (*Evaluator, error) {
	if opts.Catalog == nil {
		return nil, errors.New("retention: Catalog is required")
	}
	if opts.ProtectedWindow <= 0 {
		opts.ProtectedWindow = DefaultProtectedWindow
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	e := &Evaluator{opts: opts, wake: make(chan struct{}, 1), runLock: make(chan struct{}, 1)}
	e.state.Store(&policyState{
		policy: Policy{
			MaxAge:              opts.MaxAge,
			MaxSize:             opts.MaxSize,
			ArchiveBeforeDelete: opts.ArchiveBeforeDelete,
			Interval:            opts.EvaluationInterval,
		}.normalized(),
		changedAt: time.Now(),
	})
	return e, nil
}

// Policy returns the current policy, with its effective interval.
func (e *Evaluator) Policy() Policy { return e.state.Load().policy }

// SetPolicy replaces the policy (#207). Passes that start afterwards use
// it; a pass already running keeps the policy it started with. When the
// effective interval or whether a policy is set changes, the next
// scheduled pass runs one new interval after this call, or as soon as a
// running pass ends if that is later.
func (e *Evaluator) SetPolicy(p Policy) {
	p = p.normalized()
	e.setMu.Lock()
	defer e.setMu.Unlock()
	old := e.state.Load()
	next := &policyState{policy: p, changedAt: old.changedAt}
	reschedule := old.policy.Interval != p.Interval || old.policy.Configured() != p.Configured()
	if reschedule {
		next.changedAt = time.Now()
	}
	e.state.Store(next)
	if reschedule {
		select {
		case e.wake <- struct{}{}:
		default:
		}
	}
}

// Configured reports whether at least one policy axis (max_age or
// max_size) is set. When false, Plan returns an empty Result.
func (e *Evaluator) Configured() bool {
	return e.Policy().Configured()
}

// take returns the policy and backend a pass works from.
func (e *Evaluator) take() snapshot {
	return snapshot{policy: e.Policy(), backend: archive.Resolve(e.opts.Backend)}
}

// Plan computes the actions retention would take without changing any
// state. Suitable for dry-run reporting (§13.21).
func (e *Evaluator) Plan(ctx context.Context) (Result, error) {
	r, err := e.plan(ctx, e.take())
	if err != nil {
		return Result{}, err
	}
	r.DryRun = true
	return r, nil
}

// Run plans and then executes the deletions. When dryRun is true, the
// behaviour is equivalent to Plan. Actions that require archival
// (`archive_then_delete`) are reported but not performed in Phase 7.
//
// Runs never overlap (#144): a run waits for the one in progress, and
// gives up with ctx's error if ctx ends first.
func (e *Evaluator) Run(ctx context.Context, dryRun bool) (Result, error) {
	select {
	case e.runLock <- struct{}{}:
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	defer func() { <-e.runLock }()
	// One snapshot per pass (#207): a reload during the pass applies to
	// the next one. It is taken after the lock, so a run that waited
	// for it uses the policy current when it starts.
	snap := e.take()
	r, err := e.plan(ctx, snap)
	if err != nil {
		return Result{}, err
	}
	r.DryRun = dryRun
	if dryRun {
		return r, nil
	}
	for i := range r.Actions {
		a := &r.Actions[i]
		// A rehydrate job (#156) holds the segment from its first read
		// to its catalog write; removing the file or flipping the row
		// under it would undo the rehydrate. Leave it for the next run.
		unlock, ok := segmentlock.TryLock(a.SegmentID)
		if !ok {
			a.Skipped = SkippedRehydrating
			e.opts.Logger.Info("retention: skipping segment being rehydrated", "segment_id", a.SegmentID)
			continue
		}
		e.actUnchanged(ctx, snap, a)
		unlock()
	}
	return r, nil
}

// actUnchanged runs a planned action only if the segment's row still
// matches the plan; the caller holds the segment's lock. A rehydrate
// that finished after planning turns an "archived, local copy kept" row
// into a rehydrated one, which max_age exempts, so acting on the plan
// would undo it.
func (e *Evaluator) actUnchanged(ctx context.Context, snap snapshot, a *Action) {
	seg, err := e.opts.Catalog.GetSegment(ctx, a.SegmentID)
	if err != nil {
		a.Error = fmt.Sprintf("loading segment: %v", err)
		return
	}
	if seg.State != a.State || seg.LocalPath.String != a.localPath {
		a.Skipped = SkippedChanged
		e.opts.Logger.Info("retention: skipping segment changed since planning", "segment_id", a.SegmentID)
		return
	}
	e.runAction(ctx, snap, a)
}

// runAction performs one planned action; the caller holds the
// segment's lock.
func (e *Evaluator) runAction(ctx context.Context, snap snapshot, a *Action) {
	switch a.Action {
	case ActionDelete:
		if err := e.execute(ctx, a); err != nil {
			if errors.Is(err, errBusy) {
				a.Skipped = SkippedBusy
				e.opts.Logger.Info("retention: skipping segment a query reads", "segment_id", a.SegmentID)
				return
			}
			a.Error = err.Error()
			e.opts.Logger.Warn("retention: delete failed",
				"segment_id", a.SegmentID, "err", err)
			return
		}
		a.Executed = true
	case ActionArchiveThenDelete:
		if snap.backend == nil {
			// No backend wired: leave the segment in sealed state
			// for the operator to act on. Plan already surfaced this.
			return
		}
		if err := e.archiveThenDelete(ctx, snap.backend, a); err != nil {
			if errors.Is(err, errBusy) {
				a.Skipped = SkippedBusy
				a.NextState = catalog.StateArchived
				e.opts.Logger.Info("retention: archived, keeping the local copy a query reads", "segment_id", a.SegmentID)
				return
			}
			a.Error = err.Error()
			e.opts.Logger.Warn("retention: archive_then_delete failed",
				"segment_id", a.SegmentID, "err", err)
			return
		}
		a.Executed = true
	}
}

// archiveThenDelete runs the configured backend's Archive against the
// segment, then deletes the local copy. On any archive failure the
// segment stays in sealed state with the local file intact, ready for
// the next retention cycle to retry.
func (e *Evaluator) archiveThenDelete(ctx context.Context, backend archive.Backend, a *Action) error {
	seg, err := e.opts.Catalog.GetSegment(ctx, a.SegmentID)
	if err != nil {
		return fmt.Errorf("loading segment: %w", err)
	}
	if !seg.LocalPath.Valid || seg.LocalPath.String == "" {
		return fmt.Errorf("segment %s missing local_path", a.SegmentID)
	}
	if err := segments.CheckPathID(seg.ID); err != nil {
		return err
	}
	res, err := backend.Archive(ctx, archive.RefFromSegment(seg, e.opts.Logger))
	if err != nil {
		return fmt.Errorf("archive: %w", err)
	}
	upd := catalog.ArchiveUpdate{
		S3URL:          res.S3URL,
		ArchiveRef:     res.ArchiveRef,
		ManifestSHA256: res.ManifestSHA256,
		ParquetSHA256:  res.ParquetSHA256,
	}
	if err := e.opts.Catalog.MarkSegmentArchived(ctx, seg.ID, upd); err != nil {
		return fmt.Errorf("catalog archive update: %w", err)
	}
	// Now drop the local file, unless a query reads it: the row is then
	// "archived, local copy kept", which a later pass deletes (#230).
	// Failure here is logged but doesn't roll back the archive — the
	// segment is safely in S3.
	release, err := e.hold(seg.ID)
	if err != nil {
		return err
	}
	defer release()
	if err := segments.LocalFilesOf(seg).Remove(); err != nil {
		return err
	}
	if err := e.opts.Catalog.ClearLocalFile(ctx, seg.ID, catalog.StateArchived); err != nil {
		return err
	}
	e.opts.Logger.Info("retention: archived and deleted",
		"segment_id", seg.ID,
		"reason", a.Reason,
		"s3_url", res.S3URL,
		"archive_ref", res.ArchiveRef,
	)
	a.NextState = catalog.StateArchived
	return nil
}

func (e *Evaluator) plan(ctx context.Context, snap snapshot) (Result, error) {
	segs, now, err := e.ListForPlan(ctx)
	if err != nil {
		return Result{}, err
	}
	return e.PlanSegments(segs, now, snap.policy, PlanOptions{}), nil
}

// LocalSegment is a segment with a local file, as a plan sees it.
type LocalSegment struct {
	catalog.Segment
	// file numbers the files that several rehydrated segments share
	// through hard links; 0 is a file of its own.
	file int
	// manifest is the size of a rehydrated segment's manifest, which
	// SizeBytes includes.
	manifest int64
}

// ListForPlan reads what a plan works from: the local segments, oldest
// window first, and the clock. A policy preview (#158) reads once and
// plans several times from it, so its plans agree on which segments
// exist.
func (e *Evaluator) ListForPlan(ctx context.Context) ([]LocalSegment, time.Time, error) {
	rows, err := e.opts.Catalog.ListLocalSegments(ctx)
	if err != nil {
		return nil, time.Time{}, err
	}
	segs := make([]LocalSegment, len(rows))
	for i := range rows {
		segs[i].Segment = rows[i]
		// An import before #410 recorded the size its manifest gave, and
		// could register a link or a sparse file. A false size would make
		// max_size delete other segments.
		if segs[i].State == catalog.StateRehydrated {
			files := segments.LocalFilesOf(rows[i])
			segs[i].SizeBytes = segments.DiskSize(files.Parquet)
			// A manifest may take up to 1MiB, so it counts too (#417).
			if segs[i].SizeBytes > 0 {
				segs[i].manifest = segments.DiskSize(files.Manifest)
				segs[i].SizeBytes += segs[i].manifest
			}
		}
	}
	numberSharedFiles(segs)
	return segs, e.opts.Now().UTC(), nil
}

// numberSharedFiles sets file on the rehydrated segments whose files are
// hard links to one file (#417). A watched import before #410 registered
// the dropped file itself, so many rows can have one.
func numberSharedFiles(segs []LocalSegment) {
	type key struct{ size, modified int64 } // the same for every link
	type first struct {
		st  fs.FileInfo
		seg int
	}
	seen := map[key][]first{}
	files := 0
next:
	for i := range segs {
		if segs[i].State != catalog.StateRehydrated || segs[i].SizeBytes <= 0 {
			continue
		}
		st, err := os.Lstat(segs[i].LocalPath.String)
		if err != nil {
			continue
		}
		k := key{st.Size(), st.ModTime().UnixNano()}
		for _, f := range seen[k] {
			if !os.SameFile(f.st, st) {
				continue
			}
			if segs[f.seg].file == 0 {
				files++
				segs[f.seg].file = files
			}
			segs[i].file = segs[f.seg].file
			continue next
		}
		seen[k] = append(seen[k], first{st, i})
	}
}

// PlanOptions change how PlanSegments plans. The zero value is what a
// pass uses.
type PlanOptions struct {
	// IgnoreProtected plans segments sealed within the protected window
	// too: what follows once their hour is up.
	IgnoreProtected bool
	// Exclude leaves these segment ids out of the candidates and out of
	// the size total, as if a pass had already removed them.
	Exclude map[string]bool
}

// BackendActive reports whether an archive backend is configured.
func (e *Evaluator) BackendActive() bool { return e.opts.BackendActive }

// Now is the evaluator's clock.
func (e *Evaluator) Now() time.Time { return e.opts.Now().UTC() }

// PlanSegments computes the actions policy p takes on segs at now, in
// the order a pass takes them: rehydrated segments, then the ones this
// server collected, the oldest window first in each (#417). An import
// chooses its window, so with one order for all, an import dated ahead
// would outlive the collected segments max_size deletes to make room for
// it. It reads nothing and changes nothing.
func (e *Evaluator) PlanSegments(segs []LocalSegment, now time.Time, p Policy, o PlanOptions) Result {
	protectedUntil := now.Add(-e.opts.ProtectedWindow)

	type candidate struct {
		seg       LocalSegment
		protected bool
		ageReason string
		// waits is set on a segment that shares its file with a newer one.
		waits bool
	}
	candidates := make([]candidate, 0, len(segs))
	for _, s := range segs {
		if o.Exclude[s.ID] {
			continue
		}
		c := candidate{seg: s}
		if !o.IgnoreProtected && s.State == catalog.StateSealed && s.SealedAt.Valid && s.SealedAt.Time.After(protectedUntil) {
			c.protected = true
		}
		// Rehydrated segments are exempt from max_age: they were brought
		// back on purpose, usually from further back than max_age, and
		// leave through their rehydrate TTL (§7.10) instead. They still
		// count toward max_size below (§7.8). Age counts from the end of
		// the segment's window, not its latest event, so an event dated
		// ahead of the clock never keeps a window on disk (#231).
		if p.MaxAge > 0 && s.State != catalog.StateRehydrated {
			ageCutoff := now.Add(-p.MaxAge)
			if s.WindowEnd.Before(ageCutoff) {
				c.ageReason = fmt.Sprintf("age > %s", p.MaxAge)
			}
		}
		candidates = append(candidates, c)
	}
	rehydrated := func(c candidate) bool { return c.seg.State == catalog.StateRehydrated }
	slices.SortStableFunc(candidates, func(a, b candidate) int {
		switch {
		case rehydrated(a) == rehydrated(b):
			return 0
		case rehydrated(a):
			return -1
		}
		return 1
	})
	// A file that several segments share counts once, with the newest of
	// them: while that one is left, removing the others frees only their
	// manifests.
	sharing := map[int][]*candidate{}
	for i := len(candidates) - 1; i >= 0; i-- {
		c := &candidates[i]
		if c.seg.file == 0 {
			continue
		}
		if len(sharing[c.seg.file]) > 0 {
			c.waits, c.seg.SizeBytes = true, c.seg.manifest
		}
		sharing[c.seg.file] = append(sharing[c.seg.file], c)
	}

	selected := map[string]string{} // segment_id -> reason
	for _, c := range candidates {
		if c.protected {
			continue
		}
		if c.ageReason != "" {
			selected[c.seg.ID] = c.ageReason
		}
	}

	if p.MaxSize > 0 {
		var total int64
		for _, c := range candidates {
			total += c.seg.SizeBytes
		}
		// Evict non-protected segments in order until the total drops
		// under the cap, with what max_age removes anyway counted first.
		over := total - p.MaxSize
		for _, c := range candidates {
			if _, aged := selected[c.seg.ID]; aged {
				over -= c.seg.SizeBytes
			}
		}
		reason := fmt.Sprintf("size > %d bytes", p.MaxSize)
		for _, c := range candidates {
			if over <= 0 {
				break
			}
			if _, already := selected[c.seg.ID]; already || c.protected {
				continue
			}
			// Removing it would free nothing: its file is missing, or
			// goes when the turn comes of the newest that shares it.
			if c.waits || rehydrated(c) && c.seg.SizeBytes <= 0 {
				continue
			}
			selected[c.seg.ID] = reason
			over -= c.seg.SizeBytes
			for _, o := range sharing[c.seg.file] {
				if o.waits {
					selected[o.seg.ID] = reason
					over -= o.seg.SizeBytes
				}
			}
		}
	}

	actions := make([]Action, 0, len(selected))
	for _, c := range candidates {
		reason, ok := selected[c.seg.ID]
		if !ok {
			continue
		}
		a := Action{
			SegmentID: c.seg.ID,
			Reason:    reason,
			SizeBytes: c.seg.SizeBytes,
			TimeEnd:   c.seg.TimeEnd,
			WindowEnd: c.seg.WindowEnd,
			State:     c.seg.State,
			localPath: c.seg.LocalPath.String,
		}
		a.Action, a.NextState = e.decide(c.seg.Segment, p)
		actions = append(actions, a)
	}

	return Result{
		Evaluated: len(candidates),
		Actions:   actions,
	}
}

// decide returns the verb and next state for a selected segment.
// sealed + archive_before_delete + no archive yet → archive_then_delete
// sealed + (no archive backend or archive_before_delete=false) → delete → lost
// archived (with local file) → delete → archived (file gone, archive remains)
// rehydrated (max_size only) → delete → archived, or lost for a sideload
// with no archive copy (matches the TTL evictor).
func (e *Evaluator) decide(s catalog.Segment, p Policy) (string, string) {
	archived := s.S3URL.Valid || s.ArchiveRef.Valid || s.State == catalog.StateArchived
	switch s.State {
	case catalog.StateSealed:
		if p.ArchiveBeforeDelete && e.opts.BackendActive && !archived {
			return ActionArchiveThenDelete, catalog.StateSealed
		}
		return ActionDelete, catalog.StateLost
	case catalog.StateArchived:
		return ActionDelete, catalog.StateArchived
	case catalog.StateRehydrated:
		if !archived {
			return ActionDelete, catalog.StateLost
		}
		return ActionDelete, catalog.StateArchived
	default:
		// Should never appear in ListLocalSegments, but keep the
		// transition deterministic.
		return ActionDelete, catalog.StateLost
	}
}

func (e *Evaluator) execute(ctx context.Context, a *Action) error {
	seg, err := e.opts.Catalog.GetSegment(ctx, a.SegmentID)
	if err != nil {
		return fmt.Errorf("loading segment: %w", err)
	}
	seg = segments.RemovableLocal(seg, e.opts.Logger)
	release, err := e.hold(a.SegmentID)
	if err != nil {
		return err
	}
	defer release()
	// Rehydrated and sideloaded segments keep their manifest beside
	// the Parquet; the file set drops it too, as the TTL evictor does.
	if err := segments.LocalFilesOf(seg).Remove(); err != nil {
		return err
	}
	if err := e.opts.Catalog.ClearLocalFile(ctx, a.SegmentID, a.NextState); err != nil {
		return err
	}
	e.opts.Logger.Info("retention: deleted segment",
		"segment_id", a.SegmentID,
		"reason", a.Reason,
		"next_state", a.NextState,
	)
	return nil
}

// RunLoop blocks until ctx is cancelled, running a pass (Run plus the
// audit entry) once per policy interval. It follows SetPolicy (#207):
// with no policy it waits for one; after a change of interval, or a
// policy set or cleared, the next pass runs one new interval after the
// change, or right after a running pass that outlasts that.
func (e *Evaluator) RunLoop(ctx context.Context) {
	// Since Go 1.23, Stop and Reset discard a pending fire, so the timer
	// needs no draining.
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	arm := func(d time.Duration) { timer.Reset(max(d, 0)) }
	disarm := func() { timer.Stop() }
	paused := false
	schedule := func(fromChange bool) {
		st := e.state.Load()
		if !st.policy.Configured() {
			disarm()
			if !paused {
				e.opts.Logger.Info("retention: no policy configured; scheduled passes paused")
				paused = true
			}
			return
		}
		paused = false
		if fromChange {
			arm(time.Until(st.changedAt.Add(st.policy.Interval)))
			return
		}
		arm(st.policy.Interval)
	}
	// The first pass is one interval after the loop starts, as before.
	schedule(false)
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.wake:
			schedule(true)
		case <-timer.C:
			if !e.Configured() {
				schedule(false)
				continue
			}
			if e.onScheduledPass != nil {
				e.onScheduledPass()
			}
			res, err := e.Run(ctx, false)
			if err != nil {
				e.opts.Logger.Warn("retention: cycle failed", "err", err)
			}
			e.recordScheduled(ctx, res, err)
			// A wake sent during the pass is taken here, so the next
			// pass counts from the change, not from the pass's end.
			select {
			case <-e.wake:
				schedule(true)
			default:
				schedule(false)
			}
		}
	}
}

// RunScheduled runs one pass as a scheduled tick does, audited as a
// system event: what a seal short of disk runs before it is delayed
// (#144). It does nothing when no policy is configured.
func (e *Evaluator) RunScheduled(ctx context.Context) error {
	if !e.Configured() {
		return nil
	}
	res, err := e.Run(ctx, false)
	if err != nil && ctx.Err() != nil {
		return err
	}
	e.recordScheduled(context.WithoutCancel(ctx), res, err)
	return err
}

// recordScheduled writes the audit entry for a scheduled run that
// archived or deleted segments, or failed.
func (e *Evaluator) recordScheduled(ctx context.Context, res Result, err error) {
	if e.opts.Audit == nil || (err == nil && len(res.Actions) == 0) {
		return
	}
	ev := audit.Event{Actor: &audit.System, Action: "retention.run", Target: audit.Target{Type: "retention"}, Details: ActionCounts(res)}
	if err != nil {
		ev.Outcome = audit.OutcomeFailure
		ev.Details["error"] = err.Error()
	}
	e.opts.Audit.Record(ctx, ev)
}

// ActionCounts summarizes a run for the audit log: how many segments
// each action touched (whether it ran, failed or was skipped), and
// whether it was a dry run. "skipped" is added only when a run skipped
// actions (#156); a skipped delete is counted under both "delete" and
// "skipped", so the two don't add up.
func ActionCounts(r Result) map[string]any {
	out := map[string]any{"dry_run": r.DryRun}
	skipped := 0
	for _, a := range r.Actions {
		n, _ := out[a.Action].(int)
		out[a.Action] = n + 1
		if a.Skipped != "" {
			skipped++
		}
	}
	if skipped > 0 {
		out["skipped"] = skipped
	}
	return out
}

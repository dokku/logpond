package duckdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/limits"
)

// Replaying a WAL that needs more memory than the segment's limit
// (#443). A segment's normal limit is sized for its writes and searches;
// a WAL with a large transaction, or a checkpoint of a file whose last
// row group holds large rows, can need more. Such a file is folded on
// its own first: a private instance with a higher limit replays its WAL
// and checkpoints it, in steps up to a ceiling the caller gives. The
// segment then opens under its normal limit with no WAL left to replay.
// A file that only its checkpoint does not fit is opened anyway, WAL and
// all: a segment is closed for memory only when its replay does not fit.
//
// DuckDB can abort the process, instead of returning an error,
// when a replay runs out of memory as it crosses the end of a row group
// (duckdb/duckdb#22861). So a limit known to be too low is never tried,
// and a raised try leaves a marker beside the file while it runs, which
// tells the next start that this one died in it.

// ReplayGrant is what one raised replay may use.
type ReplayGrant struct {
	// Ceiling is the highest memory limit to try, in bytes.
	Ceiling int64
	// Mark is the ceiling a marker records and is compared by, one that
	// does not depend on what else is open: a Ceiling that is higher only
	// for that is no reason to forget the tries that ended with the
	// process. 0 is Ceiling.
	Mark int64
	// Startup is set while the server starts. A replay the estimate puts
	// over the ceiling is then tried once at the ceiling; later it is
	// not, so a try never takes a running server down.
	Startup bool
	// Release ends the grant; nil does nothing.
	Release func()
}

func (g ReplayGrant) marker(paths []string) *replayMarker {
	if g.Mark > 0 {
		return newReplayMarker(paths, g.Mark)
	}
	return newReplayMarker(paths, g.Ceiling)
}

// RaiseReplay grants one raised replay, waiting for the one before it.
type RaiseReplay func() ReplayGrant

// ReplayMemoryError is a segment file that could not be opened within
// the memory the server can give it. Its files are as they were. It is
// diskspace.ErrSegmentUnavailable as well, so searches skip the segment
// and report it, and never a full disk.
type ReplayMemoryError struct {
	Path string
	// Need is the memory limit the replay is estimated to need. It says
	// nothing when it is not above Ceiling: the replay ran out anyway.
	Need int64
	// Ceiling is the most the server could give.
	Ceiling int64
	// Replayed is a limit the replay fit in, when only the checkpoint
	// after it ran out, 0 otherwise.
	Replayed int64
	// Deaths is how many tries in a row ended with the process, when
	// that is why no other was made, Marker the file that says so and
	// Until when it stops counting.
	Deaths int
	Marker string
	Until  time.Time
	// Err is the last try's error, nil when none was made.
	Err error
}

func (e *ReplayMemoryError) Error() string {
	if e.Deaths > 0 {
		return fmt.Sprintf("opening %s: the process ended during each of the last %d tries", filepath.Base(e.Path), e.Deaths)
	}
	msg := fmt.Sprintf("opening %s needs more memory than the %s Logpond can give it", filepath.Base(e.Path), limits.FormatMB(e.Ceiling))
	if e.Need > e.Ceiling {
		msg += fmt.Sprintf(" (about %s)", limits.FormatMB(e.Need))
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *ReplayMemoryError) Unwrap() error { return e.Err }

// Is makes the error an unavailable segment's.
func (e *ReplayMemoryError) Is(target error) bool {
	return target == diskspace.ErrSegmentUnavailable || target == diskspace.ErrNeedsMemory
}

// isMemoryFailure reports whether err is DuckDB running out of memory in
// a statement, a WAL replay (a TransactionContext error) or a checkpoint
// (a fatal error). A spill past its cap or a full disk is not.
func isMemoryFailure(err error) bool {
	if err == nil || IsTempSpaceExhausted(err) || diskspace.IsFull(err) {
		return false
	}
	if IsOutOfMemory(err) {
		return true
	}
	msg := err.Error()
	for _, s := range []string{"failed to pin block", "could not allocate block", "failed to allocate data of size", "Out of Memory Error"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

// openFiles is openDB for a segment's files, raising the memory for a
// replay that does not fit the limit in effect. failed is a limit a
// checkpoint of these files ran out at, 0 for none, and is returned as it
// stands afterwards.
//
// In order: a plain open, when the replay has room and no checkpoint has
// failed; a fold with more memory and then a plain open; and, when the
// fold is refused or fails, an open that replays the WALs and leaves
// them, under the segment's own limit where that has room, and else under
// all the grant gives: the least the replay may need is no limit to run
// it under. That last one is what a reopen did before #443, and the
// checkpoint is tried again later. Only a replay that does not fit is an
// error.
func openFiles(ctx context.Context, path string, set *settings, opts OpenOptions, failed int64) (handles, int64, error) {
	opts.MemoryLimit = set.Limit()
	plain := func() (handles, error) { return openDB(ctx, path, set, opts.RowGroupSize) }
	limit := raisable(path, opts)
	pending := withWAL(segmentFiles(path))
	if limit > 0 && len(pending) == 0 {
		removeReplayMarkers(path)
	}
	if limit <= 0 || len(pending) == 0 {
		h, err := plain()
		return h, 0, err
	}
	need, room := replayNeed(pending)
	fits, ranOut := room <= limit, int64(0)
	if fits && failed == 0 {
		h, err := plain()
		if !isMemoryFailure(err) {
			return h, 0, err
		}
		fits, ranOut = false, limit
	}
	g := opts.RaiseReplay()
	if g.Release != nil {
		defer g.Release()
	}
	replayed, err := foldSegment(ctx, path, opts, limit, max(failed, ranOut), g)
	if err == nil {
		h, err := plain()
		return h, 0, err
	}
	if ctx.Err() != nil {
		return handles{}, failed, err
	}
	var re *ReplayMemoryError
	if errors.As(err, &re) && re.Deaths == 0 {
		failed = max(failed, g.Ceiling)
	}
	if re != nil && re.Deaths > 0 && need <= limit && ranOut == 0 {
		fits = true // the deaths stop a raise, not this
	}
	if fits {
		h, perr := plain()
		if isMemoryFailure(perr) {
			perr = &ReplayMemoryError{Path: pending[0], Need: need, Ceiling: g.Ceiling, Err: perr}
		}
		return h, failed, perr
	}
	refused := re != nil && re.Err == nil && re.Deaths == 0 && need <= g.Ceiling && ranOut < g.Ceiling // for its checkpoint alone
	if replayed == 0 && !refused {
		return handles{}, failed, err
	}
	h, perr := openRaised(ctx, path, set, opts.RowGroupSize, max(g.Ceiling, limit), g.marker(pending))
	if isMemoryFailure(perr) {
		perr = &ReplayMemoryError{Path: pending[0], Need: need, Ceiling: g.Ceiling, Err: perr}
	}
	return h, failed, perr
}

// openRaised is openDB with the replay running under limit at, and the
// settings' own limit put back once it is done: DuckDB then spills what
// the replay left in memory over it.
func openRaised(ctx context.Context, path string, set *settings, rowGroupSize int, at int64, m *replayMarker) (handles, error) {
	died, _ := m.read()
	m.write(died + 1)
	defer m.remove()
	own := set.Limit()
	set.store(limits.FormatDuckDB(at))
	h, err := openDB(ctx, path, set, rowGroupSize)
	if err != nil {
		set.store(own)
		return handles{}, err
	}
	if err := set.setLimit(ctx, own, connExec(h.conn)); err != nil {
		_ = h.ckptConn.Close()
		_ = h.conn.Close()
		_ = h.db.Close()
		return handles{}, err
	}
	return h, nil
}

// store sets the limit and its thread count for the next instance.
func (s *settings) store(limit string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.limit, s.threads = limit, s.threadsFor(limit)
}

// FoldSegment replays and checkpoints the WALs of the segment at path,
// with more memory than opts.MemoryLimit where they need it, so that
// OpenWith has none left to replay. Nothing may have the files open.
func FoldSegment(ctx context.Context, path string, opts OpenOptions) error {
	opts = opts.withDefaults()
	limit := raisable(path, opts)
	if limit <= 0 || len(withWAL(segmentFiles(path))) == 0 {
		return nil
	}
	g := opts.RaiseReplay()
	if g.Release != nil {
		defer g.Release()
	}
	_, err := foldSegment(ctx, path, opts, limit, 0, g)
	return err
}

// removeReplayMarkers removes what killed tries left, once no WAL is. An
// open that leaves the WAL keeps them, or a try that kills the process
// each time a checkpoint has failed would never be counted twice.
func removeReplayMarkers(path string) {
	for _, p := range segmentFiles(path) {
		_ = os.Remove(p + replayMarkerName)
	}
}

func segmentFiles(path string) []string { return []string{dbFile(path, 0), dbFile(path, 1)} }

// raisable is opts' memory limit when a replay may go over it, 0 when
// not.
func raisable(path string, opts OpenOptions) int64 {
	if opts.RaiseReplay == nil || path == "" {
		return 0
	}
	n, err := config.ParseDuckDBSize(opts.MemoryLimit)
	if err != nil {
		return 0
	}
	return n
}

// foldSegment folds the segment's WALs under the grant g. replayed is the
// lowest limit every one of them replayed under, 0 for none, which counts
// when a checkpoint failed.
func foldSegment(ctx context.Context, path string, opts OpenOptions, limit, failed int64, g ReplayGrant) (replayed int64, err error) {
	pending := withWAL(segmentFiles(path))
	err = withGrant(g, pending, limit, failed, func(at int64, limit string) error {
		var first error
		for _, p := range withWAL(pending) { // an earlier try may have folded one
			if err := checkReplaySpace(path, limit); err != nil {
				return err
			}
			attached, err := foldFile(ctx, p, opts.RowGroupSize, PrivateOptions{TempDir: SpillDir(path), MemoryLimit: limit})
			if !attached {
				return err
			}
			if first == nil {
				first = err
			}
		}
		if replayed == 0 {
			replayed = at
		}
		return first
	})
	var re *ReplayMemoryError
	if errors.As(err, &re) {
		re.Replayed = replayed
	}
	return replayed, err
}

// withWAL is the database files among paths that have a WAL.
func withWAL(paths []string) []string {
	var out []string
	for _, p := range paths {
		if walSize(p) > 0 {
			out = append(out, p)
		}
	}
	return out
}

// noteCheckpointMemory records the limit in effect when err is a
// checkpoint that ran out of memory and invalidated the database, so the
// reopen does not repeat it at the same limit.
func (c *Connection) noteCheckpointMemory(err error) {
	if !IsInvalidated(err) || !isMemoryFailure(err) {
		return
	}
	if n, perr := config.ParseDuckDBSize(c.set.Limit()); perr == nil && n > c.memoryFailedAt.Load() {
		c.memoryFailedAt.Store(n)
	}
}

// needsReopen reports whether err, of a failed reopen, stands until
// Reopen is called: writes do not try a replay again that did not fit in
// the memory there is.
func needsReopen(err error) bool {
	var re *ReplayMemoryError
	return errors.As(err, &re)
}

func walSize(path string) int64 {
	st, err := os.Stat(path + ".wal")
	if err != nil {
		return 0
	}
	return st.Size()
}

// foldTestStep, when set by a test, runs before each of a fold's steps
// with the instance's connection.
var foldTestStep func(step string, exec func(stmt string) error) error

// foldFile replays the WAL of the database file at path alone in a
// private instance on one thread, and checkpoints it. A stop at any
// point leaves the file and its WAL to be replayed again: the replay
// writes nothing to them, and DuckDB's checkpoint puts the new state in
// place with its last write of the file's header, before it empties the
// WAL. attached reports whether the replay succeeded.
func foldFile(ctx context.Context, path string, rowGroupSize int, o PrivateOptions) (attached bool, err error) {
	c, err := openPrivate(ctx, o)
	if err != nil {
		return false, err
	}
	defer func() { _ = c.Close() }()
	exec := func(stmt string) error {
		_, err := c.Conn().ExecContext(ctx, stmt)
		return err
	}
	for _, s := range []struct{ step, stmt string }{
		{"threads", "SET threads=1"},
		{"merges", setMergeTasks(noMergeTasks)},
		{"threshold", "SET checkpoint_threshold=" + quoteString(disabledCheckpointThreshold)},
		{"attach", fmt.Sprintf("ATTACH %s AS fold (ROW_GROUP_SIZE %d)", quoteString(path), rowGroupSize)},
		{"checkpoint", "CHECKPOINT fold"},
		{"detach", "DETACH fold"},
	} {
		if foldTestStep != nil {
			if err := foldTestStep(s.step, exec); err != nil {
				return attached, err
			}
		}
		if err := exec(s.stmt); err != nil {
			return attached, fmt.Errorf("folding the WAL of %s: %w", path, err)
		}
		if s.step == "attach" {
			attached = true
		}
	}
	return attached, nil
}

// withRaisedMemory is withGrant under a grant of its own.
func withRaisedMemory(paths []string, limit, failed int64, raise RaiseReplay, try func(limit string) error) error {
	g := raise()
	if g.Release != nil {
		defer g.Release()
	}
	return withGrant(g, paths, limit, failed, func(_ int64, limit string) error { return try(limit) })
}

// withGrant runs try, which replays the WALs of the database files at
// paths in an instance of its own, under a memory limit above failed (0
// for no earlier try): from limit or what has room for the WALs,
// doubled after each try that runs out, up to the grant's ceiling.
func withGrant(g ReplayGrant, paths []string, limit, failed int64, try func(at int64, limit string) error) error {
	need, room := replayNeed(paths)
	tooMuch := func(err error) error {
		if need > g.Ceiling {
			need = room // what to raise the limit above
		}
		return &ReplayMemoryError{Path: paths[0], Need: need, Ceiling: g.Ceiling, Err: err}
	}
	if failed >= g.Ceiling || (need > g.Ceiling && !g.Startup) {
		return tooMuch(nil)
	}
	m := g.marker(paths)
	died, until := m.read()
	if died >= replayMaxDeaths && time.Now().Before(until) {
		return &ReplayMemoryError{Path: paths[0], Need: need, Ceiling: g.Ceiling, Deaths: died, Marker: m.path, Until: until}
	}
	at := min(max(limit, room, 2*failed), g.Ceiling)
	if died > 0 {
		at = g.Ceiling
	}
	m.write(died + 1)
	defer m.remove()
	for {
		err := try(at, limits.FormatDuckDB(at))
		if !isMemoryFailure(err) {
			return err
		}
		if at >= g.Ceiling {
			return tooMuch(err)
		}
		at = min(2*at, g.Ceiling)
	}
}

// The marker file of a raised replay, <file>.replaying, is there while
// one runs. One found before a try means that an earlier try ended with
// the process: DuckDB aborted, the kernel's OOM killer, or a power cut
// or kill that had nothing to do with it. So one death alone never stops
// a try; it only makes the next go straight to the ceiling. After
// replayMaxDeaths in a row the file is left alone for replayWait, which
// doubles with each death after those, so a healthy file waits an hour
// and a real crash loop slows down. A higher ceiling, another build of
// Logpond, a WAL that was folded since or replayForget later start the
// count again.
const (
	replayMaxDeaths  = 2
	replayWait       = time.Hour
	replayForget     = 24 * time.Hour
	replayMarkerName = ".replaying"
)

type replayMarker struct {
	path string
	mark replayMark
}

type replayMark struct {
	Deaths  int     `json:"deaths"`
	Ceiling int64   `json:"ceiling"`
	Build   string  `json:"build"`
	WALs    []int64 `json:"wals"`
}

func newReplayMarker(paths []string, ceiling int64) *replayMarker {
	m := &replayMarker{path: paths[0] + replayMarkerName, mark: replayMark{Ceiling: ceiling, Build: buildID()}}
	for _, p := range paths {
		m.mark.WALs = append(m.mark.WALs, walSize(p))
	}
	return m
}

// read is how many tries like this one ended with the process, and until
// when that keeps the file closed.
func (m *replayMarker) read() (deaths int, until time.Time) {
	st, err := os.Stat(m.path)
	if err != nil || st.Size() > 1<<16 || time.Since(st.ModTime()) > replayForget {
		return 0, time.Time{}
	}
	b, err := os.ReadFile(m.path)
	if err != nil {
		return 0, time.Time{}
	}
	var old replayMark
	if json.Unmarshal(b, &old) != nil || old.Deaths <= 0 || old.Ceiling < m.mark.Ceiling || old.Build != m.mark.Build || !sameWALs(old.WALs, m.mark.WALs) {
		return 0, time.Time{}
	}
	wait := min(replayWait<<min(max(old.Deaths-replayMaxDeaths, 0), 5), replayForget)
	return old.Deaths, st.ModTime().Add(wait)
}

// sameWALs reports whether the WALs of sizes now hold those of sizes old:
// a WAL grows with each write, and one that shrank was folded since.
func sameWALs(old, now []int64) bool {
	return slices.EqualFunc(old, now, func(a, b int64) bool { return a <= b })
}

// write counts the try about to run as a death until remove. A marker
// that cannot be written, as on a full disk, stops nothing.
func (m *replayMarker) write(deaths int) {
	m.mark.Deaths = deaths
	b, err := json.Marshal(m.mark)
	if err != nil {
		return
	}
	f, err := os.OpenFile(m.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return
	}
	_, werr := f.Write(b)
	if err := errors.Join(werr, f.Sync(), f.Close()); err != nil {
		_ = os.Remove(m.path)
	}
}

func (m *replayMarker) remove() { _ = os.Remove(m.path) }

// IsReplayMarker reports whether name is a raised replay's marker, and
// the name of the database file it is for.
func IsReplayMarker(name string) (string, bool) {
	return strings.CutSuffix(name, replayMarkerName)
}

// buildID tells one build of Logpond, and so its DuckDB, from another, by
// its executable file: a build in a container knows neither its commit
// nor, in this package, its version.
func buildID() string {
	exe, err := os.Executable()
	if err != nil {
		return ""
	}
	st, err := os.Stat(exe)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%d %d", st.Size(), st.ModTime().UnixNano())
}

// FoldWALRaised is FoldWALWith, with more memory than o's limit when the
// replay or the checkpoint needs it.
func FoldWALRaised(ctx context.Context, path string, o PrivateOptions, raise RaiseReplay) error {
	return raised(ctx, []string{path}, o, raise, func(o PrivateOptions) error { return FoldWALWith(ctx, path, o) })
}

// CountFilesRaised is CountFiles, with more memory than o's limit when a
// replay needs it. The files and their WALs are left as they are.
func CountFilesRaised(ctx context.Context, paths []string, o PrivateOptions, raise RaiseReplay) (counts []int64, err error) {
	err = raised(ctx, paths, o, raise, func(o PrivateOptions) error {
		counts, err = CountFiles(ctx, paths, o)
		return err
	})
	return counts, err
}

func raised(ctx context.Context, paths []string, o PrivateOptions, raise RaiseReplay, run func(PrivateOptions) error) error {
	limit, err := config.ParseDuckDBSize(o.MemoryLimit)
	if raise == nil || err != nil || limit <= 0 {
		return run(o)
	}
	pending := withWAL(paths)
	failed := int64(0)
	if _, room := replayNeed(pending); len(pending) == 0 || room <= limit {
		if err := run(o); !isMemoryFailure(err) || ctx.Err() != nil || len(pending) == 0 {
			return err
		}
		failed = limit
	}
	return withRaisedMemory(pending, limit, failed, raise, func(limit string) error {
		o.MemoryLimit = limit
		return run(o)
	})
}

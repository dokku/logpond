package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/limits"
)

// settings are the instance-wide DuckDB settings a Connection keeps in
// effect: the memory limit and the thread count (#217). memory_limit and
// threads apply to the whole instance, and the pool's connector applies
// them on every new connection, so the connector reads them here rather
// than from the values the database was opened with: those reset a
// lowered limit whenever the pool opened another connection.
//
// mu is held across "store the new values, then run the SETs", on the
// connector's side and on every setter's, so a connector never applies
// values older than the ones stored. It is a leaf lock: nothing is
// acquired while it is held. A setter takes it only after it holds the
// connection it runs the SETs on (Conn, which takes hmu, and
// ensureOpenLocked or lockSettled, which take mu) and after Freeze; it
// never holds it across an attach, whose ping dials a connection whose
// connector takes it.
type settings struct {
	mu sync.Mutex
	// lazyFunctions is OpenOptions.LazyFunctions, and functions whether
	// Functions has registered them since, under functionsMu: mu is taken
	// by each connection as it opens, and registering opens one.
	lazyFunctions bool
	// lines bounds the large line buffers of a database file's
	// statements at the memory limit it was opened with; nil without
	// one. The limit a seal or a replay sets for a while does not move
	// it, and a reopen keeps the count.
	lines       *lineBudget
	functionsMu sync.Mutex
	functions   bool
	// limit is the memory_limit in effect, "" for DuckDB's default.
	limit string
	// threads is the thread count for limit, 0 for DuckDB's default.
	threads int
	// sealThreads is set while a frozen connection seals (ExportParquet):
	// the seal runs on one thread, whatever limit is set meanwhile, until
	// Thaw.
	sealThreads bool
	// sealCopyThreads is the thread count while a seal's final copy runs
	// (#141), set by ExportParquetWith just before the copy and cleared
	// after it; 0 or 1 is one thread. It holds only while sealThreads is
	// set, so a new pool connection or a limit set during the copy keeps
	// it.
	sealCopyThreads int
	// oneThread is set while a CHECKPOINT runs (lowerThreads). It holds
	// for a limit or a new connection meanwhile as well.
	oneThread bool

	// eventSize and maxThreads are what threads is derived from
	// (limits.ReaderThreads); either at 0 leaves DuckDB's default.
	eventSize  int64
	maxThreads int

	// connectorRuns counts the connections the connector set up, for
	// tests.
	connectorRuns atomic.Int64
}

func newSettings(opts OpenOptions) *settings {
	s := &settings{eventSize: opts.EventSize, maxThreads: opts.MaxThreads, lazyFunctions: opts.LazyFunctions}
	s.limit, s.threads = opts.MemoryLimit, s.threadsFor(opts.MemoryLimit)
	if n, err := config.ParseDuckDBSize(opts.MemoryLimit); err == nil && n > 0 {
		s.lines = &lineBudget{limit: n}
	}
	return s
}

// threadsFor is the thread count for memory limit limit: as many reader
// threads as it holds, or 0 (DuckDB's default) when there is no limit,
// no expected event size or no thread cap.
func (s *settings) threadsFor(limit string) int {
	if limit == "" || s.eventSize <= 0 || s.maxThreads <= 0 {
		return 0
	}
	n, err := config.ParseDuckDBSize(limit)
	if err != nil {
		return 0
	}
	return limits.ReaderThreads(n, s.eventSize, s.maxThreads)
}

// effectiveThreadsLocked is the thread count to apply: one while a
// CHECKPOINT runs or a seal owns the instance, or the copy's count while its final copy runs.
func (s *settings) effectiveThreadsLocked() int {
	if s.sealThreads {
		return max(s.sealCopyThreads, 1)
	}
	if s.oneThread {
		return 1
	}
	return s.threads
}

// execer runs one statement; *sql.Conn's ExecContext and the
// connector's driver.ExecerContext are both adapted to it.
type execer func(ctx context.Context, stmt string) error

// applyLocked runs the SETs for the values stored. With s.mu held.
func (s *settings) applyLocked(ctx context.Context, exec execer) error {
	if s.limit == "" {
		if err := exec(ctx, "RESET memory_limit"); err != nil {
			return fmt.Errorf("resetting memory_limit: %w", err)
		}
	} else if err := exec(ctx, "SET memory_limit="+quoteString(s.limit)); err != nil {
		return fmt.Errorf("setting memory_limit %s: %w", s.limit, err)
	}
	return s.applyThreadsLocked(ctx, exec)
}

// applyNewLocked is applyLocked for a new connection: it sets what is
// stored and resets nothing. The instance is at DuckDB's defaults until
// a setter changes it, and a setter that goes back to a default resets
// it on the instance itself. With s.mu held.
func (s *settings) applyNewLocked(ctx context.Context, exec execer) error {
	if s.limit != "" {
		if err := exec(ctx, "SET memory_limit="+quoteString(s.limit)); err != nil {
			return fmt.Errorf("setting memory_limit %s: %w", s.limit, err)
		}
	}
	if s.effectiveThreadsLocked() > 0 {
		return s.applyThreadsLocked(ctx, exec)
	}
	return nil
}

// applyNew is applyNewLocked taking s.mu, for the connector's apply
// before its ATTACH: the lock is released again before the ATTACH runs.
func (s *settings) applyNew(ctx context.Context, exec execer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyNewLocked(ctx, exec)
}

// lowerThreads puts the instance on one thread for a CHECKPOINT, until
// raiseThreads. DuckDB 1.5 can crash the process when a checkpoint on
// several threads runs out of memory: one thread frees segments that
// another still writes (duckdb/duckdb#28847, fixed after 1.5.6; this can
// go with that fix).
//
// DuckDB stops its threads for it, each once its task is done, and a task
// can be a whole scan. New statements wait with it, so the caller first
// sees to it that no read runs.
func (s *settings) lowerThreads(ctx context.Context, exec execer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.effectiveThreadsLocked() == 1 {
		return nil
	}
	s.oneThread = true
	err := s.applyThreadsLocked(ctx, exec)
	if err != nil {
		s.oneThread = false
	}
	return err
}

// raiseThreads ends lowerThreads. Starting threads waits for nothing.
// When its SET fails, the next connection or limit applies the count.
func (s *settings) raiseThreads(ctx context.Context, exec execer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.oneThread {
		return nil
	}
	s.oneThread = false
	return s.applyThreadsLocked(ctx, exec)
}

// single reports whether the instance is on one thread.
func (s *settings) single() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.effectiveThreadsLocked() == 1
}

// applyThreadsLocked runs the SET for the thread count. With s.mu held.
func (s *settings) applyThreadsLocked(ctx context.Context, exec execer) error {
	t := s.effectiveThreadsLocked()
	if t <= 0 {
		if err := exec(ctx, "RESET threads"); err != nil {
			return fmt.Errorf("resetting threads: %w", err)
		}
		return nil
	}
	if err := exec(ctx, "SET threads="+strconv.Itoa(t)); err != nil {
		return fmt.Errorf("setting threads %d: %w", t, err)
	}
	return nil
}

// setLimit stores limit and its thread count and applies them through
// exec, which runs on a connection the caller holds.
func (s *settings) setLimit(ctx context.Context, limit string, exec execer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setLimitLocked(ctx, limit, exec)
}

// setLimitLocked is setLimit with s.mu held: it stores the values
// first, so a connector never applies older ones, then runs the SETs.
func (s *settings) setLimitLocked(ctx context.Context, limit string, exec execer) error {
	s.limit, s.threads = limit, s.threadsFor(limit)
	return s.applyLocked(ctx, exec)
}

// capLimitLocked sets limit and its thread count on the instance and
// stores each value only once its own SET has succeeded, so the stored
// values never claim a limit the instance refused. Lowering the limit
// fails when running statements pin more than it (#297), and DuckDB
// then keeps the old one. With s.mu held, which the connector waits
// for, so no new connection reads the values midway.
func (s *settings) capLimitLocked(ctx context.Context, limit string, exec execer) error {
	if capSetHook != nil {
		if err := capSetHook(); err != nil {
			return fmt.Errorf("setting memory_limit %s: %w", limit, err)
		}
	}
	if limit == "" {
		if err := exec(ctx, "RESET memory_limit"); err != nil {
			return fmt.Errorf("resetting memory_limit: %w", err)
		}
	} else if err := exec(ctx, "SET memory_limit="+quoteString(limit)); err != nil {
		return fmt.Errorf("setting memory_limit %s: %w", limit, err)
	}
	s.limit = limit
	threads := s.threadsFor(limit)
	old := s.threads
	s.threads = threads
	if err := s.applyThreadsLocked(ctx, exec); err != nil {
		s.threads = old
		return err
	}
	return nil
}

// capSetHook, when set, fails capLimitLocked before its SET. Tests use
// it to make a release's fallback fail.
var capSetHook func() error

// Limit returns the memory_limit in effect.
func (s *settings) Limit() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.limit
}

// connExec adapts a held connection's ExecContext.
func connExec(conn *sql.Conn) execer {
	return func(ctx context.Context, stmt string) error {
		_, err := conn.ExecContext(ctx, stmt)
		return err
	}
}

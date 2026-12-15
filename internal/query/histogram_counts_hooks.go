package query

import (
	"context"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// SetStoredCountsOffForTest turns histograms from stored counts off
// (#130) and returns a function that restores the setting.
func SetStoredCountsOffForTest(off bool) func() {
	old := storedCountsOff.Load()
	storedCountsOff.Store(off)
	return func() { storedCountsOff.Store(old) }
}

// SetFillStmtHookForTest sets the function told of each counts fill's
// statement, with the segment's id, and returns a function that
// removes it.
func SetFillStmtHookForTest(fn func(id string)) func() {
	old := fillStmtHook
	fillStmtHook = fn
	return func() { fillStmtHook = old }
}

// SetLevelEvalOpenForTest replaces how the level instance opens and
// returns a function that restores it.
func SetLevelEvalOpenForTest(fn func(ctx context.Context) (*duckdb.Connection, error)) func() {
	old := levelEvalOpen
	levelEvalOpen = fn
	return func() { levelEvalOpen = old }
}

// SetFillStartHookForTest sets the function told of each counts fill
// as it starts, with whether it starts as granted; an error it returns
// fails the fill. It returns a function that removes it.
func SetFillStartHookForTest(fn func(id string, granted bool) error) func() {
	old := fillStartHook
	fillStartHook = fn
	return func() { fillStartHook = old }
}

// FillForTest runs a counts fill of s for a request whose session has
// had a grant when granted is set, and reports whether the request's
// session counts as granted afterwards.
func (e *Executor) FillForTest(ctx context.Context, s catalog.Segment, granted bool) (bool, error) {
	ctx, done := e.withSession(ctx)
	defer done()
	sess := sessionFrom(ctx)
	sess.granted.Store(granted)
	_, err := e.fillCounts(ctx, s)
	return sess.granted.Load(), err
}

// SetMaxLevelUnionForTest sets how many level values a request
// evaluates its filter over and returns a function that restores it.
func SetMaxLevelUnionForTest(n int) func() {
	old := maxLevelUnion
	maxLevelUnion = n
	return func() { maxLevelUnion = old }
}

// FillWaitersForTest returns how many requests have joined the counts
// fills running now.
func (e *Executor) FillWaitersForTest() int {
	h := &e.hcounts
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, c := range h.fills {
		n += c.waiters
	}
	return n
}

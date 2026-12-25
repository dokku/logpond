package segments_test

import (
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/segments"
)

// holdShrink holds every shrink pass e's manager starts from now on
// until the returned func runs, or the test ends: a pass still held
// would block the manager's Close.
func holdShrink(t *testing.T, e *diskEnv) func() {
	t.Helper()
	ch := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	segments.SetTestHooks(e.mgr, segments.TestHooks{BeforeShrink: func() { <-ch }})
	return release
}

// #405: a flush at the end of one window leaves nothing behind that
// shrinks the next window's segment. The 13:59:59 flush has nothing to
// shrink and starts no pass, so the pass held here is the 14:00:01
// flush's, which picked only 13:00. Before the fix the 13:59:59 flush
// started one, which listed the segments once 14:00 was open, took it
// for one ahead of the clock and capped it.
func TestShrink_LatePassLeavesTheNextWindowAlone(t *testing.T) {
	e := newDiskEnv(t, 10*gib)
	release := holdShrink(t, e)
	e.flushAt(t, at(13, 59, 59), "a-0")
	e.flushAt(t, at(14, 0, 1), "b-0")
	release()
	segments.WaitForShrink(e.mgr)
	w13, w14 := windowID(13), windowID(14)
	if got := segments.Conn(e.mgr, w14).MemoryLimit(); got != "128MB" || segments.IsAheadShrunk(e.mgr, w14) {
		t.Errorf("14:00 limit %s, ahead %v while it is the current window; want 128MB, false", got, segments.IsAheadShrunk(e.mgr, w14))
	}
	if got := segments.Conn(e.mgr, w13).MemoryLimit(); got != "64MB" {
		t.Errorf("13:00 limit %s after its window closed, want 64MB", got)
	}
}

// #405: a pass picks 14:00 while it is ahead of the clock, and releases
// it only after the clock has reached its window and a flush has put its
// limit back. The segment ends on its full limit.
func TestShrink_ClockReachesAPickedSegment(t *testing.T) {
	e, _ := jumpBack(t)
	w14 := windowID(14)
	release := holdShrink(t, e)
	e.flushAt(t, at(13, 40, 0), "c-0")
	if !segments.IsAheadShrunk(e.mgr, w14) {
		t.Fatal("the 13:40 flush did not pick 14:00 as ahead of the clock")
	}
	e.flushAt(t, at(14, 5, 0), "d-0")
	release()
	segments.WaitForShrink(e.mgr)
	if got := segments.Conn(e.mgr, w14).MemoryLimit(); got != "128MB" || segments.IsAheadShrunk(e.mgr, w14) {
		t.Errorf("14:00 limit %s, ahead %v once current; want 128MB, false", got, segments.IsAheadShrunk(e.mgr, w14))
	}
}

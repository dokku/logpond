package segments_test

import (
	"context"
	"strconv"
	"testing"
	"time"
)

// CountActive counts an open segment with the statement Executor.Count
// sends, and answers a segment that is not open as QueryActive does.
func TestCountActive_OpenAndNotOpen(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, _ := newTestManager(t, clock)
	id := mgr.CurrentSegmentID()
	flushN(t, mgr, clock, 30)
	for _, limit := range []int{1, 29, 30, 10001} {
		n, open, err := mgr.CountActive(ctx, id, "SELECT count(*) FROM (SELECT 1 FROM events WHERE raw = ? LIMIT "+strconv.Itoa(limit)+")", "x")
		if err != nil || !open || n != int64(min(limit, 30)) {
			t.Errorf("limit %d: CountActive = %d, %v, %v; want %d, open", limit, n, open, err, min(limit, 30))
		}
	}
	n, open, err := mgr.CountActive(ctx, "20260512T13", "SELECT count(*) FROM events")
	if err != nil || open || n != 0 {
		t.Errorf("CountActive of a segment not open = %d, %v, %v; want 0, not open, no error", n, open, err)
	}
}

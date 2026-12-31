package segments_test

import (
	"context"
	"database/sql"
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
		n, open, err := mgr.CountActive(ctx, id, "SELECT count(*) FROM (SELECT 1 FROM events WHERE rest = ? LIMIT "+strconv.Itoa(limit)+")", "x")
		if err != nil || !open || n != int64(min(limit, 30)) {
			t.Errorf("limit %d: CountActive = %d, %v, %v; want %d, open", limit, n, open, err, min(limit, 30))
		}
	}
	n, open, err := mgr.CountActive(ctx, "20260512T13", "SELECT count(*) FROM events")
	if err != nil || open || n != 0 {
		t.Errorf("CountActive of a segment not open = %d, %v, %v; want 0, not open, no error", n, open, err)
	}
}

// QueryActiveUnordered hands scan an open segment's rows with insertion
// order off, and answers a segment that is not open as CountActive does
// (#240).
func TestQueryActiveUnordered_OpenAndNotOpen(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	mgr, _, _ := newTestManager(t, clock)
	id := mgr.CurrentSegmentID()
	flushN(t, mgr, clock, 30)
	var n, unordered int64
	scan := func(rows *sql.Rows) error {
		n, unordered = 0, 0
		for rows.Next() {
			if err := rows.Scan(&n, &unordered); err != nil {
				return err
			}
		}
		return nil
	}
	open, err := mgr.QueryActiveUnordered(ctx, id, scan, "SELECT count(*), (current_setting('preserve_insertion_order')::VARCHAR = 'false')::BIGINT FROM (SELECT 1 FROM events WHERE rest = ? LIMIT 10)", "x")
	if err != nil || !open || n != 10 || unordered != 1 {
		t.Errorf("QueryActiveUnordered = %d rows, unordered %d, %v, %v; want 10, 1, open", n, unordered, open, err)
	}
	called := false
	open, err = mgr.QueryActiveUnordered(ctx, "20260512T13", func(*sql.Rows) error { called = true; return nil }, "SELECT 1")
	if err != nil || open || called {
		t.Errorf("QueryActiveUnordered of a segment not open = %v, %v, scanned %v; want not open, no error, no scan", open, err, called)
	}
}

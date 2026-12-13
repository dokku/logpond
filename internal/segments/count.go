package segments

import (
	"context"
	"fmt"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// CountActive runs sqlText, a statement returning one count, against
// the active segment with id, with insertion order off for that
// statement (duckdb's CountUnordered), so a LIMIT in it runs on every
// thread the segment has (#241). It answers as QueryActive does:
// (0, false, nil) for a segment not open as active, an error wrapping
// ErrSegmentUnavailable, ErrSegmentReopening or duckdb.ErrBroken for
// one that cannot be read now.
func (m *Manager) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	seg, open, err := m.activeForRead(id)
	if seg == nil {
		return 0, open, err
	}
	n, err := seg.conn.CountUnordered(ctx, sqlText, args...)
	if err != nil {
		return 0, true, readError(seg, id, err)
	}
	return n, true, nil
}

// activeForRead is the active segment a read of id runs on. With a nil
// segment, open and err are the read's answer: not open, or open but
// unavailable (opening, or reopening after a full disk) or broken (a
// reopen pending for another reason).
func (m *Manager) activeForRead(id string) (seg *activeSegment, open bool, err error) {
	m.mu.Lock()
	seg, ok := m.active[id]
	pending, reopening := m.reopenPending[id]
	var pendingErr error
	if reopening {
		pendingErr = pending.reopenErr
	}
	openPending := m.openPending[id]
	m.mu.Unlock()
	if openPending || (reopening && diskspace.IsFull(pendingErr)) {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, ErrSegmentUnavailable)
	}
	if reopening {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, duckdb.ErrBroken)
	}
	if !ok {
		return nil, false, nil
	}
	if broken, rerr := seg.conn.ReopenState(); broken && diskspace.IsFull(rerr) {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, ErrSegmentUnavailable)
	}
	return seg, true, nil
}

// readError is the error a failed read of seg returns: unavailable when
// the read failed because a reopen failed on a full disk, broken when
// it failed for another reason, else the read's own error.
func readError(seg *activeSegment, id string, err error) error {
	if broken, rerr := seg.conn.ReopenState(); broken {
		if diskspace.IsFull(rerr) {
			return fmt.Errorf("querying active segment %s: %w", id, ErrSegmentUnavailable)
		}
		return fmt.Errorf("querying active segment %s: %w", id, duckdb.ErrBroken)
	}
	return fmt.Errorf("querying active segment %s: %w", id, err)
}

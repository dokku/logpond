package rehydration

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// casAttempts is how many times a limit change re-reads and retries
// when another writer changed the row in between.
const casAttempts = 3

// beforeCAS, when set by a test, runs between a limit change's read and
// its compare-and-set, to force a lost update.
var beforeCAS func(id string)

// OpKind names a change to a rehydrated segment's limit.
type OpKind string

// The three operations of PATCH /api/rehydrated/{id}.
const (
	// OpExtend adds Days to the current limit (or to now when it has
	// passed).
	OpExtend OpKind = "extend"
	// OpPin keeps the segment until removed.
	OpPin OpKind = "pin"
	// OpSetLimit sets the limit to Days from now, on a pinned or a timed
	// segment.
	OpSetLimit OpKind = "set_limit"
)

// Op is one limit change.
type Op struct {
	Kind OpKind
	Days int
}

// AuditAction is the audit log action for the operation.
func (o Op) AuditAction() string {
	switch o.Kind {
	case OpPin:
		return "rehydrated.pin"
	case OpSetLimit:
		return "rehydrated.set_limit"
	}
	return "rehydrated.extend"
}

// AuditDetails is the request part of the operation's audit details.
func (o Op) AuditDetails() map[string]any {
	switch o.Kind {
	case OpExtend:
		return map[string]any{"extend_days": o.Days}
	case OpSetLimit:
		return map[string]any{"ttl_days": o.Days}
	}
	return nil
}

// isRehydrated reports whether the row is rehydrated with a local path.
func isRehydrated(seg catalog.Segment) bool {
	return seg.State == catalog.StateRehydrated && seg.LocalPath.Valid && seg.LocalPath.String != ""
}

func evictPtr(seg catalog.Segment) *time.Time {
	if !seg.EvictAfter.Valid {
		return nil
	}
	t := seg.EvictAfter.Time
	return &t
}

// Change is the before/after map the audit log diffs for a limit change.
func Change(seg catalog.Segment) map[string]any {
	var evict any
	if seg.EvictAfter.Valid {
		evict = seg.EvictAfter.Time.UTC().Format(time.RFC3339)
	}
	return map[string]any{"id": seg.ID, "evict_after": evict, "persistent": isRehydrated(seg) && !seg.EvictAfter.Valid}
}

// Update applies op to a rehydrated segment and returns the row before
// and after. It never resurrects an evicted segment, and concurrent
// updates both apply (each retry works from the value the other wrote).
func Update(ctx context.Context, cat *catalog.Catalog, id string, op Op, now time.Time) (before, after catalog.Segment, err error) {
	switch op.Kind {
	case OpExtend, OpSetLimit:
		field := "extend_days"
		if op.Kind == OpSetLimit {
			field = "ttl_days"
		}
		if err := checkDays(field, op.Days); err != nil {
			return before, after, err
		}
	case OpPin:
	default:
		return before, after, errf(CodeBadRequest, "unknown operation")
	}
	for i := 0; i < casAttempts; i++ {
		before, err = cat.GetSegment(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return before, after, errf(CodeNotFound, "segment not found")
		}
		if err != nil {
			return before, after, err
		}
		if !isRehydrated(before) {
			if i > 0 {
				return before, after, errf(CodeNotRehydrated, "segment %s was evicted", id)
			}
			return before, after, errf(CodeNotRehydrated, "segment %s is not rehydrated (state=%s)", id, before.State)
		}
		cur := evictPtr(before)
		var target *time.Time
		switch op.Kind {
		case OpExtend:
			if cur == nil {
				return before, after, errf(CodeSegmentPersistent,
					"segment is kept until removed; send persistent: false with ttl_days to give it a time limit")
			}
			t, err := ExtendedLimit(*cur, now, op.Days)
			if err != nil {
				return before, after, err
			}
			target = &t
		case OpPin:
			if cur == nil {
				return before, before, nil
			}
		case OpSetLimit:
			target = Keep{Days: op.Days}.EvictAt(now)
		}
		if beforeCAS != nil {
			beforeCAS(id)
		}
		ok, err := cat.CompareAndSetEvictAfter(ctx, id, cur, target)
		if err != nil {
			return before, after, err
		}
		if ok {
			after, err = cat.GetSegment(ctx, id)
			return before, after, err
		}
	}
	return before, after, errf(CodeConcurrentUpdate, "the segment changed while updating; try again")
}

// BumpResult says what Bump did.
type BumpResult int

const (
	// Lengthened: the limit moved later, or the segment was pinned.
	Lengthened BumpResult = iota
	// Unchanged: the current limit is already later, or the segment is
	// pinned and the request isn't.
	Unchanged
	// NotRehydrated: the row is no longer rehydrated with a local file.
	NotRehydrated
)

func (r BumpResult) String() string {
	switch r {
	case Lengthened:
		return "lengthened"
	case Unchanged:
		return "unchanged"
	}
	return "not_rehydrated"
}

// Bump applies a rehydrate choice to a segment that is already
// rehydrated, only ever lengthening: the limit becomes the later of the
// current one and now + keep.Days; a pinned segment stays pinned; a
// persistent choice pins.
func Bump(ctx context.Context, cat *catalog.Catalog, id string, keep Keep, now time.Time) (BumpResult, error) {
	for i := 0; i < casAttempts; i++ {
		seg, err := cat.GetSegment(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return NotRehydrated, nil
		}
		if err != nil {
			return NotRehydrated, err
		}
		if !isRehydrated(seg) {
			return NotRehydrated, nil
		}
		cur := evictPtr(seg)
		if cur == nil {
			return Unchanged, nil
		}
		target := keep.EvictAt(now)
		if target != nil && !target.After(*cur) {
			return Unchanged, nil
		}
		if beforeCAS != nil {
			beforeCAS(id)
		}
		ok, err := cat.CompareAndSetEvictAfter(ctx, id, cur, target)
		if err != nil {
			return NotRehydrated, err
		}
		if ok {
			return Lengthened, nil
		}
	}
	return NotRehydrated, errf(CodeConcurrentUpdate, "concurrent_update: segment %s changed while updating its limit", id)
}

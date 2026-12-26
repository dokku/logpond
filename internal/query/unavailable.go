package query

import (
	"context"
	"errors"
	"sort"
	"sync"

	"github.com/dokku/logpond/internal/diskspace"
)

// Open segments that cannot be read while the disk is full (#144). The
// segment manager answers such a segment with an error wrapping
// diskspace.ErrSegmentUnavailable; a search, histogram, count or facet
// skips it and reports its id, so the rest of the results still come
// back with a warning.

type unavailableKey struct{}

// Unavailable collects the ids of the segments a request skipped, with
// the reason: an open segment unreadable while the disk is full, a
// sealed one too large for memory_limits.sealed_reads (#173), or one
// whose columns searches cannot read (#411).
type Unavailable struct {
	mu       sync.Mutex
	ids      map[string]bool
	seed     map[string]bool // for an export: the ids known unavailable when it started
	tooLarge map[string]TooLargeSegment
	wrong    map[string]string // of ids, those skipped for their columns (#411)
	memory   map[string]string // of ids, those that need more memory to open, with what to do (#443)
}

// WithUnavailable returns ctx carrying a collector, or the one ctx
// already carries.
func WithUnavailable(ctx context.Context) (context.Context, *Unavailable) {
	if u, ok := ctx.Value(unavailableKey{}).(*Unavailable); ok && u != nil {
		return ctx, u
	}
	u := &Unavailable{ids: map[string]bool{}}
	return context.WithValue(ctx, unavailableKey{}, u), u
}

// IDs returns the skipped segment ids, sorted; nil when none.
func (u *Unavailable) IDs() []string {
	if u == nil {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(u.ids))
	for id := range u.ids {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// TooLarge returns the segments skipped as too large, sorted by id; nil
// when none.
func (u *Unavailable) TooLarge() []TooLargeSegment {
	if u == nil {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.tooLarge) == 0 {
		return nil
	}
	out := make([]TooLargeSegment, 0, len(u.tooLarge))
	for _, s := range u.tooLarge {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// UnavailableFrom returns the collector ctx carries, or nil.
func UnavailableFrom(ctx context.Context) *Unavailable {
	u, _ := ctx.Value(unavailableKey{}).(*Unavailable)
	return u
}

// skipSealed reports whether a sealed statement's err skips its
// segment rather than fail the request: a segment removed while the
// statement waited, or one too large for the pool or with the wrong
// columns (#411), which is recorded on ctx's collector.
func skipSealed(ctx context.Context, err error) bool {
	if errors.Is(err, errSegmentGone) || skipWrongColumns(UnavailableFrom(ctx), err) {
		return true
	}
	var tl *TooLargeError
	if !errors.As(err, &tl) {
		return false
	}
	if u, ok := ctx.Value(unavailableKey{}).(*Unavailable); ok && u != nil {
		u.mu.Lock()
		if u.tooLarge == nil {
			u.tooLarge = map[string]TooLargeSegment{}
		}
		for _, s := range tl.Segments {
			u.tooLarge[s.ID] = s
		}
		u.mu.Unlock()
	}
	return true
}

// MarkTooLarge records a segment skipped as too large on ctx's
// collector, for a Count that is not this package's executor (tests).
func MarkTooLarge(ctx context.Context, s TooLargeSegment) {
	skipSealed(ctx, &TooLargeError{Segments: []TooLargeSegment{s}})
}

// skipUnavailable reports whether err is an unavailable segment, and
// records it on ctx's collector.
func skipUnavailable(ctx context.Context, id string, err error) bool {
	if !errors.Is(err, diskspace.ErrSegmentUnavailable) {
		return false
	}
	if u, ok := ctx.Value(unavailableKey{}).(*Unavailable); ok && u != nil {
		u.mu.Lock()
		u.ids[id] = true
		var nm diskspace.NeedsMemoryError
		if errors.As(err, &nm) {
			if u.memory == nil {
				u.memory = map[string]string{}
			}
			u.memory[id] = nm.Advice
		}
		u.mu.Unlock()
	}
	return true
}

// unavailableLister is implemented by the segment manager.
type unavailableLister interface {
	UnavailableIDs() []string
}

// UnavailableNow lists the open segments that cannot be read now. An
// export checks it before it starts, to warn in its headers.
func (e *Executor) UnavailableNow() []string {
	if l, ok := e.active.(unavailableLister); ok {
		return l.UnavailableIDs()
	}
	return nil
}

// WithExportUnavailable returns ctx for an export that started with the
// segments ids unavailable: those are skipped; one that becomes
// unavailable during the export fails it.
func WithExportUnavailable(ctx context.Context, ids []string) context.Context {
	u := &Unavailable{ids: map[string]bool{}, seed: map[string]bool{}}
	for _, id := range ids {
		u.seed[id] = true
	}
	return context.WithValue(ctx, unavailableKey{}, u)
}

// skipForExport reports whether an export skips the unavailable segment
// id: only if it was unavailable when the export started.
func skipForExport(ctx context.Context, id string, err error) bool {
	if !errors.Is(err, diskspace.ErrSegmentUnavailable) {
		return false
	}
	u, ok := ctx.Value(unavailableKey{}).(*Unavailable)
	if !ok || u == nil || u.seed == nil {
		return false
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.seed[id] {
		u.ids[id] = true
		return true
	}
	return false
}

// MarkUnavailable records id as skipped on ctx's collector, for a
// Count that is not this package's executor (tests).
func MarkUnavailable(ctx context.Context, id string) {
	skipUnavailable(ctx, id, diskspace.ErrSegmentUnavailable)
}

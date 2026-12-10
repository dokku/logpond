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

// Unavailable collects the ids of the open segments a request skipped.
type Unavailable struct {
	mu   sync.Mutex
	ids  map[string]bool
	seed map[string]bool // for an export: the ids known unavailable when it started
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

// skipUnavailable reports whether err is an unavailable segment, and
// records it on ctx's collector.
func skipUnavailable(ctx context.Context, id string, err error) bool {
	if !errors.Is(err, diskspace.ErrSegmentUnavailable) {
		return false
	}
	if u, ok := ctx.Value(unavailableKey{}).(*Unavailable); ok && u != nil {
		u.mu.Lock()
		u.ids[id] = true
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

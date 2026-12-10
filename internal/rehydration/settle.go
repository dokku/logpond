package rehydration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
)

// Retrieve downloads a segment into the rehydrated directory and
// returns the catalog fields of the downloaded copy (its EvictAfter is
// ignored; Settle sets the limit).
type Retrieve func(ctx context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error)

// SettleOptions are Settle's optional hooks.
type SettleOptions struct {
	// Busy reports whether a query is reading the segment. When it is,
	// Settle leaves an "archived, local copy kept" segment's old file in
	// place instead of removing it under the query (like the evictor).
	Busy func(id string) bool
	// Now defaults to time.Now.
	Now func() time.Time
	// Logger receives notes about files Settle leaves or can't remove.
	Logger interface {
		Warn(msg string, args ...any)
	}
}

// SettleResult says what Settle did with the segment.
type SettleResult struct {
	// Downloaded is true when retrieve ran.
	Downloaded bool
	// Bump is the bump result when the segment was already rehydrated.
	Bump BumpResult
}

// Settle is the per-segment flow both rehydrate jobs run (#156). It
// holds the segment's lock from the first read to the last write, so
// two jobs never download the same segment at once: the second waits,
// re-reads, finds the segment rehydrated and only bumps its limit.
//
//  1. Rehydrated with its file present: Bump (lengthen-only); nothing
//     is downloaded.
//  2. Rehydrated but its file is missing: download again and restore the
//     file without touching the limit, then Bump.
//  3. Otherwise download and mark it rehydrated with keep's limit, only
//     if it still isn't (a no-match falls back to Bump; defensive, not
//     expected). An "archived, local copy kept" segment's old file is
//     removed after the mark.
//
// If the catalog write fails after a download, the downloaded parquet
// and manifest are removed before the lock is released.
func Settle(ctx context.Context, cat *catalog.Catalog, id string, keep Keep, retrieve Retrieve, opts SettleOptions) (SettleResult, error) {
	var res SettleResult
	if opts.Now == nil {
		opts.Now = time.Now
	}
	unlock, err := segmentlock.Lock(ctx, id)
	if err != nil {
		return res, err
	}
	defer unlock()

	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		return res, fmt.Errorf("segment %s: %w", id, err)
	}
	restore := false
	if isRehydrated(seg) {
		if fileExists(seg.LocalPath.String) {
			b, err := Bump(ctx, cat, id, keep, opts.Now())
			if err != nil {
				return res, err
			}
			res.Bump = b
			if b != NotRehydrated {
				return res, nil
			}
			// Defensive: not expected while the lock is held.
			if seg, err = cat.GetSegment(ctx, id); err != nil {
				return res, fmt.Errorf("segment %s: %w", id, err)
			}
		} else {
			restore = true
		}
	}

	u, err := retrieve(ctx, seg)
	if err != nil {
		return res, err
	}
	res.Downloaded = true

	if restore {
		ok, err := cat.RestoreRehydratedFile(ctx, id, u)
		if err != nil {
			removeDownload(u.LocalPath, id, opts)
			return res, fmt.Errorf("segment %s catalog update: %w", id, err)
		}
		if ok {
			res.Bump, err = Bump(ctx, cat, id, keep, opts.Now())
			return res, err
		}
	}

	u.EvictAfter = keep.EvictAt(opts.Now())
	ok, err := cat.MarkSegmentRehydratedIfNot(ctx, id, u)
	if err != nil {
		removeDownload(u.LocalPath, id, opts)
		return res, fmt.Errorf("segment %s catalog update: %w", id, err)
	}
	if !ok {
		// Defensive: with the lock held and imports refusing existing
		// IDs, the row can't have become rehydrated in between.
		res.Bump, err = Bump(ctx, cat, id, keep, opts.Now())
		return res, err
	}
	// An "archived, local copy kept" segment now points at the
	// rehydrated/ copy; its old file would otherwise be left untracked.
	if !restore && seg.LocalPath.Valid && seg.LocalPath.String != "" && seg.LocalPath.String != u.LocalPath {
		if opts.Busy != nil && opts.Busy(id) {
			if opts.Logger != nil {
				opts.Logger.Warn("rehydrate: leaving the previous local file of a busy segment", "id", id, "path", seg.LocalPath.String)
			}
		} else if err := os.Remove(seg.LocalPath.String); err != nil && !errors.Is(err, os.ErrNotExist) && opts.Logger != nil {
			opts.Logger.Warn("rehydrate: removing the previous local file", "id", id, "path", seg.LocalPath.String, "err", err)
		}
	}
	return res, nil
}

// removeDownload deletes a downloaded parquet and the manifest beside it.
func removeDownload(path, id string, opts SettleOptions) {
	if path == "" {
		return
	}
	for _, p := range []string{path, filepath.Join(filepath.Dir(path), segments.ManifestFilename(id))} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) && opts.Logger != nil {
			opts.Logger.Warn("rehydrate: removing a download after a catalog error", "id", id, "path", p, "err", err)
		}
	}
}

func fileExists(path string) bool {
	if path == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

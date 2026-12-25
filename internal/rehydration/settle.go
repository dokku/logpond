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
	// Hold is query.Executor.HoldForRemoval: it refuses while a query
	// reads the segment, and otherwise keeps new reads waiting until
	// release (#230). When it refuses, Settle leaves an "archived, local
	// copy kept" segment's old file in place instead of removing it under
	// the query (like the evictor).
	Hold func(id string) (release func(), ok bool)
	// Now defaults to time.Now.
	Now func() time.Time
	// Dir is the rehydrated directory retrieve downloads into. When set,
	// a failed or cancelled retrieve, or a catalog write that did not
	// commit, removes the files this retrieve created there and no
	// others (#144).
	Dir string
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

	// The download is named after the id (#410).
	if err := segments.CheckPathID(id); err != nil {
		return res, err
	}
	pending := markPending(opts.Dir, id)
	u, err := retrieve(ctx, seg)
	if err != nil {
		pending.remove(opts)
		return res, err
	}
	res.Downloaded = true

	if restore {
		ok, err := cat.RestoreRehydratedFile(ctx, id, u)
		if err != nil {
			if pending == nil {
				removeDownload(u.LocalPath, id, opts)
			} else if opts.Logger != nil {
				// The row named this path before the write, so a read
				// cannot tell whether it committed; the files passed
				// retrieve's checks, so they are kept.
				opts.Logger.Warn("rehydrate: keeping a restored download after a catalog error", "id", id, "path", u.LocalPath, "err", err)
			}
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
		if pending == nil {
			removeDownload(u.LocalPath, id, opts)
		} else {
			pending.removeUnlessCommitted(ctx, cat, id, err, opts)
		}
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
		removeOldCopy(id, seg.LocalPath.String, opts)
	}
	return res, nil
}

// holdRetry is how long a refused hold waits before its one retry.
var holdRetry = 100 * time.Millisecond

// removeOldCopy removes a segment's previous local file unless a query
// reads the segment; the check and the removal are one step (#230).
func removeOldCopy(id, path string, opts SettleOptions) {
	if opts.Hold != nil {
		release, ok := opts.Hold(id)
		if !ok {
			// Another remover gives the hold back at once: it takes the
			// hold and then tries the segment lock, which Settle's
			// caller holds. One retry tells that apart from a query.
			time.Sleep(holdRetry)
			release, ok = opts.Hold(id)
		}
		if !ok {
			if opts.Logger != nil {
				opts.Logger.Warn("rehydrate: leaving the previous local file of a busy segment", "id", id, "path", path)
			}
			return
		}
		defer release()
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) && opts.Logger != nil {
		opts.Logger.Warn("rehydrate: removing the previous local file", "id", id, "path", path, "err", err)
	}
}

// pendingDownload is a retrieve in progress (#144): the files it may
// create in the rehydrated directory and which of them existed before.
type pendingDownload struct {
	paths   []string
	existed map[string]bool
}

// markPending records which of id's Parquet and manifest, and their
// .tmp names, already exist in dir. A nil result (no dir) does nothing.
func markPending(dir, id string) *pendingDownload {
	if dir == "" {
		return nil
	}
	p := &pendingDownload{existed: map[string]bool{}}
	for _, name := range []string{segments.ParquetFilename(id), segments.ManifestFilename(id)} {
		for _, path := range []string{filepath.Join(dir, name), filepath.Join(dir, name) + ".tmp"} {
			p.paths = append(p.paths, path)
			if _, err := os.Lstat(path); err == nil {
				p.existed[path] = true
			}
		}
	}
	return p
}

// remove deletes the files this retrieve created; a file that existed
// before it started is kept.
func (p *pendingDownload) remove(opts SettleOptions) {
	if p == nil {
		return
	}
	for _, path := range p.paths {
		if p.existed[path] {
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) && opts.Logger != nil {
			opts.Logger.Warn("rehydrate: removing a download that was not kept", "path", path, "err", err)
		}
	}
}

// removeUnlessCommitted runs after MarkSegmentRehydratedIfNot failed: it
// re-reads the row on a context that is not cancelled (the job's may
// be), keeps the files if the write committed (the row is now
// rehydrated) or if the read fails, and otherwise removes them.
func (p *pendingDownload) removeUnlessCommitted(ctx context.Context, cat *catalog.Catalog, id string, writeErr error, opts SettleOptions) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		if opts.Logger != nil {
			opts.Logger.Warn("rehydrate: keeping a download whose catalog write may have committed; remove it if the segment is not rehydrated",
				"id", id, "paths", p.created(), "write_err", writeErr, "err", err)
		}
		return
	}
	if seg.State == catalog.StateRehydrated {
		return
	}
	p.remove(opts)
}

func (p *pendingDownload) created() []string {
	var out []string
	for _, path := range p.paths {
		if !p.existed[path] {
			out = append(out, path)
		}
	}
	return out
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

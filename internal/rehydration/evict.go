package rehydration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// NextState is the state a rehydrated segment returns to when its local
// copy goes: archived when an archive copy exists, lost otherwise (an
// import with no archive copy).
func NextState(seg catalog.Segment) string {
	hasArchive := (seg.S3URL.Valid && seg.S3URL.String != "") ||
		(seg.ArchiveRef.Valid && seg.ArchiveRef.String != "")
	if hasArchive {
		return catalog.StateArchived
	}
	return catalog.StateLost
}

// removeLocalFiles deletes a rehydrated segment's parquet and the
// manifest beside it.
func removeLocalFiles(seg catalog.Segment) error {
	if !seg.LocalPath.Valid || seg.LocalPath.String == "" {
		return nil
	}
	if err := os.Remove(seg.LocalPath.String); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("removing %s: %w", seg.LocalPath.String, err)
	}
	manifestPath := filepath.Join(filepath.Dir(seg.LocalPath.String), segments.ManifestFilename(seg.ID))
	if err := os.Remove(manifestPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("removing %s: %w", manifestPath, err)
	}
	return nil
}

// Evict removes a rehydrated segment's local copy (manual evict): the
// files first, then the catalog row goes back to archived (or lost).
// The caller holds the segment's lock.
func Evict(ctx context.Context, cat *catalog.Catalog, seg catalog.Segment) error {
	if err := removeLocalFiles(segments.RemovableLocal(seg, nil)); err != nil {
		return err
	}
	return cat.ClearLocalFile(ctx, seg.ID, NextState(seg))
}

// EvictExpired is the TTL evictor's eviction: it claims the row in the
// catalog only if evict_after still holds the value the sweep read (so
// an Extend that landed since wins), then removes the files. A file that
// can't be removed after a successful claim is left as an orphan in
// rehydrated/ and reported; a later rehydrate overwrites it. The caller
// holds the segment's lock.
func EvictExpired(ctx context.Context, cat *catalog.Catalog, seg catalog.Segment) (bool, error) {
	ok, err := cat.ClaimExpiredRehydrated(ctx, seg.ID, evictPtr(seg), NextState(seg))
	if err != nil || !ok {
		return false, err
	}
	return true, removeLocalFiles(segments.RemovableLocal(seg, nil))
}

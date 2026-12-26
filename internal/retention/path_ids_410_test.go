package retention

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
)

// #410: retention retires a row whose id names a path without deleting
// the file at its local path, archives nothing under such an id, and
// goes on with the other segments.
func TestEvaluator410_LeavesFilesOutsideTheFolders(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	dir := t.TempDir()
	file := func(name string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	victim, beside, sealed, ok := file("outside.parquet"), file("outside.manifest.json"), file("sealed.parquet"), file("segment-ok.parquet")
	old := now.Add(-72 * time.Hour)
	insertSegment(t, c, "x/../../outside", old, segOpts{state: catalog.StateRehydrated, localPath: victim, sizeBytes: 10 << 20})
	insertSegment(t, c, "x/../../sealed", old.Add(time.Hour), segOpts{state: catalog.StateSealed, localPath: sealed, sizeBytes: 10 << 20})
	insertSegment(t, c, "ok", old.Add(2*time.Hour), segOpts{state: catalog.StateRehydrated, localPath: ok, sizeBytes: 10 << 20})
	backend := &countingBackend410{}
	e, err := New(Options{Catalog: c, MaxSize: 1, ArchiveBeforeDelete: true, Backend: backend, BackendActive: true, Now: fixedNow(now), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{victim, beside, sealed} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("deleted: %v", err)
		}
	}
	if _, err := os.Stat(ok); !os.IsNotExist(err) {
		t.Errorf("the next segment was not deleted: %v", err)
	}
	if s, err := c.GetSegment(context.Background(), "x/../../outside"); err != nil || s.State != catalog.StateLost || s.LocalPath.Valid {
		t.Errorf("row %+v, %v", s, err)
	}
	if backend.archived != 0 {
		t.Errorf("archived %d segments", backend.archived)
	}
}

type countingBackend410 struct {
	archive.NoneBackend
	archived int
}

func (b *countingBackend410) Archive(context.Context, archive.SegmentRef) (archive.ArchiveResult, error) {
	b.archived++
	return archive.ArchiveResult{}, nil
}

// #410: an imported row that claims a false size, or whose file is a
// link, sparse or gone, does not make max_size delete anything: neither
// the segments this server collected nor, now that imports go first
// (#417), itself. When the collected segments alone are over the cap, an
// import goes in its turn and counts for what its file really holds, so
// the oldest collected one still goes and the other stays.
func TestEvaluator410_FalseSizes(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	sparse := func(p string) error {
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			return err
		}
		return os.Truncate(p, 1<<40)
	}
	for name, c := range map[string]struct {
		size int64
		file func(p string) error
	}{
		"too large":      {1 << 50, func(p string) error { return os.WriteFile(p, []byte("data"), 0o644) }},
		"negative":       {-(1 << 50), func(p string) error { return os.WriteFile(p, []byte("data"), 0o644) }},
		"gone":           {1 << 50, func(string) error { return nil }},
		"sparse":         {1 << 40, sparse},
		"link to sparse": {1 << 40, func(p string) error { return errors.Join(sparse(p+".target"), os.Symlink(p+".target", p)) }},
		"link to a big file": {1 << 20, func(p string) error {
			return errors.Join(os.WriteFile(p+".target", make([]byte, 1<<20), 0o644), os.Symlink(p+".target", p))
		}},
		"folder": {1 << 40, func(p string) error { return os.Mkdir(p, 0o755) }},
	} {
		t.Run(name, func(t *testing.T) {
			cat := openCatalog(t)
			p := filepath.Join(t.TempDir(), "segment-planted.parquet")
			if err := c.file(p); err != nil {
				t.Fatal(err)
			}
			insertSegment(t, cat, "planted", now.Add(-10*time.Hour), segOpts{state: catalog.StateRehydrated, localPath: p, sizeBytes: c.size})
			insertSegment(t, cat, "a", now.Add(-72*time.Hour), segOpts{localPath: "/tmp/a", sizeBytes: 600})
			insertSegment(t, cat, "b", now.Add(-48*time.Hour), segOpts{localPath: "/tmp/b", sizeBytes: 600})
			over := []string{"a"} // nothing to free
			if name == "too large" || name == "negative" {
				over = []string{"planted", "a"} // 4 bytes
			}
			for max, want := range map[int64][]string{
				1204: {}, // what the three really hold
				1000: over,
			} {
				e, err := New(Options{Catalog: cat, MaxSize: max, Now: fixedNow(now), Logger: silentLogger()})
				if err != nil {
					t.Fatal(err)
				}
				r, err := e.Run(context.Background(), true)
				if err != nil {
					t.Fatal(err)
				}
				if got := ids417(r.Actions); !slices.Equal(got, want) {
					t.Errorf("cap %d: %v, want %v", max, got, want)
				}
			}
		})
	}
}

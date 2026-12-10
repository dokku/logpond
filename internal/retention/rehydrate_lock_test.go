package retention

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segmentlock"
)

// #156: retention leaves a segment a rehydrate job holds for the next
// run, and reports it as skipped rather than failed.
func TestEvaluator_SkipsSegmentBeingRehydrated(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	dir := t.TempDir()
	for _, id := range []string{"held", "free"} {
		file := filepath.Join(dir, id+".parquet")
		if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
		// An "archived, local copy kept" row is a rehydrate candidate.
		insertSegment(t, c, id, now.Add(-72*time.Hour), segOpts{state: catalog.StateArchived, hasArchive: true, localPath: file})
	}
	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, Now: fixedNow(now), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	unlock, _ := segmentlock.Lock(context.Background(), "held")
	r, err := e.Run(context.Background(), false)
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]Action{}
	for _, a := range r.Actions {
		byID[a.SegmentID] = a
	}
	held := byID["held"]
	if held.Skipped != SkippedRehydrating || held.Executed || held.Error != "" {
		t.Fatalf("held action = %+v", held)
	}
	if !byID["free"].Executed || byID["free"].Skipped != "" {
		t.Fatalf("free action = %+v", byID["free"])
	}
	if s, _ := c.GetSegment(context.Background(), "held"); !s.LocalPath.Valid {
		t.Fatal("held segment's file was removed")
	}
	counts := ActionCounts(r)
	if counts["skipped"] != 1 || counts[ActionDelete] != 2 {
		t.Fatalf("counts = %v", counts)
	}
	buf, _ := json.Marshal(r)
	if !strings.Contains(string(buf), `"skipped":"segment is being rehydrated"`) {
		t.Fatalf("json = %s", buf)
	}
	// No skips: the counts and JSON are unchanged from before #156.
	r2, _ := e.Run(context.Background(), false)
	if _, ok := ActionCounts(r2)["skipped"]; ok {
		t.Fatal("skipped present with nothing skipped")
	}
	buf, _ = json.Marshal(r2)
	if strings.Contains(string(buf), `"skipped"`) {
		t.Fatalf("json = %s", buf)
	}
}

// A sealed segment waiting for archive-then-delete is skipped the same
// way, before the backend is called.
func TestEvaluator_ArchiveThenDeleteSkipsSegmentBeingRehydrated(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	file := filepath.Join(t.TempDir(), "s.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	insertSegment(t, c, "sealed", now.Add(-72*time.Hour), segOpts{localPath: file})
	be := &fakeBackend{}
	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, ArchiveBeforeDelete: true, BackendActive: true, Backend: be, Now: fixedNow(now), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	unlock, _ := segmentlock.Lock(context.Background(), "sealed")
	r, err := e.Run(context.Background(), false)
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Action != ActionArchiveThenDelete || r.Actions[0].Skipped != SkippedRehydrating || r.Actions[0].Executed {
		t.Fatalf("actions = %+v", r.Actions)
	}
	if len(be.calls) != 0 {
		t.Fatalf("backend called: %v", be.calls)
	}
	if s, _ := c.GetSegment(context.Background(), "sealed"); s.State != catalog.StateSealed || !s.LocalPath.Valid {
		t.Fatalf("segment changed: %+v", s)
	}
}

// hookBackend runs onArchive during each archive call, to change the
// catalog between planning and acting.
type hookBackend struct {
	fakeBackend
	onArchive func()
}

func (h *hookBackend) Archive(ctx context.Context, ref archive.SegmentRef) (archive.ArchiveResult, error) {
	if h.onArchive != nil {
		h.onArchive()
	}
	return h.fakeBackend.Archive(ctx, ref)
}

// A rehydrate that finishes after retention planned an "archived, local
// copy kept" row, and before retention reaches it, turns the row into a
// rehydrated one. Retention re-reads the row under the lock and leaves
// it, instead of deleting the fresh copy on its stale plan.
func TestEvaluator_SkipsSegmentChangedSincePlanning(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	dir := t.TempDir()
	sealedFile := filepath.Join(dir, "sealed.parquet")
	keptFile := filepath.Join(dir, "kept.parquet")
	freshFile := filepath.Join(dir, "rehydrated", "kept.parquet")
	for _, f := range []string{sealedFile, keptFile, freshFile} {
		_ = os.MkdirAll(filepath.Dir(f), 0o755)
		if err := os.WriteFile(f, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// The sealed segment is older, so retention archives it first.
	insertSegment(t, c, "sealed", now.Add(-96*time.Hour), segOpts{localPath: sealedFile})
	insertSegment(t, c, "kept", now.Add(-72*time.Hour), segOpts{state: catalog.StateArchived, hasArchive: true, localPath: keptFile})
	evict := now.Add(7 * 24 * time.Hour)
	be := &hookBackend{onArchive: func() {
		if err := c.MarkSegmentRehydrated(context.Background(), "kept", catalog.RehydrateUpdate{LocalPath: freshFile, RowCount: 10, SizeBytes: 4, EvictAfter: &evict}); err != nil {
			t.Error(err)
		}
	}}
	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, ArchiveBeforeDelete: true, BackendActive: true, Backend: be, Now: fixedNow(now), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]Action{}
	for _, a := range r.Actions {
		byID[a.SegmentID] = a
	}
	if byID["sealed"].Action != ActionArchiveThenDelete || !byID["sealed"].Executed {
		t.Fatalf("sealed action = %+v (order %v)", byID["sealed"], r.Actions)
	}
	if k := byID["kept"]; k.Skipped != SkippedChanged || k.Executed || k.Error != "" {
		t.Fatalf("kept action = %+v", k)
	}
	s, _ := c.GetSegment(context.Background(), "kept")
	if s.State != catalog.StateRehydrated || s.LocalPath.String != freshFile {
		t.Fatalf("kept = %+v", s)
	}
	if _, err := os.Stat(freshFile); err != nil {
		t.Fatalf("fresh copy removed: %v", err)
	}
}

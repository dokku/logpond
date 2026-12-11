package retention

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// heldSet is a fake Options.Hold: it refuses the ids it holds, as the
// executor refuses a segment a query (an export) reads.
type heldSet map[string]bool

func (h heldSet) hold(id string) (func(), bool) {
	if h[id] {
		return nil, false
	}
	return func() {}, true
}

// #230: retention skips a segment a query reads, keeps its file, and
// deletes it on a later pass once nothing reads it.
func TestEvaluator_SkipsSegmentAQueryReads(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	dir := t.TempDir()
	files := map[string]string{}
	for _, id := range []string{"read", "free"} {
		files[id] = filepath.Join(dir, id+".parquet")
		if err := os.WriteFile(files[id], []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
		insertSegment(t, c, id, now.Add(-72*time.Hour), segOpts{localPath: files[id]})
	}
	held := heldSet{"read": true}
	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, Now: fixedNow(now), Logger: silentLogger(), Hold: held.hold})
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
	if a := byID["read"]; a.Skipped != SkippedBusy || a.Executed || a.Error != "" {
		t.Fatalf("read action = %+v", a)
	}
	if !byID["free"].Executed {
		t.Fatalf("free action = %+v", byID["free"])
	}
	if _, err := os.Stat(files["read"]); err != nil {
		t.Fatalf("the file a query reads was removed: %v", err)
	}
	if s, _ := c.GetSegment(context.Background(), "read"); s.State != catalog.StateSealed || !s.LocalPath.Valid {
		t.Fatalf("read segment changed: %+v", s)
	}

	delete(held, "read")
	r, err = e.Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Actions) != 1 || r.Actions[0].SegmentID != "read" || !r.Actions[0].Executed {
		t.Fatalf("second pass = %+v", r.Actions)
	}
	if _, err := os.Stat(files["read"]); !os.IsNotExist(err) {
		t.Fatalf("file still there after the second pass: %v", err)
	}
}

// For archive_then_delete, the archive is made and the local copy a
// query reads is kept; a later pass deletes it (#230).
func TestEvaluator_ArchiveThenDeleteKeepsCopyAQueryReads(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	file := filepath.Join(t.TempDir(), "s.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	insertSegment(t, c, "sealed", now.Add(-72*time.Hour), segOpts{localPath: file})
	be := &fakeBackend{}
	held := heldSet{"sealed": true}
	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, ArchiveBeforeDelete: true, BackendActive: true, Backend: be,
		Now: fixedNow(now), Logger: silentLogger(), Hold: held.hold})
	if err != nil {
		t.Fatal(err)
	}
	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Skipped != SkippedBusy || r.Actions[0].Executed || r.Actions[0].Error != "" {
		t.Fatalf("actions = %+v", r.Actions)
	}
	if len(be.calls) != 1 {
		t.Fatalf("backend calls = %v, want the archive", be.calls)
	}
	s, _ := c.GetSegment(context.Background(), "sealed")
	if s.State != catalog.StateArchived || !s.LocalPath.Valid {
		t.Fatalf("segment = %+v, want archived with its local copy", s)
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("local copy removed: %v", err)
	}

	delete(held, "sealed")
	r, err = e.Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Action != ActionDelete || !r.Actions[0].Executed {
		t.Fatalf("second pass = %+v", r.Actions)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("local copy still there: %v", err)
	}
}

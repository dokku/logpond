package retention

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// fakeBackend captures the calls the evaluator makes; it always
// succeeds and reports an s3:// URL derived from the segment ref so
// MarkSegmentArchived has something concrete to write.
type fakeBackend struct {
	calls    []string
	failNext bool
}

func (f *fakeBackend) Capabilities() archive.Capabilities {
	return archive.Capabilities{Archive: true, Retrieve: true, Verify: true, Name: "fake"}
}

func (f *fakeBackend) CapabilityDetail() archive.CapabilityDetail {
	return archive.CapabilityDetail{Backend: "fake", Archive: "yes", Retrieve: "yes", Verify: "yes"}
}

func (f *fakeBackend) Archive(_ context.Context, ref archive.SegmentRef) (archive.ArchiveResult, error) {
	f.calls = append(f.calls, ref.ID)
	if f.failNext {
		f.failNext = false
		return archive.ArchiveResult{}, errors.New("injected archive failure")
	}
	return archive.ArchiveResult{
		S3URL:          "s3://bucket/segments/" + ref.ID + ".parquet",
		ParquetSHA256:  ref.ParquetSHA256,
		ManifestSHA256: "manifest-sha-" + ref.ID,
	}, nil
}

func (f *fakeBackend) Retrieve(context.Context, archive.SegmentRef, string) (archive.RetrieveResult, error) {
	return archive.RetrieveResult{}, archive.ErrUnsupported
}

func (f *fakeBackend) Verify(context.Context, []string) (archive.VerifyResult, error) {
	return archive.VerifyResult{Backend: "fake"}, nil
}

// fixedNow returns a clock that always reports t.
func fixedNow(t time.Time) func() time.Time { return func() time.Time { return t } }

// silentLogger returns an slog.Logger that discards everything so test
// runs don't fill the buffer with retention chatter.
func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// openCatalog creates a temp catalog ready for inserts.
func openCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	path := filepath.Join(t.TempDir(), "catalog.db")
	c, err := catalog.Open(context.Background(), path, nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// segOpts is the bag of fields a test fixture can override on the
// default seal/rehydrate row.
type segOpts struct {
	state      string
	sealedAt   time.Time
	hasArchive bool
	localPath  string
	sizeBytes  int64
}

// insertSegment writes a row to the catalog. `start` is the segment's
// window start; the window end is start+1h.
func insertSegment(t *testing.T, c *catalog.Catalog, id string, start time.Time, opts segOpts) {
	t.Helper()
	if opts.state == "" {
		opts.state = catalog.StateSealed
	}
	if opts.sealedAt.IsZero() {
		opts.sealedAt = start.Add(time.Hour)
	}
	if opts.sizeBytes == 0 {
		opts.sizeBytes = 1024
	}
	s := catalog.Segment{
		ID:        id,
		State:     opts.state,
		TimeStart: start,
		TimeEnd:   start.Add(time.Hour),
		RowCount:  10,
		SizeBytes: opts.sizeBytes,
		LocalPath: sql.NullString{String: opts.localPath, Valid: opts.localPath != ""},
		SealedAt:  sql.NullTime{Time: opts.sealedAt, Valid: !opts.sealedAt.IsZero()},
		CreatedAt: start,
	}
	if opts.hasArchive {
		s.S3URL = sql.NullString{String: "s3://bucket/" + id, Valid: true}
		s.ArchivedAt = sql.NullTime{Time: opts.sealedAt.Add(time.Minute), Valid: true}
	}
	if err := c.InsertSegment(context.Background(), s); err != nil {
		t.Fatalf("insert %s: %v", id, err)
	}
}

func TestEvaluator_MaxAge_FlagsOldSegments(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	// Five sealed segments spanning the last few days. Window start 9h-72h ago.
	insertSegment(t, c, "old1", now.Add(-72*time.Hour), segOpts{localPath: "/tmp/old1"})
	insertSegment(t, c, "old2", now.Add(-48*time.Hour), segOpts{localPath: "/tmp/old2"})
	insertSegment(t, c, "mid", now.Add(-26*time.Hour), segOpts{localPath: "/tmp/mid"})
	insertSegment(t, c, "fresh", now.Add(-9*time.Hour), segOpts{localPath: "/tmp/fresh"})

	e, err := New(Options{
		Catalog: c,
		MaxAge:  24 * time.Hour,
		Now:     fixedNow(now),
		Logger:  silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Plan(context.Background())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if r.Evaluated != 4 {
		t.Errorf("evaluated: want 4, got %d", r.Evaluated)
	}
	got := map[string]string{}
	for _, a := range r.Actions {
		got[a.SegmentID] = a.Action
	}
	wantSelected := []string{"old1", "old2", "mid"}
	for _, id := range wantSelected {
		if _, ok := got[id]; !ok {
			t.Errorf("expected %s to be selected, actions: %+v", id, got)
		}
	}
	if _, ok := got["fresh"]; ok {
		t.Errorf("expected fresh to be skipped, actions: %+v", got)
	}
}

func TestEvaluator_ProtectedWindow_SkipsRecentSeals(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	// Segment window is old, but sealed_at is within the 1h protected
	// window — must not be deleted.
	insertSegment(t, c, "recent-seal", now.Add(-72*time.Hour),
		segOpts{localPath: "/tmp/recent", sealedAt: now.Add(-30 * time.Minute)})

	e, err := New(Options{
		Catalog: c,
		MaxAge:  24 * time.Hour,
		Now:     fixedNow(now),
		Logger:  silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r, err := e.Plan(context.Background())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(r.Actions) != 0 {
		t.Errorf("expected no actions, got %+v", r.Actions)
	}
}

func TestEvaluator_MaxSize_OldestFirstUntilUnderCap(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	// Three segments of 5GB each, total 15GB. Cap is 10GB → expect the
	// oldest one to be evicted (size 5GB removed leaves 10GB, which is
	// exactly the cap; the loop exits with over <= 0).
	gb := int64(1 << 30)
	insertSegment(t, c, "s1", now.Add(-10*time.Hour), segOpts{localPath: "/tmp/s1", sizeBytes: 5 * gb})
	insertSegment(t, c, "s2", now.Add(-9*time.Hour), segOpts{localPath: "/tmp/s2", sizeBytes: 5 * gb})
	insertSegment(t, c, "s3", now.Add(-8*time.Hour), segOpts{localPath: "/tmp/s3", sizeBytes: 5 * gb})

	e, err := New(Options{
		Catalog: c,
		MaxSize: 10 * gb,
		Now:     fixedNow(now),
		Logger:  silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Plan(context.Background())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(r.Actions) != 1 || r.Actions[0].SegmentID != "s1" {
		t.Fatalf("expected only oldest s1 selected, got %+v", r.Actions)
	}
}

func TestEvaluator_ArchiveBeforeDelete_StaysPending(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	insertSegment(t, c, "old", now.Add(-72*time.Hour), segOpts{localPath: "/tmp/old"})

	e, err := New(Options{
		Catalog:             c,
		MaxAge:              24 * time.Hour,
		ArchiveBeforeDelete: true,
		BackendActive:       true,
		Now:                 fixedNow(now),
		Logger:              silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Action != ActionArchiveThenDelete {
		t.Fatalf("expected archive_then_delete, got %+v", r.Actions)
	}
	if r.Actions[0].Executed {
		t.Errorf("archive_then_delete must not execute in Phase 7")
	}
	// Catalog row should remain untouched.
	s, err := c.GetSegment(context.Background(), "old")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateSealed || !s.LocalPath.Valid {
		t.Errorf("segment mutated unexpectedly: %+v", s)
	}
}

func TestEvaluator_Run_DeletesLocalFileAndUpdatesCatalog(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	dir := t.TempDir()
	file := filepath.Join(dir, "segment.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	insertSegment(t, c, "old", now.Add(-72*time.Hour), segOpts{localPath: file})

	e, err := New(Options{
		Catalog:             c,
		MaxAge:              24 * time.Hour,
		ArchiveBeforeDelete: false,
		BackendActive:       false,
		Now:                 fixedNow(now),
		Logger:              silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 1 || !r.Actions[0].Executed {
		t.Fatalf("expected one executed delete, got %+v", r.Actions)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("expected file removed, stat err=%v", err)
	}
	s, err := c.GetSegment(context.Background(), "old")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateLost || s.LocalPath.Valid {
		t.Errorf("expected state=lost local_path cleared, got %+v", s)
	}
}

func TestEvaluator_DryRun_ReportsButDoesNotMutate(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	dir := t.TempDir()
	file := filepath.Join(dir, "segment.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	insertSegment(t, c, "old", now.Add(-72*time.Hour), segOpts{localPath: file})

	e, err := New(Options{
		Catalog: c,
		MaxAge:  24 * time.Hour,
		Now:     fixedNow(now),
		Logger:  silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Run(context.Background(), true)
	if err != nil {
		t.Fatalf("Run dry: %v", err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Executed {
		t.Fatalf("dry run must not execute: %+v", r.Actions)
	}
	if _, err := os.Stat(file); err != nil {
		t.Errorf("file should still exist, stat err=%v", err)
	}
	s, err := c.GetSegment(context.Background(), "old")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateSealed {
		t.Errorf("segment state mutated in dry run: %s", s.State)
	}
}

func TestEvaluator_ArchivedSegment_DeletesFileButKeepsArchive(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	dir := t.TempDir()
	file := filepath.Join(dir, "segment.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	insertSegment(t, c, "old", now.Add(-72*time.Hour), segOpts{
		state:      catalog.StateArchived,
		hasArchive: true,
		localPath:  file,
	})

	e, err := New(Options{
		Catalog:             c,
		MaxAge:              24 * time.Hour,
		ArchiveBeforeDelete: true,
		BackendActive:       true,
		Now:                 fixedNow(now),
		Logger:              silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Action != ActionDelete || !r.Actions[0].Executed {
		t.Fatalf("expected single executed delete, got %+v", r.Actions)
	}
	s, err := c.GetSegment(context.Background(), "old")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateArchived {
		t.Errorf("archived segment should remain archived after local file removal: %s", s.State)
	}
	if s.LocalPath.Valid {
		t.Errorf("local_path should be cleared, got %v", s.LocalPath)
	}
	if !s.S3URL.Valid {
		t.Errorf("s3_url should be retained, got %+v", s.S3URL)
	}
}

func TestEvaluator_ArchiveBeforeDelete_RunsBackendThenDeletes(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	dir := t.TempDir()
	file := filepath.Join(dir, "segment.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	insertSegment(t, c, "old", now.Add(-72*time.Hour), segOpts{localPath: file})

	backend := &fakeBackend{}
	e, err := New(Options{
		Catalog:             c,
		MaxAge:              24 * time.Hour,
		ArchiveBeforeDelete: true,
		BackendActive:       true,
		Backend:             backend,
		Now:                 fixedNow(now),
		Logger:              silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 1 {
		t.Fatalf("expected one action, got %+v", r.Actions)
	}
	a := r.Actions[0]
	if a.Action != ActionArchiveThenDelete {
		t.Fatalf("expected archive_then_delete verb, got %s", a.Action)
	}
	if !a.Executed {
		t.Fatalf("expected action to execute with backend wired, action=%+v", a)
	}
	if len(backend.calls) != 1 || backend.calls[0] != "old" {
		t.Fatalf("expected backend to receive segment old, got %v", backend.calls)
	}
	// Local file gone, catalog state archived with s3_url populated.
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("expected local file removed, stat err=%v", err)
	}
	s, err := c.GetSegment(context.Background(), "old")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateArchived {
		t.Errorf("expected archived state, got %s", s.State)
	}
	if !s.S3URL.Valid || s.S3URL.String == "" {
		t.Errorf("expected s3_url populated, got %+v", s.S3URL)
	}
	if s.LocalPath.Valid {
		t.Errorf("expected local_path cleared, got %+v", s.LocalPath)
	}
}

func TestEvaluator_ArchiveFailure_LeavesSegmentSealed(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)

	dir := t.TempDir()
	file := filepath.Join(dir, "segment.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	insertSegment(t, c, "old", now.Add(-72*time.Hour), segOpts{localPath: file})

	backend := &fakeBackend{failNext: true}
	e, err := New(Options{
		Catalog:             c,
		MaxAge:              24 * time.Hour,
		ArchiveBeforeDelete: true,
		BackendActive:       true,
		Backend:             backend,
		Now:                 fixedNow(now),
		Logger:              silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Executed {
		t.Fatalf("expected unexecuted action, got %+v", r.Actions)
	}
	if r.Actions[0].Error == "" {
		t.Errorf("expected error to be captured on the action")
	}
	if _, err := os.Stat(file); err != nil {
		t.Errorf("expected file to remain on archive failure, stat err=%v", err)
	}
	s, err := c.GetSegment(context.Background(), "old")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateSealed {
		t.Errorf("expected segment to remain sealed, got %s", s.State)
	}
}

func TestEvaluator_Configured_FalseWhenBothAxesUnset(t *testing.T) {
	c := openCatalog(t)
	e, err := New(Options{Catalog: c, Logger: silentLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if e.Configured() {
		t.Errorf("expected unconfigured evaluator")
	}
	r, err := e.Plan(context.Background())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(r.Actions) != 0 {
		t.Errorf("expected no actions when unconfigured: %+v", r.Actions)
	}
}

// writeRehydratedFiles drops a Parquet file and its manifest into dir
// the way rehydrate and sideload lay them out, returning both paths.
func writeRehydratedFiles(t *testing.T, dir, id string) (string, string) {
	t.Helper()
	parquet := filepath.Join(dir, segments.ParquetFilename(id))
	manifest := filepath.Join(dir, segments.ManifestFilename(id))
	if err := os.WriteFile(parquet, []byte("data"), 0o644); err != nil {
		t.Fatalf("write parquet: %v", err)
	}
	if err := os.WriteFile(manifest, []byte("{}"), 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return parquet, manifest
}

func TestEvaluator_MaxAge_SparesRehydrated(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	dir := t.TempDir()

	// All three are well past max_age. Sealed and archived keep their
	// existing behaviour; the rehydrated one must survive the cycle.
	sealedFile := filepath.Join(dir, "sealed.parquet")
	archivedFile := filepath.Join(dir, "archived.parquet")
	for _, f := range []string{sealedFile, archivedFile} {
		if err := os.WriteFile(f, []byte("data"), 0o644); err != nil {
			t.Fatalf("write fixture: %v", err)
		}
	}
	rehydratedFile, manifest := writeRehydratedFiles(t, dir, "rehydrated")
	insertSegment(t, c, "sealed", now.Add(-72*time.Hour), segOpts{localPath: sealedFile})
	insertSegment(t, c, "archived", now.Add(-70*time.Hour), segOpts{
		state: catalog.StateArchived, hasArchive: true, localPath: archivedFile,
	})
	insertSegment(t, c, "rehydrated", now.Add(-30*24*time.Hour), segOpts{
		state: catalog.StateRehydrated, hasArchive: true, localPath: rehydratedFile,
	})

	e, err := New(Options{
		Catalog: c,
		MaxAge:  24 * time.Hour,
		Now:     fixedNow(now),
		Logger:  silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if r.Evaluated != 3 {
		t.Errorf("evaluated: want 3, got %d", r.Evaluated)
	}
	got := map[string]Action{}
	for _, a := range r.Actions {
		got[a.SegmentID] = a
	}
	if _, ok := got["rehydrated"]; ok {
		t.Fatalf("rehydrated segment must not be selected by max_age: %+v", r.Actions)
	}
	if a, ok := got["sealed"]; !ok || !a.Executed || a.NextState != catalog.StateLost {
		t.Errorf("sealed: expected executed delete to lost, got %+v", a)
	}
	if a, ok := got["archived"]; !ok || !a.Executed || a.NextState != catalog.StateArchived {
		t.Errorf("archived: expected executed delete to archived, got %+v", a)
	}

	s, err := c.GetSegment(context.Background(), "rehydrated")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateRehydrated || !s.LocalPath.Valid {
		t.Errorf("rehydrated segment mutated: %+v", s)
	}
	for _, f := range []string{rehydratedFile, manifest} {
		if _, err := os.Stat(f); err != nil {
			t.Errorf("expected %s to remain, stat err=%v", f, err)
		}
	}
}

func TestEvaluator_MaxSize_EvictsRehydrated(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	dir := t.TempDir()

	// The rehydrated segment is the oldest local data and pushes the
	// total over the cap, so size pressure evicts it even though
	// max_age alone would not.
	gb := int64(1 << 20) // in miniature
	rehydratedFile, manifest := writeRehydratedFiles(t, dir, "rehydrated")
	// A rehydrated segment counts with its file's size (#410).
	if err := os.WriteFile(rehydratedFile, bytes.Repeat([]byte("x"), int(5*gb)), 0o644); err != nil {
		t.Fatal(err)
	}
	insertSegment(t, c, "rehydrated", now.Add(-30*24*time.Hour), segOpts{
		state: catalog.StateRehydrated, hasArchive: true, localPath: rehydratedFile, sizeBytes: 5 * gb,
	})
	insertSegment(t, c, "sealed", now.Add(-3*time.Hour), segOpts{localPath: "/tmp/sealed", sizeBytes: 5 * gb})

	e, err := New(Options{
		Catalog: c,
		MaxAge:  24 * time.Hour,
		MaxSize: 6 * gb,
		Now:     fixedNow(now),
		Logger:  silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 1 || r.Actions[0].SegmentID != "rehydrated" {
		t.Fatalf("expected only rehydrated selected, got %+v", r.Actions)
	}
	a := r.Actions[0]
	if !a.Executed || a.NextState != catalog.StateArchived {
		t.Errorf("expected executed delete to archived, got %+v", a)
	}
	if want := fmt.Sprintf("size > %d bytes", 6*gb); a.Reason != want {
		t.Errorf("reason: want %q, got %q", want, a.Reason)
	}
	for _, f := range []string{rehydratedFile, manifest} {
		if _, err := os.Stat(f); !os.IsNotExist(err) {
			t.Errorf("expected %s removed, stat err=%v", f, err)
		}
	}
	s, err := c.GetSegment(context.Background(), "rehydrated")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateArchived || s.LocalPath.Valid || !s.S3URL.Valid {
		t.Errorf("expected archived with s3_url kept and local_path cleared, got %+v", s)
	}
}

func TestEvaluator_MaxSize_SideloadWithoutArchiveBecomesLost(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	dir := t.TempDir()

	// A sideloaded segment is rehydrated with no archive copy. Evicting
	// it under size pressure leaves nothing to rehydrate from, so it
	// goes to lost, as the TTL evictor does.
	file, _ := writeRehydratedFiles(t, dir, "sideload")
	if err := os.WriteFile(file, bytes.Repeat([]byte("x"), 2048), 0o644); err != nil {
		t.Fatal(err)
	}
	insertSegment(t, c, "sideload", now.Add(-48*time.Hour), segOpts{
		state: catalog.StateRehydrated, localPath: file, sizeBytes: 2048,
	})

	e, err := New(Options{
		Catalog: c,
		MaxSize: 1024,
		Now:     fixedNow(now),
		Logger:  silentLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(r.Actions) != 1 || !r.Actions[0].Executed || r.Actions[0].NextState != catalog.StateLost {
		t.Fatalf("expected executed delete to lost, got %+v", r.Actions)
	}
	s, err := c.GetSegment(context.Background(), "sideload")
	if err != nil {
		t.Fatalf("GetSegment: %v", err)
	}
	if s.State != catalog.StateLost {
		t.Errorf("expected lost, got %s", s.State)
	}
}

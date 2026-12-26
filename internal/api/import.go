package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/uploadbody"
)

// importMaxBody caps a single sideload request body at 5GB per PRD
// §13.12. Streaming through multipart keeps memory bounded; the cap is
// an outer guard against pathological clients.
const importMaxBody = uploadbody.MaxImportBody

type importResponse struct {
	SegmentID  string      `json:"segment_id"`
	State      string      `json:"state"`
	RowCount   int64       `json:"row_count"`
	SizeBytes  int64       `json:"size_bytes"`
	EvictAfter *time.Time  `json:"evict_after"`
	Persistent bool        `json:"persistent"`
	Overlaps   []OverlapID `json:"overlaps"`
}

// OverlapID is the response shape for a segment whose time window
// intersects the imported segment's window (PRD §13.12).
type OverlapID struct {
	SegmentID string    `json:"segment_id"`
	TimeStart time.Time `json:"time_start"`
	TimeEnd   time.Time `json:"time_end"`
}

func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	audit.Annotate(r.Context(), "import.start", audit.Target{Type: "segment"}, nil)

	persistent := r.URL.Query().Get("persistent") == "true"

	// #287: over the cap, refused before anything is read or admitted.
	if r.ContentLength > importMaxBody {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", uploadbody.TooLargeText, nil)
		return
	}
	// #287: whatever the answer, the rest of the upload is read and
	// discarded before it is sent, so a client that sends the whole
	// body first (a browser) sees it instead of a reset. Deferred after
	// r.Body.Close above, so it runs first.
	body := uploadbody.Track(r)
	defer body.Drain(w, uploadbody.Options{Max: importMaxBody})

	// #144: refused at the reserve, or when the upload would take free
	// space below it plus the next seal's need, before any body is
	// read. The body then stops if the disk fills while it is read.
	upload, err := s.disk.AdmitUpload(r)
	if err != nil {
		writeDiskFull(w, err)
		return
	}
	defer upload.Done()

	// 32MB part buffer; the file streams to disk past that.
	r.Body = http.MaxBytesReader(w, r.Body, importMaxBody)
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		if r.MultipartForm != nil {
			_ = r.MultipartForm.RemoveAll()
		}
		if upload.IsDiskFull(err) {
			writeDiskFull(w, err)
			return
		}
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", err.Error(), nil)
		return
	}

	rehydratedDir := filepath.Join(s.dataDir, "rehydrated")
	if err := os.MkdirAll(rehydratedDir, 0o755); err != nil {
		s.writeInternalError(w, "import: making rehydrated/", err)
		return
	}

	// Stage uploads to a per-request temp directory so a failure can
	// nuke the whole thing without affecting the live tree.
	stageDir, err := os.MkdirTemp(rehydratedDir, ".import-")
	if err != nil {
		s.writeInternalError(w, "import: making the staging folder", err)
		return
	}
	defer os.RemoveAll(stageDir)

	parquetTmp := filepath.Join(stageDir, "parquet")
	manifestTmp := filepath.Join(stageDir, "manifest.json")

	if err := savePart(r, "parquet", parquetTmp, s.disk.Writer); err != nil {
		if upload.IsDiskFull(err) {
			writeDiskFull(w, err)
			return
		}
		writeError(w, http.StatusBadRequest, "bad_request", "parquet part: "+err.Error(), nil)
		return
	}
	if err := segments.VerifyParquetMagic(parquetTmp); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "parquet part: "+err.Error(), nil)
		return
	}
	if err := savePart(r, "manifest", manifestTmp, s.disk.Writer); err != nil {
		if upload.IsDiskFull(err) {
			writeDiskFull(w, err)
			return
		}
		writeError(w, http.StatusBadRequest, "bad_request", "manifest part: "+err.Error(), nil)
		return
	}

	manifest, err := segments.ReadImportManifest(manifestTmp, s.segmentWindow)
	if err != nil {
		writeError(w, http.StatusBadRequest, "manifest_invalid", err.Error(), nil)
		return
	}
	sha, size, err := segments.ParquetSHA256(parquetTmp)
	if err != nil {
		s.writeInternalError(w, "import: reading the Parquet", err)
		return
	}
	if !strings.EqualFold(sha, manifest.ParquetSHA256) {
		writeError(w, http.StatusBadRequest, "manifest_invalid",
			fmt.Sprintf("parquet sha mismatch: got %s want %s", sha, manifest.ParquetSHA256), nil)
		return
	}
	var unchecked *query.CheckError
	if err := query.CheckImport(r.Context(), manifest, parquetTmp); errors.As(err, &unchecked) {
		s.logger.Warn("import: the Parquet could not be checked", "segment_id", manifest.SegmentID, "err", unchecked.Cause)
		writeError(w, http.StatusInternalServerError, "internal_error", unchecked.Error(), nil)
		return
	} else if err != nil {
		writeError(w, http.StatusBadRequest, "manifest_invalid", err.Error(), nil)
		return
	}

	if _, err := s.catalog.GetSegment(r.Context(), manifest.SegmentID); err == nil {
		writeError(w, http.StatusConflict, "segment_conflict",
			fmt.Sprintf("segment %s already exists in catalog", manifest.SegmentID), nil)
		return
	} else if !errors.Is(err, sql.ErrNoRows) {
		s.writeInternalError(w, "import: loading segment", err)
		return
	}

	overlapping, err := s.catalog.SegmentsOverlapping(r.Context(), manifest.TimeStart, manifest.TimeEnd)
	if err != nil {
		s.writeInternalError(w, "import: listing segments", err)
		return
	}
	overlaps := make([]OverlapID, 0, len(overlapping))
	for _, o := range overlapping {
		if o.ID == manifest.SegmentID {
			continue
		}
		overlaps = append(overlaps, OverlapID{
			SegmentID: o.ID,
			TimeStart: o.TimeStart,
			TimeEnd:   o.TimeEnd,
		})
	}

	importPersistent := persistent || manifest.Persistent
	var evict *time.Time
	if !importPersistent {
		t := time.Now().UTC().Add(time.Duration(s.RehydrationTTLDays()) * rehydration.Day)
		evict = &t
	}

	sourcesJSON := ""
	if len(manifest.SourceNames) > 0 {
		if buf, err := json.Marshal(manifest.SourceNames); err == nil {
			sourcesJSON = string(buf)
		}
	}

	manifest = manifest.WithFileSize(size, s.logger)
	windowStart, windowEnd := segments.ImportWindow(manifest, s.segmentWindow)
	if err := segments.PlaceImport(r.Context(), s.catalog, segments.ImportPlacement{
		Dir:    rehydratedDir,
		Staged: segments.LocalFiles{Parquet: parquetTmp, Manifest: manifestTmp},
		Segment: catalog.ImportedSegment{
			ID:             manifest.SegmentID,
			TimeStart:      manifest.TimeStart,
			TimeEnd:        manifest.TimeEnd,
			WindowStart:    windowStart,
			WindowEnd:      windowEnd,
			RowCount:       manifest.RowCount,
			SizeBytes:      manifest.SizeBytes,
			SizeCompressed: manifest.SizeCompressed,
			ParquetSHA256:  manifest.ParquetSHA256,
			SourceNames:    sourcesJSON,
			EvictAfter:     evict,
			SchemaVersion:  manifest.SchemaVersion,
		},
	}); errors.Is(err, segments.ErrImportConflict) {
		writeError(w, http.StatusConflict, "segment_conflict", err.Error(), nil)
		return
	} else if errors.Is(err, segments.ErrImportRetry) {
		s.logger.Error("import did not finish", "segment_id", manifest.SegmentID, "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", segments.ImportRetryMessage, nil)
		return
	} else if err != nil {
		s.writeInternalError(w, "import failed", err)
		return
	}

	writeJSON(w, http.StatusCreated, importResponse{
		SegmentID:  manifest.SegmentID,
		State:      catalog.StateRehydrated,
		RowCount:   manifest.RowCount,
		SizeBytes:  manifest.SizeBytes,
		EvictAfter: evict,
		Persistent: importPersistent,
		Overlaps:   overlaps,
	})
}

// savePart copies the form file name to dst through wrap, the disk
// monitor's level-checking writer (#144).
func savePart(r *http.Request, name, dst string, wrap func(io.Writer) io.Writer) error {
	f, header, err := r.FormFile(name)
	if err != nil {
		return fmt.Errorf("missing %s part: %w", name, err)
	}
	defer f.Close()
	_ = header
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(wrap(out), f); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// ImportWatcher polls the data/import/ directory every interval and
// picks up triplets of segment-<id>.parquet, segment-<id>.manifest.json,
// and segment-<id>.ready. Each file is copied into a private folder and
// the copy is what is checked and registered (#410). On success the
// originals are deleted and the .ready marker moves to
// import/imported/<id>/. On failure the triplet goes to a new folder,
// import/failed/<stem>/ or <stem>-<time> when that is taken, with an
// error.txt explaining the rejection.
type ImportWatcher struct {
	dataDir string
	catalog *catalog.Catalog
	ttl     time.Duration
	ttlDays func() int
	window  time.Duration
	logger  interface{ Warn(msg string, args ...any) }
	audit   *audit.Recorder
	disk    *diskspace.Monitor
	// staged, when set by a test, runs once a triplet's files are copied
	// and checked, before the copy is registered.
	staged func(stem string)
	// copied, when set by a test, runs after each file is copied.
	copied func(name string)
	// recovering, when set by a test, runs once finishImported has read
	// the dropped file, and again once it has read the stored one.
	recovering func(read string)
	// stuck holds the triplets that stayed in import/ after they were
	// imported or refused, by stem, with their signature then. They are
	// left alone until they change (#410). Only Sweep uses it.
	stuck map[string]string
	// later holds the triplets whose check failed for a reason that can
	// pass, by stem, with when to try again. Only Sweep uses it.
	later map[string]retryLater
	// checking, when set by a test, runs after a check is noted down and
	// before it starts.
	checking func(stem string)
}

// retryLater is a triplet that is left until at, or until its files
// change. Every attempt copies and hashes the Parquet, so the wait
// doubles, from a minute to an hour.
type retryLater struct {
	sig  string
	at   time.Time
	wait time.Duration
}

// ImportWatcherOptions configures the watcher.
type ImportWatcherOptions struct {
	DataDir string
	Catalog *catalog.Catalog
	TTL     time.Duration
	// TTLDays, when set, is read on every import so a reload of
	// rehydration.ttl_days reaches the watcher (#156); it takes
	// precedence over TTL.
	TTLDays func() int
	// SegmentWindow is segment_window, for the window of an imported
	// segment whose manifest has none (#231). Zero means one hour.
	SegmentWindow time.Duration
	Logger        interface{ Warn(msg string, args ...any) }
	// Audit records each import as a system event (#157). Nil records
	// nothing.
	Audit *audit.Recorder
	// Disk admits the copy of each file into rehydrated/ against free
	// space (#410). Nil checks nothing.
	Disk *diskspace.Monitor
}

// NewImportWatcher constructs an ImportWatcher.
func NewImportWatcher(opts ImportWatcherOptions) *ImportWatcher {
	return &ImportWatcher{
		dataDir: opts.DataDir,
		catalog: opts.Catalog,
		ttl:     opts.TTL,
		ttlDays: opts.TTLDays,
		window:  opts.SegmentWindow,
		logger:  opts.Logger,
		audit:   opts.Audit,
		disk:    opts.Disk,
		stuck:   map[string]string{},
		later:   map[string]retryLater{},
	}
}

// Run blocks until ctx ends, sweeping the import dir on each tick.
func (w *ImportWatcher) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	if err := removeWatchStages(filepath.Join(w.dataDir, "rehydrated")); err != nil && w.logger != nil {
		w.logger.Warn("import watcher: removing staging folders left by the last run", "err", err)
	}
	// Run once immediately so dropped files don't wait a full tick.
	if err := w.Sweep(ctx); err != nil && w.logger != nil {
		w.logger.Warn("import watcher sweep", "err", err)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := w.Sweep(ctx); err != nil && w.logger != nil {
				w.logger.Warn("import watcher sweep", "err", err)
			}
		}
	}
}

// Sweep scans the import directory once and processes any complete
// triplets. It returns the first directory-level error; per-file
// failures are logged inline via failed/<id>/error.txt.
func (w *ImportWatcher) Sweep(ctx context.Context) error {
	importDir := filepath.Join(w.dataDir, "import")
	if err := os.MkdirAll(importDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", importDir, err)
	}
	root, err := os.OpenRoot(importDir)
	if err != nil {
		return fmt.Errorf("opening %s: %w", importDir, err)
	}
	defer root.Close()
	entries, err := os.ReadDir(importDir)
	if err != nil {
		return fmt.Errorf("reading %s: %w", importDir, err)
	}
	ready := map[string]bool{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(name, ".ready") {
			stem := strings.TrimSuffix(name, ".ready")
			// These name no folder of their own under failed/.
			if stem == "" || stem == "." || stem == ".." {
				if w.logger != nil {
					w.logger.Warn("import watcher: ignoring a marker with no name", "name", name)
				}
				continue
			}
			ready[stem] = true
		}
	}
	for stem := range w.stuck {
		if !ready[stem] {
			delete(w.stuck, stem)
		}
	}
	for stem := range w.later {
		if !ready[stem] {
			delete(w.later, stem)
		}
	}
	removeCheckNotes(filepath.Join(w.dataDir, "rehydrated"), ready)
	if len(ready) == 0 {
		return nil
	}
	if err := checkParents(root); err != nil {
		return err
	}
	for stem := range ready {
		if err := ctx.Err(); err != nil {
			return err
		}
		sig := signature(root, stem)
		if old, ok := w.stuck[stem]; ok && old == sig {
			continue
		}
		delete(w.stuck, stem)
		later, again := w.later[stem]
		again = again && later.sig == sig
		if again && importNow().Before(later.at) {
			continue
		}
		delete(w.later, stem)
		err := w.processOne(ctx, root, stem)
		var unchecked *query.CheckError
		if errors.As(err, &unchecked) && ctx.Err() == nil {
			next := retryLater{sig: sig, wait: time.Minute}
			if again {
				next.wait = min(2*later.wait, time.Hour)
			}
			next.at = importNow().Add(next.wait)
			w.later[stem] = next
			err = fmt.Errorf("the Parquet could not be checked; trying again in %s: %w", next.wait, unchecked.Cause)
			if w.logger != nil {
				w.logger.Warn("import watcher: process", "stem", stem, "err", err)
			}
			continue
		}
		if err != nil && w.logger != nil {
			w.logger.Warn("import watcher: process", "stem", stem, "err", err)
		}
		if waits(ctx, err) {
			continue
		}
		if _, lerr := root.Lstat(stem + ".ready"); lerr == nil && signature(root, stem) == sig {
			w.stuck[stem] = sig
			if w.logger != nil {
				w.logger.Warn("import watcher: a triplet could not be moved out of import/ and is left alone until its files change or Logpond restarts", "stem", stem)
			}
		}
	}
	return nil
}

// waits reports whether err leaves a triplet in import/ for the next
// sweep: a shutdown, a full disk, a folder the operator has to fix, or a
// segment that is busy or whose row the catalog could not tell (#411).
func waits(ctx context.Context, err error) bool {
	var fe *folderError
	return err != nil && (ctx.Err() != nil || errors.Is(err, segments.ErrImportRetry) || diskspace.IsDiskFull(err) || diskspace.IsFull(err) || errors.As(err, &fe))
}

// processOne imports the triplet stem. A refused one is moved to
// failed/; one that waits stays where it is for a later sweep.
func (w *ImportWatcher) processOne(ctx context.Context, root *os.Root, stem string) error {
	rehydratedDir := filepath.Join(w.dataDir, "rehydrated")
	err := os.MkdirAll(rehydratedDir, 0o755)
	stageDir := ""
	if err == nil {
		stageDir, err = os.MkdirTemp(rehydratedDir, watchStagePrefix)
	}
	if err == nil {
		defer os.RemoveAll(stageDir)
		err = w.importOne(ctx, root, stem, stageDir, rehydratedDir)
	}
	if err == nil || waits(ctx, err) {
		return err
	}
	reason := err.Error()
	if stageDir != "" {
		// The staging folder is gone by the time the reason is read.
		reason = strings.ReplaceAll(reason, stageDir+string(filepath.Separator), "")
	}
	return w.moveToFailed(root, stem, errors.New(reason))
}

func (w *ImportWatcher) importOne(ctx context.Context, root *os.Root, stem, stageDir, rehydratedDir string) error {
	readyName := stem + ".ready"
	if _, err := checkRegular(root, readyName); err != nil {
		return err
	}
	// The manifest first: a triplet it already rules out costs no copy
	// of its Parquet.
	manifestTmp := filepath.Join(stageDir, "manifest.json")
	manifestSrc, err := w.stage(ctx, root, stem+".manifest.json", manifestTmp, segments.MaxManifestBytes)
	if err != nil {
		return err
	}
	manifest, err := segments.ReadImportManifest(manifestTmp, w.window)
	if err != nil {
		return err
	}
	if err := checkChild(root, filepath.Join("imported", manifest.SegmentID)); err != nil {
		return err
	}
	if seg, err := w.catalog.GetSegment(ctx, manifest.SegmentID); err == nil {
		// Asked before finishImported reads the dropped Parquet, which it
		// would on every sweep while a rehydrate holds the segment.
		unlock, ok := segmentlock.TryLock(manifest.SegmentID)
		if !ok {
			return segments.ImportBusy(manifest.SegmentID)
		}
		unlock()
		done, err := w.finishImported(ctx, root, stem, seg, manifest, manifestSrc)
		if done || err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("segment %s already exists", manifest.SegmentID)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %w", segments.ErrImportRetry, err)
	}
	parquetTmp := filepath.Join(stageDir, "parquet")
	parquetSrc, err := w.stage(ctx, root, stem+".parquet", parquetTmp, 0)
	if err != nil {
		return err
	}
	if err := segments.VerifyParquetMagic(parquetTmp); err != nil {
		return fmt.Errorf("the .parquet file: %w", err)
	}
	if !strings.EqualFold(parquetSrc.sha256, manifest.ParquetSHA256) {
		// error.txt is for whoever dropped the files, who may not be
		// allowed to read what a hard link in import/ leads to, so the
		// file's own hash goes to the log only.
		if w.logger != nil {
			w.logger.Warn("import watcher: parquet sha mismatch", "stem", stem, "got", parquetSrc.sha256, "want", manifest.ParquetSHA256)
		}
		return errors.New("parquet sha mismatch: the .parquet file does not hash to the manifest's parquet_sha256")
	}
	if err := w.check(ctx, root, stem, manifest, parquetTmp, rehydratedDir); err != nil {
		return err
	}
	manifest = manifest.WithFileSize(parquetSrc.size, w.logger)
	if w.staged != nil {
		w.staged(stem)
	}

	var evict *time.Time
	if !manifest.Persistent {
		ttl := w.ttl
		if w.ttlDays != nil {
			ttl = time.Duration(w.ttlDays()) * rehydration.Day
		}
		t := time.Now().UTC().Add(ttl)
		evict = &t
	}
	sourcesJSON := ""
	if len(manifest.SourceNames) > 0 {
		if buf, err := json.Marshal(manifest.SourceNames); err == nil {
			sourcesJSON = string(buf)
		}
	}
	windowStart, windowEnd := segments.ImportWindow(manifest, w.window)
	if err := segments.PlaceImport(ctx, w.catalog, segments.ImportPlacement{
		Dir:    rehydratedDir,
		Staged: segments.LocalFiles{Parquet: parquetTmp, Manifest: manifestTmp},
		NoWait: true, // the triplets after this one would wait too
		Segment: catalog.ImportedSegment{
			ID:             manifest.SegmentID,
			TimeStart:      manifest.TimeStart,
			TimeEnd:        manifest.TimeEnd,
			WindowStart:    windowStart,
			WindowEnd:      windowEnd,
			RowCount:       manifest.RowCount,
			SizeBytes:      manifest.SizeBytes,
			SizeCompressed: manifest.SizeCompressed,
			ParquetSHA256:  manifest.ParquetSHA256,
			SourceNames:    sourcesJSON,
			EvictAfter:     evict,
			SchemaVersion:  manifest.SchemaVersion,
		},
	}); err != nil {
		return err
	}
	sys := audit.System
	w.audit.Record(context.WithoutCancel(ctx), audit.Event{Actor: &sys, Action: "import.watch",
		Target: audit.Target{Type: "segment", ID: manifest.SegmentID}, Details: map[string]any{"persistent": manifest.Persistent}})
	w.finish(root, readyName, manifest.SegmentID, parquetSrc, manifestSrc)
	return nil
}

// finishImported finishes a triplet a stop left in import/ after its row
// was inserted, and reports whether it did. An error leaves the triplet
// for the next sweep: something else holds the segment. seg must be that import: the
// row is rehydrated, and the manifest, the dropped Parquet and the
// stored file all have its hash.
//
// finish deletes the dropped copy, so the stored one is read in full
// first: it may have been changed, or evicted while the dropped one was
// read. That read and finish run under the segment's lock. Meanwhile an
// evict answers 409, retention and the evictor leave the segment for
// their next pass, and a rehydrate of it waits; searches do not.
func (w *ImportWatcher) finishImported(ctx context.Context, root *os.Root, stem string, seg catalog.Segment, m segments.Manifest, manifestSrc stagedFile) (bool, error) {
	same := func(seg catalog.Segment) bool {
		return seg.State == catalog.StateRehydrated && strings.EqualFold(seg.ParquetSHA256.String, m.ParquetSHA256)
	}
	if !same(seg) {
		return false, nil
	}
	parquetSrc, ok := matches(ctx, root, stem+".parquet", m.ParquetSHA256)
	if !ok {
		return false, nil
	}
	if w.recovering != nil {
		w.recovering("dropped")
	}
	// Not waited for: a rehydrate holds it for a whole download, and the
	// other triplets would wait too (#411).
	unlock, ok := segmentlock.TryLock(m.SegmentID)
	if !ok {
		return false, segments.ImportBusy(m.SegmentID)
	}
	defer unlock()
	seg, err := w.catalog.GetSegment(ctx, m.SegmentID)
	if err != nil || !same(seg) {
		return false, nil
	}
	dir, err := os.OpenRoot(filepath.Dir(seg.LocalPath.String))
	if err != nil {
		return false, nil
	}
	defer dir.Close()
	if _, ok := matches(ctx, dir, filepath.Base(seg.LocalPath.String), m.ParquetSHA256); !ok {
		return false, nil
	}
	if w.recovering != nil {
		w.recovering("stored")
	}
	w.finish(root, stem+".ready", m.SegmentID, parquetSrc, manifestSrc)
	return true, nil
}

// finish tidies import/ after segment id is registered: the marker goes
// to imported/<id>/, which is what an operator looks at to confirm the
// pickup, and the originals are deleted. The import is done by then, so
// a failure is only logged.
func (w *ImportWatcher) finish(root *os.Root, readyName, id string, sources ...stagedFile) {
	warn := func(msg string, err error) {
		if w.logger != nil {
			w.logger.Warn(msg, "segment_id", id, "err", err)
		}
	}
	dir := filepath.Join("imported", id)
	err := root.MkdirAll(dir, 0o755)
	if err == nil {
		err = root.Rename(readyName, filepath.Join(dir, readyName))
	}
	if err != nil {
		// Without this the next sweep would take the triplet for a new
		// one.
		warn("import watcher: the segment is imported, but its marker could not move to imported/", errors.Join(err, root.Remove(readyName)))
	}
	for _, src := range sources {
		if err := src.removeSource(root); err != nil {
			warn("import watcher: the segment is imported, but a file it came from is left in import/", err)
		}
	}
}

// moveToFailed moves the triplet stem to a folder of its own in failed/,
// whatever kinds of file it is made of (a link is moved, not followed),
// with cause in its error.txt. It returns cause. The reason is written
// first, so files that are moved always have it next to them.
func (w *ImportWatcher) moveToFailed(root *os.Root, stem string, cause error) error {
	failedDir, err := makeFailedDir(root, stem)
	if err != nil {
		return errors.Join(cause, err)
	}
	f, err := root.OpenFile(filepath.Join(failedDir, "error.txt"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err == nil {
		_, err = f.WriteString(cause.Error() + "\n")
		err = errors.Join(err, f.Close())
	}
	for _, suffix := range []string{".parquet", ".manifest.json", ".ready"} {
		name := stem + suffix
		if rerr := root.Rename(name, filepath.Join(failedDir, name)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			err = errors.Join(err, rerr)
		}
	}
	return errors.Join(cause, err)
}

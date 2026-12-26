package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/pathparam"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
)

type rehydrateRequest struct {
	TimeRange  *timeRangeReq `json:"time_range,omitempty"`
	SegmentID  string        `json:"segment_id,omitempty"`
	TTLDays    int           `json:"ttl_days,omitempty"`
	Persistent bool          `json:"persistent,omitempty"`
}

type timeRangeReq struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

type rehydrateResponse struct {
	JobID            string   `json:"job_id"`
	Segments         []string `json:"segments"`
	SegmentCount     int      `json:"segment_count"`
	TotalBytes       int64    `json:"total_bytes"`
	EstimatedSeconds int      `json:"estimated_seconds"`
	StatusURL        string   `json:"status_url"`
}

func (s *Server) handleRehydrate(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	audit.Annotate(r.Context(), "rehydrate.start", audit.Target{Type: "segment"}, nil)
	// The job keeps the backend resolved here, even if a reload swaps it
	// while the job runs (#207).
	backend := archive.Resolve(s.archiveBackend)
	if backend == nil || backend.Capabilities().Name == "none" {
		writeError(w, http.StatusNotImplemented, "rehydrate_unsupported",
			"archive backend is set to 'none'", nil)
		return
	}
	caps := backend.Capabilities()
	if !caps.Retrieve {
		writeError(w, http.StatusNotImplemented, "rehydrate_unsupported",
			"backend does not support retrieve", nil)
		return
	}
	if s.jobs == nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "jobs manager not configured", nil)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	var req rehydrateRequest
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
			return
		}
	}

	keep, err := rehydration.ParseKeep(req.TTLDays, req.Persistent, s.RehydrationTTLDays())
	if err != nil {
		writeRehydrationError(w, err)
		return
	}
	details := keep.Details()
	if id := strings.TrimSpace(req.SegmentID); id != "" {
		audit.Annotate(r.Context(), "", audit.Target{Type: "segment", ID: id, Name: id}, nil)
	}
	if req.TimeRange != nil {
		details["time_range"] = map[string]any{"from": req.TimeRange.From.UTC().Format(time.RFC3339), "to": req.TimeRange.To.UTC().Format(time.RFC3339)}
	}
	audit.Annotate(r.Context(), "", audit.Target{}, details)

	segs, err := s.selectRehydrateCandidates(r.Context(), req)
	if errors.As(err, &catalogError{}) {
		s.writeInternalError(w, "rehydrate: selecting segments", err)
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	if len(segs) == 0 {
		writeError(w, http.StatusNotFound, "not_found", "no archived segments overlap the requested range", nil)
		return
	}

	persistent := keep.Persistent
	ttl := time.Duration(keep.Days) * rehydration.Day

	totalBytes := sumSizes(segs)
	audit.Annotate(r.Context(), "", audit.Target{}, map[string]any{"segment_count": len(segs)})

	// #144: refused when the downloads would take free space below the
	// reserve plus the next seal's need; the bytes are reserved until
	// the job ends.
	ticket, err := s.disk.Admit(totalBytes, "rehydrate")
	if err != nil {
		writeDiskFull(w, err)
		return
	}
	jobID, err := s.jobs.Run(r.Context(), jobs.CreatePayload{
		Type:       jobs.TypeRehydrate,
		Payload:    map[string]any{"segments": segIDs(segs), "ttl_days": keep.Days, "ttl_seconds": int(ttl.Seconds()), "persistent": persistent},
		TotalItems: len(segs),
		TotalBytes: totalBytes,
	}, func(ctx context.Context, id string) error {
		ctx, done := ticket.Bind(ctx)
		defer done()
		return diskspace.Cause(ctx, s.runRehydrateJob(ctx, backend, id, segs, keep))
	})
	if err != nil {
		ticket.Release()
		s.writeInternalError(w, "starting rehydrate job", err)
		return
	}

	writeJSON(w, http.StatusAccepted, rehydrateResponse{
		JobID:            jobID,
		Segments:         segIDs(segs),
		SegmentCount:     len(segs),
		TotalBytes:       totalBytes,
		EstimatedSeconds: estimateRehydrateSeconds(totalBytes),
		StatusURL:        "/api/jobs/" + jobID,
	})
}

// writeDiskFull answers a request refused or stopped for a full disk
// (#144): 429 disk_full with Retry-After, like ingest's refusal.
func writeDiskFull(w http.ResponseWriter, err error) {
	msg := "disk is nearly full; retry once space frees"
	var refused *diskspace.RefusedError
	if errors.As(err, &refused) {
		msg = refused.Error()
	}
	w.Header().Set("Retry-After", "30")
	writeError(w, http.StatusTooManyRequests, "disk_full", msg, nil)
}

func (s *Server) selectRehydrateCandidates(ctx context.Context, req rehydrateRequest) ([]catalog.Segment, error) {
	if id := strings.TrimSpace(req.SegmentID); id != "" {
		seg, err := s.catalog.GetSegment(ctx, id)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, nil
			}
			return nil, catalogError{err}
		}
		return []catalog.Segment{seg}, nil
	}
	if req.TimeRange == nil {
		return nil, fmt.Errorf("time_range is required when segment_id is not set")
	}
	if !req.TimeRange.To.After(req.TimeRange.From) {
		return nil, fmt.Errorf("time_range.to must be after time_range.from")
	}
	all, err := s.catalog.SegmentsOverlapping(ctx, req.TimeRange.From, req.TimeRange.To)
	if err != nil {
		return nil, catalogError{err}
	}
	out := make([]catalog.Segment, 0, len(all))
	for _, seg := range all {
		// A row an older version imported under an id that names a path
		// (#410) cannot be downloaded, and would fail the job for the
		// segments after it. One whose file is there needs no download.
		if err := segments.CheckPathID(seg.ID); err != nil {
			if seg.State == catalog.StateRehydrated && seg.LocalPath.Valid {
				if _, serr := os.Stat(seg.LocalPath.String); serr == nil {
					out = append(out, seg)
					continue
				}
			}
			s.logger.Warn("rehydrate: skipping a segment", "segment_id", seg.ID, "err", err)
			continue
		}
		// Already-local rehydrate (PRD §7.10): a rehydrated row in the
		// time range still counts as a candidate so the job can bump
		// its TTL.
		if seg.State == catalog.StateRehydrated && seg.LocalPath.Valid && seg.LocalPath.String != "" {
			out = append(out, seg)
			continue
		}
		// Only segments with an archive copy can be rehydrated.
		if seg.S3URL.Valid && seg.S3URL.String != "" {
			out = append(out, seg)
			continue
		}
		if seg.ArchiveRef.Valid && seg.ArchiveRef.String != "" {
			out = append(out, seg)
		}
	}
	return out, nil
}

// sumSizes is the bytes of segs, at most the largest int64. A manifest
// imported before #410 chose its size, so the sum must not wrap around and
// come out small.
func sumSizes(segs []catalog.Segment) int64 {
	var n int64
	for _, seg := range segs {
		n += min(max(seg.SizeBytes, 0), math.MaxInt64-n)
	}
	return n
}

// estimateRehydrateSeconds is a coarse heuristic the response surfaces
// for UI progress hints. ~50MB/s is a reasonable lower bound for warm
// S3 + local-disk paths; if anything we want to over-estimate slightly
// so a successful job feels like it beat the prediction.
func estimateRehydrateSeconds(totalBytes int64) int {
	const bytesPerSecond = 50 * 1024 * 1024
	if totalBytes <= 0 {
		return 1
	}
	secs := totalBytes / bytesPerSecond
	if secs < 1 {
		secs = 1
	}
	return int(secs)
}

// runRehydrateJob runs rehydration.Settle for every segment, re-reading
// each one when the job reaches it (#156): a segment already rehydrated
// by then only has its limit lengthened, and two jobs never download the
// same segment at once.
func (s *Server) runRehydrateJob(ctx context.Context, backend archive.Backend, jobID string, segs []catalog.Segment, keep rehydration.Keep) error {
	rehydratedDir := filepath.Join(s.dataDir, "rehydrated")
	if err := os.MkdirAll(rehydratedDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", rehydratedDir, err)
	}

	var stdoutAcc, stderrAcc string
	flushOutput := func() {
		if stdoutAcc == "" && stderrAcc == "" {
			return
		}
		_ = s.jobs.AttachScriptOutput(ctx, jobID, stdoutAcc, stderrAcc)
	}
	retrieve := func(ctx context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		res, err := backend.Retrieve(ctx, archive.RefFromSegment(seg, s.logger), rehydratedDir)
		stdoutAcc = appendSegmentBlock(stdoutAcc, seg.ID, res.Stdout)
		stderrAcc = appendSegmentBlock(stderrAcc, seg.ID, res.Stderr)
		if err != nil {
			if errors.Is(err, archive.ErrUnsupported) {
				return catalog.RehydrateUpdate{}, fmt.Errorf("rehydrate_unsupported")
			}
			return catalog.RehydrateUpdate{}, fmt.Errorf("segment %s: %w", seg.ID, err)
		}
		size, err := segments.FileSize(res.ParquetPath)
		if err != nil {
			return catalog.RehydrateUpdate{}, fmt.Errorf("segment %s: %w", seg.ID, err)
		}
		res.Manifest = res.Manifest.WithFileSize(size, s.logger)
		return rehydrateUpdateFrom(res), nil
	}
	opts := rehydration.SettleOptions{Logger: s.logger, Dir: rehydratedDir}
	if s.executor != nil {
		opts.Hold = s.executor.HoldForRemoval
	}

	for i, seg := range segs {
		if err := ctx.Err(); err != nil {
			flushOutput()
			return err
		}
		if _, err := rehydration.Settle(ctx, s.catalog, seg.ID, keep, retrieve, opts); err != nil {
			flushOutput()
			return err
		}
		_ = s.jobs.UpdateProgress(ctx, jobID, jobs.Progress{Completed: i + 1, Total: len(segs)})
	}
	flushOutput()
	return nil
}

// rehydrateUpdateFrom turns a retrieve result into the catalog fields of
// the downloaded copy.
func rehydrateUpdateFrom(res archive.RetrieveResult) catalog.RehydrateUpdate {
	sourcesJSON := ""
	if len(res.Manifest.SourceNames) > 0 {
		if buf, err := json.Marshal(res.Manifest.SourceNames); err == nil {
			sourcesJSON = string(buf)
		}
	}
	return catalog.RehydrateUpdate{
		LocalPath:      res.ParquetPath,
		RowCount:       res.Manifest.RowCount,
		SizeBytes:      res.Manifest.SizeBytes,
		SizeCompressed: res.Manifest.SizeCompressed,
		ParquetSHA256:  res.Manifest.ParquetSHA256,
		SourceNames:    sourcesJSON,
		SchemaVersion:  res.Manifest.SchemaVersion,
	}
}

// handleDeleteRehydrated removes a rehydrated segment from local disk
// (PRD §13.11). The archive copy is untouched; the segment transitions
// back to `archived` and remains queryable via /api/rehydrate.
func (s *Server) handleDeleteRehydrated(w http.ResponseWriter, r *http.Request) {
	id := pathparam.Get(r, "id")
	audit.Annotate(r.Context(), "rehydrated.delete", audit.Target{Type: "segment", ID: id, Name: id}, nil)
	seg, err := s.catalog.GetSegment(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "not_found", "segment not found", nil)
			return
		}
		s.writeInternalError(w, "loading segment", err)
		return
	}
	if seg.State != catalog.StateRehydrated {
		writeError(w, http.StatusNotFound, "not_found",
			fmt.Sprintf("segment %s is not rehydrated (state=%s)", id, seg.State), nil)
		return
	}
	// The query check and the removal are one step (#230): a query that
	// starts meanwhile waits, then finds the segment gone.
	if s.executor != nil {
		release, ok := s.executor.HoldForRemoval(id)
		if !ok {
			writeError(w, http.StatusConflict, "segment_busy",
				"segment has an in-flight query", nil)
			return
		}
		defer release()
	}
	// A rehydrate job or the evictor holds the segment.
	unlock, ok := segmentlock.TryLock(id)
	if !ok {
		writeError(w, http.StatusConflict, "segment_busy", "segment is busy", nil)
		return
	}
	defer unlock()
	// Re-read under the lock: the evictor or a rehydrate may have
	// changed the row since the first read.
	seg, err = s.catalog.GetSegment(r.Context(), id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		s.writeInternalError(w, "loading segment", err)
		return
	}
	if err != nil || seg.State != catalog.StateRehydrated {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("segment %s is not rehydrated", id), nil)
		return
	}
	if err := rehydration.Evict(r.Context(), s.catalog, seg); err != nil {
		s.writeInternalError(w, "evicting rehydrated segment", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

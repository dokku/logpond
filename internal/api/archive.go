package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/segments"
)

type archiveRequest struct {
	SegmentID string `json:"segment_id,omitempty"`
	OlderThan string `json:"older_than,omitempty"`
}

type archiveResponse struct {
	JobID     string   `json:"job_id"`
	Segments  []string `json:"segments"`
	StatusURL string   `json:"status_url"`
}

func (s *Server) handleArchive(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	audit.Annotate(r.Context(), "archive.run", audit.Target{Type: "segment"}, nil)
	// The job keeps the backend resolved here, even if a reload swaps it
	// while the job runs (#207).
	backend := archive.Resolve(s.archiveBackend)
	if backend == nil || backend.Capabilities().Name == "none" {
		writeError(w, http.StatusNotImplemented, "archive_unsupported",
			"archive backend is set to 'none'", nil)
		return
	}
	caps := backend.Capabilities()
	if !caps.Archive {
		writeError(w, http.StatusServiceUnavailable, caps.Name+"_unavailable",
			"backend does not support archive", nil)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	var req archiveRequest
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
			return
		}
	}

	hasID := strings.TrimSpace(req.SegmentID) != ""
	hasOlder := strings.TrimSpace(req.OlderThan) != ""
	if hasID == hasOlder {
		writeError(w, http.StatusBadRequest, "bad_request",
			"exactly one of segment_id or older_than is required", nil)
		return
	}

	segs, err := s.selectArchiveCandidates(r.Context(), req)
	if errors.As(err, &catalogError{}) {
		s.writeInternalError(w, "archive: selecting segments", err)
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	if len(segs) == 0 {
		writeError(w, http.StatusNotFound, "not_found", "no matching segments", nil)
		return
	}

	if s.jobs == nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "jobs manager not configured", nil)
		return
	}

	jobID, err := s.jobs.Run(r.Context(), jobs.CreatePayload{
		Type:       jobs.TypeArchive,
		Payload:    map[string]any{"segments": segIDs(segs)},
		TotalItems: len(segs),
	}, func(ctx context.Context, id string) error {
		return s.runArchiveJob(ctx, backend, id, segs)
	})
	if err != nil {
		s.writeInternalError(w, "starting archive job", err)
		return
	}

	writeJSON(w, http.StatusAccepted, archiveResponse{
		JobID:     jobID,
		Segments:  segIDs(segs),
		StatusURL: "/api/jobs/" + jobID,
	})
}

func segIDs(segs []catalog.Segment) []string {
	out := make([]string, 0, len(segs))
	for _, s := range segs {
		out = append(out, s.ID)
	}
	return out
}

func (s *Server) selectArchiveCandidates(ctx context.Context, req archiveRequest) ([]catalog.Segment, error) {
	if req.SegmentID != "" {
		seg, err := s.catalog.GetSegment(ctx, req.SegmentID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, nil
			}
			return nil, catalogError{err}
		}
		if seg.State != catalog.StateSealed {
			return nil, fmt.Errorf("segment %s is not sealed (state=%s)", seg.ID, seg.State)
		}
		if !seg.LocalPath.Valid || seg.LocalPath.String == "" {
			return nil, fmt.Errorf("segment %s has no local file", seg.ID)
		}
		return []catalog.Segment{seg}, nil
	}
	d, err := config.ParseDuration(req.OlderThan)
	if err != nil {
		return nil, fmt.Errorf("invalid older_than: %w", err)
	}
	if d <= 0 {
		return nil, fmt.Errorf("older_than must be positive")
	}
	cutoff := time.Now().UTC().Add(-d)
	sealed, err := s.catalog.ListSegmentsByState(ctx, catalog.StateSealed)
	if err != nil {
		return nil, catalogError{err}
	}
	out := []catalog.Segment{}
	for _, seg := range sealed {
		if !seg.LocalPath.Valid || seg.LocalPath.String == "" {
			continue
		}
		// The window decides, not the latest event (#231).
		if seg.WindowEnd.Before(cutoff) {
			out = append(out, seg)
		}
	}
	return out, nil
}

func (s *Server) runArchiveJob(ctx context.Context, backend archive.Backend, jobID string, segs []catalog.Segment) error {
	var stdoutAcc, stderrAcc string
	flushOutput := func() {
		if stdoutAcc == "" && stderrAcc == "" {
			return
		}
		_ = s.jobs.AttachScriptOutput(ctx, jobID, stdoutAcc, stderrAcc)
	}
	for i, seg := range segs {
		if err := ctx.Err(); err != nil {
			flushOutput()
			return err
		}
		res, err := backend.Archive(ctx, archive.RefFromSegment(seg, s.logger))
		stdoutAcc = appendSegmentBlock(stdoutAcc, seg.ID, res.Stdout)
		stderrAcc = appendSegmentBlock(stderrAcc, seg.ID, res.Stderr)
		if err != nil {
			flushOutput()
			return fmt.Errorf("segment %s: %w", seg.ID, err)
		}
		if err := s.catalog.MarkSegmentArchived(ctx, seg.ID, catalog.ArchiveUpdate{
			S3URL:          res.S3URL,
			ArchiveRef:     res.ArchiveRef,
			ManifestSHA256: res.ManifestSHA256,
			ParquetSHA256:  res.ParquetSHA256,
		}); err != nil {
			flushOutput()
			return fmt.Errorf("segment %s catalog update: %w", seg.ID, err)
		}
		_ = s.jobs.UpdateProgress(ctx, jobID, jobs.Progress{
			Completed: i + 1,
			Total:     len(segs),
		})
	}
	flushOutput()
	return nil
}

func appendSegmentBlock(existing, id, addition string) string {
	if addition == "" {
		return existing
	}
	if existing == "" {
		return "--- " + id + " ---\n" + addition
	}
	return existing + "\n--- " + id + " ---\n" + addition
}

type verifyRequest struct {
	SegmentIDs []string `json:"segment_ids,omitempty"`
}

// maxVerifyIDs is the most segment ids one verify may name (#414). The
// script backend runs its script once for each, one at a time, and holds
// the lock that archiving and rehydrating need until the last is done.
// 200 is a week of hourly segments (168) with room for late ones; a
// verify of everything names no ids and is a single run of the script.
const maxVerifyIDs = 200

// checkVerifyIDs returns the ids to verify, each once. When one cannot
// be, it writes the error and returns false: the ids go to the archive
// script as arguments, so each must be safe in a path and in the
// catalog, in any state.
func (s *Server) checkVerifyIDs(w http.ResponseWriter, r *http.Request, ids []string) ([]string, bool) {
	if len(ids) > maxVerifyIDs {
		writeError(w, http.StatusBadRequest, "bad_request",
			fmt.Sprintf("segment_ids holds %d ids and can hold at most %d; leave it out to verify the whole archive", len(ids), maxVerifyIDs),
			map[string]any{"field": "segment_ids", "limit": maxVerifyIDs})
		return nil, false
	}
	var out, unknown []string
	seen := map[string]bool{}
	for _, id := range ids {
		if err := segments.CheckPathID(id); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error(), map[string]any{"field": "segment_ids"})
			return nil, false
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, id := range out {
		_, err := s.catalog.GetSegment(r.Context(), id)
		if errors.Is(err, sql.ErrNoRows) {
			unknown = append(unknown, id)
		} else if err != nil {
			s.writeInternalError(w, "loading segment", err)
			return nil, false
		}
	}
	if len(unknown) > 0 {
		writeError(w, http.StatusNotFound, "not_found", "some segment_ids are not in the catalog; nothing was verified",
			map[string]any{"segment_ids": unknown})
		return nil, false
	}
	return out, true
}

func (s *Server) handleArchiveVerify(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	audit.Annotate(r.Context(), "archive.verify", audit.Target{Type: "segment"}, nil)
	// One backend for the capability check and the verify (#207).
	backend := archive.Resolve(s.archiveBackend)
	if backend == nil || backend.Capabilities().Name == "none" {
		writeError(w, http.StatusNotImplemented, "archive_unsupported",
			"archive backend is set to 'none'", nil)
		return
	}
	caps := backend.Capabilities()
	if !caps.Verify {
		writeError(w, http.StatusNotImplemented, "verify_unsupported",
			"backend does not support verify", nil)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	var req verifyRequest
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
			return
		}
	}

	ids, ok := s.checkVerifyIDs(w, r, req.SegmentIDs)
	if !ok {
		return
	}
	result, err := backend.Verify(r.Context(), ids)
	if err != nil {
		if errors.Is(err, archive.ErrUnsupported) {
			writeError(w, http.StatusNotImplemented, "verify_unsupported",
				"backend reports verify unavailable", nil)
			return
		}
		writeError(w, http.StatusServiceUnavailable, caps.Name+"_unavailable", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// handleArchiveCapabilities serves GET /api/admin/archive/capabilities,
// surfacing per-mode availability for the configured backend. The script
// backend's "unknown" state appears when the operator's script didn't
// implement --probe (PRD §7.9.3).
func (s *Server) handleArchiveCapabilities(w http.ResponseWriter, r *http.Request) {
	if s.archiveBackend == nil {
		writeJSON(w, http.StatusOK, archive.CapabilityDetail{Backend: "none", Archive: "no", Retrieve: "no", Verify: "no"})
		return
	}
	writeJSON(w, http.StatusOK, s.archiveBackend.CapabilityDetail())
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if s.jobs == nil {
		writeError(w, http.StatusServiceUnavailable, "jobs_unavailable",
			"jobs manager not configured", nil)
		return
	}
	view, err := s.jobs.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "not_found", "job not found", nil)
			return
		}
		s.writeInternalError(w, "loading job", err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

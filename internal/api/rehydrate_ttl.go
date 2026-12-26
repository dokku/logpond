package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/pathparam"
	"github.com/dokku/logpond/internal/rehydration"
)

// #156: extend, pin, or set a rehydrated segment's time limit.

func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Patch("/api/rehydrated/{id}", s.handlePatchRehydrated)
	})
}

// patchRehydratedRequest is one of three bodies:
// {"extend_days": N}, {"persistent": true}, or
// {"persistent": false, "ttl_days": N}.
type patchRehydratedRequest struct {
	ExtendDays *int  `json:"extend_days"`
	Persistent *bool `json:"persistent"`
	TTLDays    *int  `json:"ttl_days"`
}

const patchShapes = `send one of {"extend_days": N}, {"persistent": true}, or {"persistent": false, "ttl_days": N}`

// parsePatchRehydrated maps a body to its operation. Day ranges are
// checked by rehydration.Update.
func parsePatchRehydrated(req patchRehydratedRequest) (rehydration.Op, bool) {
	switch {
	case req.ExtendDays != nil && req.Persistent == nil && req.TTLDays == nil:
		return rehydration.Op{Kind: rehydration.OpExtend, Days: *req.ExtendDays}, true
	case req.Persistent != nil && *req.Persistent && req.ExtendDays == nil && req.TTLDays == nil:
		return rehydration.Op{Kind: rehydration.OpPin}, true
	case req.Persistent != nil && !*req.Persistent && req.TTLDays != nil && req.ExtendDays == nil:
		return rehydration.Op{Kind: rehydration.OpSetLimit, Days: *req.TTLDays}, true
	}
	return rehydration.Op{}, false
}

func (s *Server) handlePatchRehydrated(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	id := pathparam.Get(r, "id")
	// Named before the body is read, so every failure row has an action
	// and a target; the parsed operation replaces the action.
	audit.Annotate(r.Context(), "rehydrated.extend", audit.Target{Type: "segment", ID: id, Name: id}, nil)

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	if len(bytes.TrimSpace(body)) == 0 {
		writeError(w, http.StatusBadRequest, "bad_request", patchShapes, nil)
		return
	}
	var req patchRehydratedRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
		return
	}
	op, ok := parsePatchRehydrated(req)
	if !ok {
		writeError(w, http.StatusBadRequest, "bad_request", patchShapes, nil)
		return
	}
	audit.Annotate(r.Context(), op.AuditAction(), audit.Target{}, op.AuditDetails())

	before, after, err := rehydration.Update(r.Context(), s.catalog, id, op, time.Now().UTC())
	if err != nil {
		writeRehydrationError(w, err)
		return
	}
	audit.SetChange(r.Context(), rehydration.Change(before), rehydration.Change(after))
	writeJSON(w, http.StatusOK, viewSegment(after))
}

// writeRehydrationError answers a rehydration error with its stable
// code. The API reports a segment that isn't rehydrated as 404
// not_found, matching DELETE /api/rehydrated/{id}.
func writeRehydrationError(w http.ResponseWriter, err error) {
	var e *rehydration.Error
	if !errors.As(err, &e) {
		writeInternalError(slog.Default(), w, "rehydration request failed", err)
		return
	}
	switch e.Code {
	case rehydration.CodeBadRequest, rehydration.CodeInvalidTTLDays:
		writeError(w, http.StatusBadRequest, e.Code, e.Message, nil)
	case rehydration.CodeNotFound, rehydration.CodeNotRehydrated:
		writeError(w, http.StatusNotFound, "not_found", e.Message, nil)
	case rehydration.CodeSegmentPersistent, rehydration.CodeConcurrentUpdate:
		writeError(w, http.StatusConflict, e.Code, e.Message, nil)
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", e.Message, nil)
	}
}

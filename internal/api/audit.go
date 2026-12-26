package api

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/go-chi/chi/v5"
)

// #157: reading the audit log (PRD §13.30).
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/admin/audit", s.handleListAudit)
		r.Get("/api/admin/audit/export", s.handleExportAudit)
		r.Get("/api/admin/audit/{id}", s.handleGetAudit)
	})
}

// AuditEventDTO is the API's audit event.
type AuditEventDTO struct {
	ID          int64          `json:"id"`
	At          string         `json:"at"`
	LastAt      *string        `json:"last_at"`
	RepeatCount int            `json:"repeat_count"`
	Actor       auditActorDTO  `json:"actor"`
	Action      string         `json:"action"`
	Result      string         `json:"result"`
	Status      *int           `json:"status"`
	ErrorCode   *string        `json:"error_code"`
	Target      auditTargetDTO `json:"target"`
	Request     string         `json:"request"`
	Details     map[string]any `json:"details"`
}

type auditActorDTO struct {
	UserID    *string `json:"user_id"`
	Name      string  `json:"name"`
	Deleted   bool    `json:"deleted"`
	Kind      string  `json:"kind"`
	Method    string  `json:"method"`
	TokenName *string `json:"token_name"`
	ClientIP  *string `json:"client_ip"`
}

type auditTargetDTO struct {
	Type *string `json:"type"`
	ID   *string `json:"id"`
	Name *string `json:"name"`
}

func optStr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// AuditDTO renders an event. exists reports whether an actor id still
// resolves to a user, for the "deleted user" marker.
func AuditDTO(e catalog.AuditEvent, exists func(id string) bool) AuditEventDTO {
	out := AuditEventDTO{
		ID: e.ID, At: e.At.UTC().Format(time.RFC3339), LastAt: optTime(e.LastAt.Valid, e.LastAt.Time),
		RepeatCount: e.RepeatCount, Action: e.Action, Result: e.Outcome, ErrorCode: optStr(e.ErrorCode), Request: e.Request,
		Actor: auditActorDTO{UserID: optStr(e.ActorUserID), Name: e.ActorName, Kind: e.ActorKind, Method: e.AuthMethod,
			TokenName: optStr(e.TokenName), ClientIP: optStr(e.ClientIP)},
		Target:  auditTargetDTO{Type: optStr(e.TargetType), ID: optStr(e.TargetID), Name: optStr(e.TargetName)},
		Details: map[string]any{},
	}
	if e.Status != 0 {
		st := e.Status
		out.Status = &st
	}
	if e.ActorUserID != "" && exists != nil {
		out.Actor.Deleted = !exists(e.ActorUserID)
	}
	if e.DetailsJSON != "" {
		_ = json.Unmarshal([]byte(e.DetailsJSON), &out.Details)
	}
	return out
}

// actorExists resolves which actor ids still exist.
func (s *Server) actorExists(r *http.Request, events []catalog.AuditEvent) func(string) bool {
	ids := make([]string, 0, len(events))
	for _, e := range events {
		ids = append(ids, e.ActorUserID)
	}
	names := map[string]string{}
	if s.catalog != nil {
		names, _ = s.catalog.UsernamesByID(r.Context(), ids)
	}
	return func(id string) bool { _, ok := names[id]; return ok }
}

// parseAuditRequest reads q, from, to, before and limit.
func parseAuditRequest(w http.ResponseWriter, r *http.Request) (audit.SearchRequest, bool) {
	q := r.URL.Query()
	req := audit.SearchRequest{Query: q.Get("q")}
	for _, f := range []struct {
		name string
		dst  *time.Time
	}{{"from", &req.From}, {"to", &req.To}} {
		if v := q.Get(f.name); v != "" {
			t, err := time.Parse(time.RFC3339, v)
			if err != nil {
				writeError(w, http.StatusBadRequest, "invalid_time_range", f.name+" must be RFC 3339", map[string]any{"field": f.name})
				return req, false
			}
			*f.dst = t
		}
	}
	if v := q.Get("before"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "bad_request", "before must be an event id", map[string]any{"field": "before"})
			return req, false
		}
		req.Before = n
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > audit.MaxPageSize {
			writeError(w, http.StatusBadRequest, "bad_request", "limit must be 1-500", map[string]any{"field": "limit"})
			return req, false
		}
		req.Limit = n
	}
	return req, true
}

// writeAuditQueryError maps query compile errors to the search API's
// error codes.
func writeAuditQueryError(w http.ResponseWriter, err error) bool {
	var qe audit.QueryError
	switch {
	case errors.As(err, &qe):
		writeError(w, http.StatusBadRequest, "invalid_query_syntax", qe.Msg, map[string]any{"column": qe.Col})
	case errors.Is(err, audit.ErrFilterTooDeep):
		writeError(w, http.StatusBadRequest, "filter_too_deep", err.Error(), nil)
	default:
		return false
	}
	return true
}

func (s *Server) handleListAudit(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	req, ok := parseAuditRequest(w, r)
	if !ok {
		return
	}
	req.Facets = true
	res, err := audit.Search(r.Context(), s.auditReader, req)
	if err != nil {
		if !writeAuditQueryError(w, err) {
			s.writeInternalError(w, "searching the audit log", err)
		}
		return
	}
	exists := s.actorExists(r, res.Events)
	type facetValue struct {
		Value string `json:"value"`
		Count int64  `json:"count"`
	}
	type facet struct {
		Values []facetValue `json:"values"`
		More   int64        `json:"more"`
	}
	out := struct {
		Events     []AuditEventDTO  `json:"events"`
		NextBefore *int64           `json:"next_before"`
		Total      int64            `json:"total"`
		Facets     map[string]facet `json:"facets"`
	}{Events: make([]AuditEventDTO, 0, len(res.Events)), Total: res.Total, Facets: map[string]facet{}}
	for _, e := range res.Events {
		out.Events = append(out.Events, AuditDTO(e, exists))
	}
	if res.NextBefore > 0 {
		nb := res.NextBefore
		out.NextBefore = &nb
	}
	for name, f := range res.Facets {
		vals := make([]facetValue, 0, len(f.Values))
		for _, v := range f.Values {
			vals = append(vals, facetValue{Value: v.Value, Count: v.Count})
		}
		out.Facets[name] = facet{Values: vals, More: f.More}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleGetAudit(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found", "audit event not found", nil)
		return
	}
	e, err := s.auditReader.GetAuditEvent(r.Context(), id)
	if catalog.IsNoRows(err) {
		writeError(w, http.StatusNotFound, "not_found", "audit event not found", nil)
		return
	}
	if err != nil {
		s.writeInternalError(w, "loading audit event", err)
		return
	}
	writeJSON(w, http.StatusOK, AuditDTO(e, s.actorExists(r, []catalog.AuditEvent{e})))
}

// handleExportAudit streams matching events as CSV. One export runs at
// a time; it has a 5-minute write deadline and reads in keyset batches,
// each read fully before it is written, so no cursor stays open while a
// slow client reads.
func (s *Server) handleExportAudit(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	req, ok := parseAuditRequest(w, r)
	if !ok {
		return
	}
	f, err := req.Filter(time.Now())
	if err != nil {
		if !writeAuditQueryError(w, err) {
			s.writeInternalError(w, "reading the audit log", err)
		}
		return
	}
	select {
	case s.exportSlot <- struct{}{}:
	default:
		writeError(w, http.StatusTooManyRequests, "rate_limited", "another audit export is running; try again when it finishes", nil)
		return
	}
	defer func() { <-s.exportSlot }()
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(5 * time.Minute)); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "could not set the export's write deadline", nil)
		return
	}
	// Merged, so whoever can cause exports can't fill the log with them
	// (#412).
	s.audit.Record(r.Context(), audit.Event{Action: "audit.export", Request: "GET /api/admin/audit/export", MergeRepeats: true,
		Target: audit.Target{Type: "audit"}, Details: map[string]any{"q": req.Query}})

	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="logpond-audit.csv"`)
	cw := csv.NewWriter(w)
	_ = cw.Write(audit.CSVHeader)
	written := 0
	before := req.Before
	for written < audit.ExportMaxRows {
		batch, err := s.auditReader.ListAuditEvents(r.Context(), f, before, min(audit.ExportBatch, audit.ExportMaxRows-written))
		if err != nil {
			if written > 0 {
				// The status line is out: a dropped connection tells the
				// client that the file is not whole (#416).
				s.abortExport(err)
			}
			w.Header().Del("Content-Disposition")
			s.writeInternalError(w, "reading the audit log", err)
			return
		}
		if len(batch) == 0 {
			break
		}
		for _, e := range batch {
			_ = cw.Write(audit.CSVRecord(e))
		}
		written += len(batch)
		before = batch[len(batch)-1].ID
		cw.Flush()
		if cw.Error() != nil || len(batch) < audit.ExportBatch {
			break
		}
	}
	if written >= audit.ExportMaxRows {
		_ = cw.Write([]string{"# export stopped at " + strconv.Itoa(audit.ExportMaxRows) + " rows; narrow the time range or query"})
	}
	cw.Flush()
}

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/go-chi/chi/v5"
)

// #154: manage promoted attributes from the UI and API. Config-file
// promotions are listed but read-only; UI rows live in the catalog.

func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/admin/promoted-attributes", s.handleListPromotedAttributes)
		r.Post("/api/admin/promoted-attributes", s.handleCreatePromotedAttribute)
		r.Get("/api/admin/promoted-attributes/suggest-type", s.handleSuggestPromotedType)
		r.Patch("/api/admin/promoted-attributes/{field}", s.handlePatchPromotedAttribute)
		r.Delete("/api/admin/promoted-attributes/{field}", s.handleDeletePromotedAttribute)
	})
}

const (
	// promoteSampleValues and promoteSampleBudget bound one type
	// suggestion: at most 2,000 values, and 5 s including the wait for
	// the sampler slot.
	promoteSampleValues = 2000
	promoteSampleBudget = 5 * time.Second
	// promote154AuditFieldMax caps the unvalidated field text an audit
	// entry carries.
	promote154AuditFieldMax = 200
)

// promote154AuditFunc annotates the current request for the audit log
// before a promotion write: action is promoted_attribute.create, update
// or delete, field is the target ("" for none) and details the request
// values. The returned func adds the before and after state after a
// successful write (nil for the missing side).
//
// #157 fills it with audit.Annotate and audit.SetChange
// (promoteAudit in promoted_audit.go); promote154NoAudit is for tests.
type promote154AuditFunc func(r *http.Request, action, field string, details map[string]any) (done func(before, after map[string]any))

func promote154NoAudit(*http.Request, string, string, map[string]any) func(before, after map[string]any) {
	return func(before, after map[string]any) {}
}

// promotedAttributeDTO is the wire shape of one promotion.
type promotedAttributeDTO struct {
	Field      string `json:"field"`
	Type       string `json:"type"`
	Source     string `json:"source"`
	Status     string `json:"status"`
	ConfigType string `json:"config_type,omitempty"`
	CreatedAt  string `json:"created_at,omitempty"`
	UpdatedAt  string `json:"updated_at,omitempty"`
}

func promotedEntryToDTO(e promote.Entry) promotedAttributeDTO {
	out := promotedAttributeDTO{
		Field:      e.Field.Name,
		Type:       string(e.Field.Type),
		Source:     string(e.Source),
		Status:     string(e.Status),
		ConfigType: string(e.ConfigType),
	}
	if !e.CreatedAt.IsZero() {
		out.CreatedAt = e.CreatedAt.UTC().Format(time.RFC3339)
	}
	if !e.UpdatedAt.IsZero() {
		out.UpdatedAt = e.UpdatedAt.UTC().Format(time.RFC3339)
	}
	return out
}

// promote154AuditMap is the audit before/after state of an entry: the
// API's field names, without timestamps.
func promote154AuditMap(e promote.Entry) map[string]any {
	return map[string]any{
		"field":  e.Field.Name,
		"type":   string(e.Field.Type),
		"source": string(e.Source),
		"status": string(e.Status),
	}
}

// promote154AuditTarget returns the field to use as the audit target,
// or "" and the field text (truncated) as a detail when it isn't valid.
func promote154AuditTarget(field string, details map[string]any) string {
	if promote.ValidateName(field) == nil {
		return field
	}
	if len(field) > promote154AuditFieldMax {
		field = field[:promote154AuditFieldMax]
	}
	details["field"] = field
	return ""
}

// promotedFieldParam is the {field} path parameter, decoded and in its
// canonical form. chi routes on r.URL.RawPath when Go set one, which it
// does when the path holds an escape it would write differently, such as
// %2F: then the parameter (attributes.label."app.kubernetes.io/name")
// arrives still escaped and is decoded here. Otherwise chi routes on the
// decoded path and the parameter is already decoded, so decoding it again
// would break a key holding % (attributes."50%"). A name that isn't valid
// is passed on as decoded, for the registry to refuse.
func promotedFieldParam(w http.ResponseWriter, r *http.Request) (string, bool) {
	field := chi.URLParam(r, "field")
	if r.URL.RawPath != "" {
		var err error
		if field, err = url.PathUnescape(field); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "field: invalid escape in the path", map[string]any{"field": "field"})
			return "", false
		}
	}
	if canon, err := promote.CanonicalName(field); err == nil {
		field = canon
	}
	return field, true
}

type promotedAttributesListResponse struct {
	Limit              int                    `json:"limit"`
	Used               int                    `json:"used"`
	PromotedAttributes []promotedAttributeDTO `json:"promoted_attributes"`
}

func (s *Server) handleListPromotedAttributes(w http.ResponseWriter, r *http.Request) {
	if s.promotions == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "promoted attributes not configured", nil)
		return
	}
	entries := s.promotions.Entries()
	out := promotedAttributesListResponse{
		Limit:              promote.MaxFields,
		Used:               s.promotions.Used(),
		PromotedAttributes: make([]promotedAttributeDTO, 0, len(entries)),
	}
	for _, e := range entries {
		out.PromotedAttributes = append(out.PromotedAttributes, promotedEntryToDTO(e))
	}
	writeJSON(w, http.StatusOK, out)
}

type createPromotedAttributeRequest struct {
	Field string `json:"field"`
	Type  string `json:"type"`
}

func (s *Server) handleCreatePromotedAttribute(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var req createPromotedAttributeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
		return
	}
	if canon, err := promote.CanonicalName(req.Field); err == nil {
		req.Field = canon
	}
	details := map[string]any{}
	if req.Type != "" {
		details["type"] = req.Type
	}
	target := promote154AuditTarget(req.Field, details)
	done := s.auditPromotion(r, "promoted_attribute.create", target, details)
	if s.promotions == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "promoted attributes not configured", nil)
		return
	}
	entry, err := s.promotions.Create(r.Context(), promote.Field{Name: req.Field, Type: promote.Type(req.Type)})
	if err != nil {
		writePromotedAttributeError(w, err)
		return
	}
	done(nil, promote154AuditMap(entry))
	writeJSON(w, http.StatusCreated, promotedEntryToDTO(entry))
}

type patchPromotedAttributeRequest struct {
	Type string `json:"type"`
}

func (s *Server) handlePatchPromotedAttribute(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	field, ok := promotedFieldParam(w, r)
	if !ok {
		return
	}
	details := map[string]any{}
	target := promote154AuditTarget(field, details)
	done := s.auditPromotion(r, "promoted_attribute.update", target, details)
	if s.promotions == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "promoted attributes not configured", nil)
		return
	}
	var req patchPromotedAttributeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
		return
	}
	if req.Type != "" {
		// A later annotation merges into the first (plan 154 §9a).
		done = s.auditPromotion(r, "promoted_attribute.update", target, map[string]any{"type": req.Type})
	}
	before, after, err := s.promotions.Update(r.Context(), field, promote.Type(req.Type))
	if err != nil {
		writePromotedAttributeError(w, err)
		return
	}
	done(promote154AuditMap(before), promote154AuditMap(after))
	writeJSON(w, http.StatusOK, promotedEntryToDTO(after))
}

func (s *Server) handleDeletePromotedAttribute(w http.ResponseWriter, r *http.Request) {
	field, ok := promotedFieldParam(w, r)
	if !ok {
		return
	}
	details := map[string]any{}
	target := promote154AuditTarget(field, details)
	done := s.auditPromotion(r, "promoted_attribute.delete", target, details)
	if s.promotions == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "promoted attributes not configured", nil)
		return
	}
	before, err := s.promotions.Delete(r.Context(), field)
	if err != nil {
		writePromotedAttributeError(w, err)
		return
	}
	done(promote154AuditMap(before), nil)
	w.WriteHeader(http.StatusNoContent)
}

func writePromotedAttributeError(w http.ResponseWriter, err error) {
	var ie *promote.InvalidError
	var ce *promote.ConflictError
	switch {
	case errors.As(err, &ie):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), map[string]any{"field": ie.Input})
	case errors.As(err, &ce):
		writeError(w, http.StatusConflict, "promoted_attribute_conflict", err.Error(), map[string]any{
			"source":   string(ce.Source),
			"existing": ce.Existing,
		})
	case errors.Is(err, promote.ErrLimit):
		writeError(w, http.StatusConflict, "promoted_attribute_limit",
			"all promoted attribute slots are in use; remove one to promote another", map[string]any{"limit": promote.MaxFields})
	case errors.Is(err, promote.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "promoted attribute not found", nil)
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
	}
}

type promoteTypeFit struct {
	Type       string `json:"type"`
	WouldntFit int    `json:"wouldnt_fit"`
}

type suggestPromotedTypeResponse struct {
	Field     string           `json:"field"`
	Sampled   int              `json:"sampled"`
	Segments  int              `json:"segments"`
	Partial   bool             `json:"partial"`
	Suggested string           `json:"suggested"`
	Types     []promoteTypeFit `json:"types"`
}

func (s *Server) handleSuggestPromotedType(w http.ResponseWriter, r *http.Request) {
	field := r.URL.Query().Get("field")
	if err := promote.ValidateName(field); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "field: "+err.Error(), map[string]any{"field": "field"})
		return
	}
	if canon, err := promote.CanonicalName(field); err == nil {
		field = canon
	}
	if s.executor == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "query executor not configured", nil)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), promoteSampleBudget)
	defer cancel()
	sample, err := s.executor.SamplePromoteFit(ctx, field, promoteSampleValues, s.facetSampleSize)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	out := suggestPromotedTypeResponse{
		Field:     field,
		Sampled:   sample.Sampled,
		Segments:  sample.Segments,
		Partial:   sample.Partial,
		Suggested: string(query.SuggestType(sample)),
	}
	for _, t := range []promote.Type{promote.TypeString, promote.TypeNumber, promote.TypeBool} {
		out.Types = append(out.Types, promoteTypeFit{Type: string(t), WouldntFit: sample.WouldntFit[t]})
	}
	writeJSON(w, http.StatusOK, out)
}

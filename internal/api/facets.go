package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/pathparam"
)

// facetDef is the wire shape used by the §13.16-§13.19 CRUD endpoints.
type facetDef struct {
	Name           string  `json:"name"`
	Field          string  `json:"field"`
	DisplayLabel   string  `json:"display_label"`
	CardinalityCap int     `json:"cardinality_cap"`
	ValueType      string  `json:"value_type"`
	Kind           string  `json:"kind"`
	Source         *string `json:"source"`
	CreatedAt      string  `json:"created_at,omitempty"`
	UpdatedAt      string  `json:"updated_at,omitempty"`
	// Built-in facets only (#155): where the effective cap comes from
	// (default, config or ui) and the cap set from the UI or API.
	CapSource        string `json:"cap_source,omitempty"`
	UICardinalityCap *int   `json:"ui_cardinality_cap,omitempty"`
	// Config custom facets only (#185): the UI facet of the same name
	// this one hides. DELETE on the name deletes it.
	HiddenUIFacet *hiddenUIFacetDTO `json:"hidden_ui_facet,omitempty"`
}

type hiddenUIFacetDTO struct {
	Field          string `json:"field"`
	DisplayLabel   string `json:"display_label"`
	CardinalityCap int    `json:"cardinality_cap"`
}

func definitionToDTO(d facets.Definition) facetDef {
	out := facetDef{
		Name:           d.Name,
		Field:          d.Field,
		DisplayLabel:   d.DisplayLabel,
		CardinalityCap: d.CardinalityCap,
		ValueType:      d.ValueType,
		Kind:           string(d.Kind),
	}
	if d.Source != "" {
		s := string(d.Source)
		out.Source = &s
	}
	if !d.CreatedAt.IsZero() {
		out.CreatedAt = d.CreatedAt.UTC().Format(time.RFC3339)
	}
	if !d.UpdatedAt.IsZero() {
		out.UpdatedAt = d.UpdatedAt.UTC().Format(time.RFC3339)
	}
	if d.Kind == facets.KindBuiltin {
		out.CapSource = string(d.CapSource)
		if d.UICap > 0 {
			v := d.UICap
			out.UICardinalityCap = &v
		}
	}
	if h := d.HiddenUI; h != nil {
		out.HiddenUIFacet = &hiddenUIFacetDTO{Field: h.Field, DisplayLabel: h.DisplayLabel, CardinalityCap: h.CardinalityCap}
	}
	return out
}

func (s *Server) handleListFacets(w http.ResponseWriter, r *http.Request) {
	if s.facets == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "facets registry not configured", nil)
		return
	}
	defs := s.facets.List()
	out := struct {
		Facets []facetDef `json:"facets"`
	}{Facets: make([]facetDef, 0, len(defs))}
	for _, d := range defs {
		out.Facets = append(out.Facets, definitionToDTO(d))
	}
	writeJSON(w, http.StatusOK, out)
}

type createFacetRequest struct {
	Name           string `json:"name"`
	Field          string `json:"field"`
	DisplayLabel   string `json:"display_label"`
	CardinalityCap int    `json:"cardinality_cap"`
	ValueType      string `json:"value_type"`
}

func (s *Server) handleCreateFacet(w http.ResponseWriter, r *http.Request) {
	if s.facets == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "facets registry not configured", nil)
		return
	}
	defer r.Body.Close()
	var req createFacetRequest
	audit.Annotate(r.Context(), "facet.create", audit.Target{Type: "facet"}, nil)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeFacetDecodeError(w, err)
		return
	}
	audit.Annotate(r.Context(), "", audit.Target{Type: "facet", ID: req.Name, Name: req.Name}, nil)
	def, err := s.facets.CreateUI(r.Context(), facets.CreateInput{
		Name:           req.Name,
		Field:          req.Field,
		DisplayLabel:   req.DisplayLabel,
		CardinalityCap: req.CardinalityCap,
		ValueType:      req.ValueType,
	})
	if err != nil {
		s.writeFacetError(w, err)
		return
	}
	audit.SetChange(r.Context(), nil, facets.AuditChange(def))
	writeJSON(w, http.StatusCreated, definitionToDTO(def))
}

type patchFacetRequest struct {
	DisplayLabel   *string `json:"display_label"`
	CardinalityCap *int    `json:"cardinality_cap"`
}

func (s *Server) handlePatchFacet(w http.ResponseWriter, r *http.Request) {
	if s.facets == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "facets registry not configured", nil)
		return
	}
	name := pathparam.Get(r, "name")
	audit.Annotate(r.Context(), "facet.update", audit.Target{Type: "facet", ID: name, Name: name}, nil)
	defer r.Body.Close()
	var req patchFacetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeFacetDecodeError(w, err)
		return
	}
	in := facets.PatchInput{DisplayLabel: req.DisplayLabel, CardinalityCap: req.CardinalityCap}
	var before, def facets.Definition
	var err error
	if d, ok := s.facets.Get(name); ok && d.Kind == facets.KindBuiltin {
		// #155: a built-in's cap is set from the API; its label is fixed.
		before, def, err = s.facets.PatchBuiltin(r.Context(), name, in)
	} else {
		before = d
		def, err = s.facets.UpdateUI(r.Context(), name, in)
	}
	if err != nil {
		s.writeFacetError(w, err)
		return
	}
	if b, a, changed := facets.AuditChanges(before, def); changed {
		audit.SetChange(r.Context(), b, a)
	}
	writeJSON(w, http.StatusOK, definitionToDTO(def))
}

func (s *Server) handleDeleteFacet(w http.ResponseWriter, r *http.Request) {
	if s.facets == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "facets registry not configured", nil)
		return
	}
	name := pathparam.Get(r, "name")
	audit.Annotate(r.Context(), "facet.delete", audit.Target{Type: "facet", ID: name, Name: name}, nil)
	// DeleteUI returns what it deleted: a UI facet, or the UI facet a
	// config facet hid (#185), not the config facet.
	deleted, err := s.facets.DeleteUI(r.Context(), name)
	if err != nil {
		s.writeFacetError(w, err)
		return
	}
	audit.SetChange(r.Context(), facets.AuditChange(deleted), nil)
	w.WriteHeader(http.StatusNoContent)
}

// writeFacetDecodeError answers a facet create or patch body that
// doesn't decode; a cap that isn't a whole number names the field.
func writeFacetDecodeError(w http.ResponseWriter, err error) {
	var te *json.UnmarshalTypeError
	if errors.As(err, &te) && te.Field == "cardinality_cap" {
		writeError(w, http.StatusBadRequest, "bad_request", "cardinality_cap must be a whole number",
			map[string]any{"field": "cardinality_cap"})
		return
	}
	writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
}

func (s *Server) writeFacetError(w http.ResponseWriter, err error) {
	var details map[string]any
	var fe *facets.FieldError
	if errors.As(err, &fe) {
		details = map[string]any{"field": fe.Field}
	}
	switch {
	case errors.Is(err, facets.ErrConflict):
		writeError(w, http.StatusConflict, "facet_conflict", err.Error(), details)
	case errors.Is(err, facets.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error(), nil)
	case errors.Is(err, facets.ErrInvalid):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), details)
	default:
		s.logger.Error("facet operation failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
	}
}

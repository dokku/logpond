package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

// Saved facet sets (#79, PRD §13.28): a named sidebar layout stored in
// the catalog's facet_sets table.
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/facet-sets", s.handleListFacetSets)
		r.Post("/api/facet-sets", s.handleCreateFacetSet)
		r.Patch("/api/facet-sets/{id}", s.handleUpdateFacetSet)
		r.Delete("/api/facet-sets/{id}", s.handleDeleteFacetSet)
	})
}

const (
	facetSetMaxBody   = 64 << 10
	facetSetMaxName   = 200
	facetSetMaxFacets = 200
)

// facetSetEntry is one facet of a set, in sidebar order.
type facetSetEntry struct {
	Name     string `json:"name"`
	Expanded bool   `json:"expanded"`
}

type facetSetDTO struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Facets    []facetSetEntry `json:"facets"`
	CreatedAt string          `json:"created_at"`
	UpdatedAt string          `json:"updated_at"`
	CreatedBy *creatorDTO     `json:"created_by"`
}

// facetSetRequest is the body of create and update. Name and Facets are
// raw so update can tell a missing field from an empty one.
type facetSetRequest struct {
	Name   *string         `json:"name"`
	Facets json.RawMessage `json:"facets"`
}

func facetSetToDTO(s catalog.FacetSet, creator creatorResolver) facetSetDTO {
	out := facetSetDTO{
		CreatedBy: creator(s.CreatedBy),
		ID:        s.ID,
		Name:      s.Name,
		Facets:    []facetSetEntry{},
		CreatedAt: s.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt: s.UpdatedAt.UTC().Format(time.RFC3339),
	}
	_ = json.Unmarshal([]byte(s.FacetsJSON), &out.Facets)
	if out.Facets == nil {
		out.Facets = []facetSetEntry{}
	}
	return out
}

func (s *Server) handleListFacetSets(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	rows, err := s.catalog.ListFacetSets(r.Context())
	if err != nil {
		s.logger.Error("listing facet sets", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	out := struct {
		FacetSets []facetSetDTO `json:"facet_sets"`
	}{FacetSets: make([]facetSetDTO, 0, len(rows))}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.CreatedBy)
	}
	creator := s.creators(r.Context(), ids)
	for _, row := range rows {
		out.FacetSets = append(out.FacetSets, facetSetToDTO(row, creator))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleCreateFacetSet(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	req, ok := s.decodeFacetSetRequest(w, r)
	if !ok {
		return
	}
	if req.Name != nil {
		audit.Annotate(r.Context(), "facet_set.create", audit.Target{Type: "facet_set", Name: strings.TrimSpace(*req.Name)}, nil)
	} else {
		audit.Annotate(r.Context(), "facet_set.create", audit.Target{}, nil)
	}
	if req.Name == nil {
		writeError(w, http.StatusBadRequest, "bad_request", "name is required", map[string]any{"field": "name"})
		return
	}
	if len(req.Facets) == 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "facets is required", map[string]any{"field": "facets"})
		return
	}
	name, ok := validateFacetSetName(w, *req.Name)
	if !ok {
		return
	}
	facetsJSON, ok := s.validateFacetSetFacets(w, req.Facets)
	if !ok {
		return
	}
	now := time.Now().UTC().Truncate(time.Second)
	row := catalog.FacetSet{
		ID:         "fs-" + uuid.NewString()[:8],
		Name:       name,
		FacetsJSON: facetsJSON,
		CreatedAt:  now,
		UpdatedAt:  now,
		CreatedBy:  actorID(r),
	}
	if err := s.catalog.InsertFacetSet(r.Context(), row); err != nil {
		s.writeFacetSetStoreError(w, err, name)
		return
	}
	audit.Annotate(r.Context(), "", audit.Target{Type: "facet_set", ID: row.ID, Name: row.Name}, nil)
	audit.SetChange(r.Context(), nil, facetSetChange(row))
	writeJSON(w, http.StatusCreated, facetSetToDTO(row, s.creators(r.Context(), []string{row.CreatedBy})))
}

func (s *Server) handleUpdateFacetSet(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	id := chi.URLParam(r, "id")
	audit.Annotate(r.Context(), "facet_set.update", audit.Target{Type: "facet_set", ID: id}, nil)
	req, ok := s.decodeFacetSetRequest(w, r)
	if !ok {
		return
	}
	row, found, err := s.catalog.GetFacetSet(r.Context(), id)
	if err != nil {
		s.logger.Error("loading facet set", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("facet set %q not found", id), nil)
		return
	}
	before := row
	audit.Annotate(r.Context(), "", audit.Target{Type: "facet_set", ID: id, Name: row.Name}, nil)
	if req.Name != nil {
		if row.Name, ok = validateFacetSetName(w, *req.Name); !ok {
			return
		}
	}
	if len(req.Facets) > 0 {
		if row.FacetsJSON, ok = s.validateFacetSetFacets(w, req.Facets); !ok {
			return
		}
	}
	row.UpdatedAt = time.Now().UTC().Truncate(time.Second)
	if err := s.catalog.UpdateFacetSet(r.Context(), row); err != nil {
		s.writeFacetSetStoreError(w, err, row.Name)
		return
	}
	audit.SetChange(r.Context(), facetSetChange(before), facetSetChange(row))
	writeJSON(w, http.StatusOK, facetSetToDTO(row, s.creators(r.Context(), []string{row.CreatedBy})))
}

func (s *Server) handleDeleteFacetSet(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	id := chi.URLParam(r, "id")
	before, found, _ := s.catalog.GetFacetSet(r.Context(), id)
	audit.Annotate(r.Context(), "facet_set.delete", audit.Target{Type: "facet_set", ID: id, Name: before.Name}, nil)
	ok, err := s.catalog.DeleteFacetSet(r.Context(), id)
	if err != nil {
		s.logger.Error("deleting facet set", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("facet set %q not found", id), nil)
		return
	}
	if found {
		audit.SetChange(r.Context(), facetSetChange(before), nil)
	}
	w.WriteHeader(http.StatusNoContent)
}

// facetSetChange is a facet set's audit before/after shape.
func facetSetChange(s catalog.FacetSet) map[string]any {
	var facets any
	_ = json.Unmarshal([]byte(s.FacetsJSON), &facets)
	return map[string]any{"id": s.ID, "name": s.Name, "facets": facets}
}

func (s *Server) decodeFacetSetRequest(w http.ResponseWriter, r *http.Request) (facetSetRequest, bool) {
	defer r.Body.Close()
	var req facetSetRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, facetSetMaxBody)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
		return req, false
	}
	if string(bytes.TrimSpace(req.Facets)) == "null" {
		req.Facets = nil
	}
	return req, true
}

func validateFacetSetName(w http.ResponseWriter, raw string) (string, bool) {
	name := strings.TrimSpace(raw)
	if name == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "name is required", map[string]any{"field": "name"})
		return "", false
	}
	if utf8.RuneCountInString(name) > facetSetMaxName {
		writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("name is longer than %d characters", facetSetMaxName), map[string]any{"field": "name"})
		return "", false
	}
	return name, true
}

// validateFacetSetFacets checks the facets list and returns it as the
// JSON text to store. Every name must be a facet defined now; a facet
// deleted later stays in the set and is skipped when the set is applied.
func (s *Server) validateFacetSetFacets(w http.ResponseWriter, raw json.RawMessage) (string, bool) {
	var entries []facetSetEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "facets must be an array of {name, expanded} objects", map[string]any{"field": "facets"})
		return "", false
	}
	if len(entries) > facetSetMaxFacets {
		writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("facets has more than %d entries", facetSetMaxFacets), map[string]any{"field": "facets"})
		return "", false
	}
	seen := make(map[string]bool, len(entries))
	for i, e := range entries {
		field := fmt.Sprintf("facets[%d].name", i)
		e.Name = strings.TrimSpace(e.Name)
		entries[i].Name = e.Name
		if e.Name == "" {
			writeError(w, http.StatusBadRequest, "bad_request", field+" is required", map[string]any{"field": field})
			return "", false
		}
		if seen[e.Name] {
			writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("facet %q is listed twice", e.Name), map[string]any{"field": field})
			return "", false
		}
		seen[e.Name] = true
		if s.facets != nil {
			if _, ok := s.facets.Get(e.Name); !ok {
				writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("no facet named %q", e.Name), map[string]any{"field": field})
				return "", false
			}
		}
	}
	if entries == nil {
		entries = []facetSetEntry{}
	}
	out, err := json.Marshal(entries)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), map[string]any{"field": "facets"})
		return "", false
	}
	return string(out), true
}

func (s *Server) writeFacetSetStoreError(w http.ResponseWriter, err error, name string) {
	switch {
	case errors.Is(err, catalog.ErrFacetSetNameTaken):
		writeError(w, http.StatusConflict, "facet_set_conflict",
			fmt.Sprintf("a facet set named %q already exists", name), map[string]any{"field": "name"})
	case errors.Is(err, catalog.ErrFacetSetNotFound):
		writeError(w, http.StatusNotFound, "not_found", "facet set not found", nil)
	default:
		s.logger.Error("saving facet set", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
	}
}

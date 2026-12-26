package api

import (
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/go-chi/chi/v5"
)

// #160: ingest tokens and the Require a token switch, per source (PRD
// §13.33). The writes are browser-only (rule 9a): an API token can list
// sources but not change them.
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/admin/sources", s.handleListSources)
		r.Get("/api/admin/sources/{source}", s.handleGetSource)
		r.Patch("/api/admin/sources/{source}", s.handlePatchSource)
		r.Post("/api/admin/sources/{source}/ingest-tokens", s.handleCreateIngestToken)
		r.Patch("/api/admin/sources/{source}/ingest-tokens/{id}", s.handleRenameIngestToken)
		r.Post("/api/admin/sources/{source}/ingest-tokens/{id}/revoke", s.handleRevokeIngestToken)
		r.Post("/api/admin/sources/{source}/ingest-tokens/{id}/restore", s.handleRestoreIngestToken)
		r.Delete("/api/admin/sources/{source}/ingest-tokens/{id}", s.handleDeleteIngestToken)
	})
}

// maxIngestTokenBody caps the JSON bodies of these routes.
const maxIngestTokenBody = 4 << 10

type ingestTokenDTO struct {
	ID           string      `json:"id"`
	Label        string      `json:"label"`
	Prefix       string      `json:"prefix"`
	CreatedAt    string      `json:"created_at"`
	CreatedBy    *creatorDTO `json:"created_by"`
	LastUsedAt   *string     `json:"last_used_at"`
	AlsoInConfig []string    `json:"also_in_config"`
	RevokedAt    *string     `json:"revoked_at,omitempty"`
	RevokedBy    *creatorDTO `json:"revoked_by,omitempty"`
	DeletesAt    *string     `json:"deletes_at,omitempty"`
}

type configTokenDTO struct {
	Origins     []string `json:"origins"`
	EnvVar      string   `json:"env_var,omitempty"`
	Fingerprint string   `json:"fingerprint"`
	LastUsedAt  *string  `json:"last_used_at"`
}

type sourceDTO struct {
	Name                string           `json:"name"`
	Configured          bool             `json:"configured"`
	Endpoint            string           `json:"endpoint"`
	RequireToken        bool             `json:"require_token"`
	RequireTokenSetting bool             `json:"require_token_setting"`
	RequireLocked       bool             `json:"require_locked"`
	Conflicts           int              `json:"conflicts"`
	Tokens              []ingestTokenDTO `json:"tokens"`
	ConfigTokens        []configTokenDTO `json:"config_tokens"`
	Revoked             []ingestTokenDTO `json:"revoked"`
	// Extract is the source's extraction rules (#159).
	Extract *extractDTO `json:"extract,omitempty"`
}

type createdIngestTokenDTO struct {
	ingestTokenDTO
	// Token is the secret, shown once.
	Token string `json:"token"`
}

func timeStr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := rfc3339(*t)
	return &s
}

func byDTO(id, name string) *creatorDTO {
	if id == "" {
		return nil
	}
	return &creatorDTO{ID: id, Name: name}
}

func toIngestTokenDTO(t ingesttoken.TokenView) ingestTokenDTO {
	d := ingestTokenDTO{ID: t.ID, Label: t.Label, Prefix: t.Prefix, CreatedAt: rfc3339(t.CreatedAt),
		CreatedBy: byDTO(t.CreatedByID, t.CreatedBy), LastUsedAt: timeStr(t.LastUsedAt), AlsoInConfig: t.AlsoInConfig,
		RevokedAt: timeStr(t.RevokedAt), DeletesAt: timeStr(t.DeletesAt)}
	if d.AlsoInConfig == nil {
		d.AlsoInConfig = []string{}
	}
	if t.RevokedAt != nil {
		d.RevokedBy = byDTO(t.RevokedByID, t.RevokedBy)
	}
	return d
}

func toSourceDTO(v ingesttoken.SourceView) sourceDTO {
	d := sourceDTO{Name: v.Name, Configured: v.Configured, Endpoint: v.Endpoint, RequireToken: v.RequireToken,
		RequireTokenSetting: v.RequireTokenSetting, RequireLocked: v.RequireLocked, Conflicts: v.Conflicts,
		Tokens: []ingestTokenDTO{}, ConfigTokens: []configTokenDTO{}, Revoked: []ingestTokenDTO{}}
	for _, t := range v.Tokens {
		d.Tokens = append(d.Tokens, toIngestTokenDTO(t))
	}
	for _, t := range v.Revoked {
		d.Revoked = append(d.Revoked, toIngestTokenDTO(t))
	}
	for _, c := range v.ConfigTokens {
		d.ConfigTokens = append(d.ConfigTokens, configTokenDTO{Origins: c.Origins, EnvVar: c.EnvVar,
			Fingerprint: c.Fingerprint, LastUsedAt: timeStr(c.LastUsedAt)})
	}
	return d
}

// ingestTokensOn answers 503 when the server has no registry.
func (s *Server) ingestTokensOn(w http.ResponseWriter) bool {
	if s.ingestTokens == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "ingest token management is not configured", nil)
		return false
	}
	return true
}

// writeIngestTokenError maps registry errors to responses.
func writeIngestTokenError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ingesttoken.ErrUnknownSource):
		writeError(w, http.StatusNotFound, "unknown_source", "source is not configured", nil)
	case errors.Is(err, ingesttoken.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "ingest token not found", nil)
	case errors.Is(err, ingesttoken.ErrInvalidLabel), errors.Is(err, ingesttoken.ErrRevoked):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
	case errors.Is(err, ingesttoken.ErrConflict):
		writeError(w, http.StatusConflict, "token_conflict", err.Error(), nil)
	case errors.Is(err, ingesttoken.ErrLimit):
		writeError(w, http.StatusConflict, "token_limit", err.Error(), nil)
	case errors.Is(err, ingesttoken.ErrActive):
		writeError(w, http.StatusConflict, "token_active", err.Error(), nil)
	default:
		writeInternalError(slog.Default(), w, "ingest token request failed", err)
	}
}

func (s *Server) handleListSources(w http.ResponseWriter, r *http.Request) {
	if !s.ingestTokensOn(w) {
		return
	}
	out := []sourceDTO{}
	seen := map[string]bool{}
	for _, v := range s.ingestTokens.List() {
		seen[v.Name] = true
		out = append(out, s.sourceWithExtract(v))
	}
	// #159: a source that left the config with stored extraction rules
	// and no tokens is listed too, so its rules can be deleted.
	if s.extraction != nil {
		for _, name := range s.extraction.Orphans() {
			if !seen[name] {
				out = append(out, s.orphanSource(name))
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": out})
}

func (s *Server) handleGetSource(w http.ResponseWriter, r *http.Request) {
	if !s.ingestTokensOn(w) {
		return
	}
	d, ok := s.sourceByName(chi.URLParam(r, "source"))
	if !ok {
		writeIngestTokenError(w, ingesttoken.ErrUnknownSource)
		return
	}
	writeJSON(w, http.StatusOK, d)
}

type patchSourceRequest struct {
	RequireToken *bool `json:"require_token"`
}

func (s *Server) handlePatchSource(w http.ResponseWriter, r *http.Request) {
	if !s.ingestTokensOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	ingesttoken.AnnotateSourceUpdate(r.Context(), source)
	var req patchSourceRequest
	if !decodeCapped(w, r, maxIngestTokenBody, &req) {
		return
	}
	if req.RequireToken == nil {
		writeError(w, http.StatusBadRequest, "bad_request", "require_token is required", nil)
		return
	}
	was, v, err := s.ingestTokens.SetRequire(r.Context(), actorID(r), source, *req.RequireToken)
	if err != nil {
		writeIngestTokenError(w, err)
		return
	}
	ingesttoken.RecordSourceUpdate(r.Context(), source, was, *req.RequireToken)
	writeJSON(w, http.StatusOK, s.sourceWithExtract(v))
}

type ingestTokenLabelRequest struct {
	Label string `json:"label"`
}

func (s *Server) handleCreateIngestToken(w http.ResponseWriter, r *http.Request) {
	if !s.ingestTokensOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	ingesttoken.AnnotateCreate(r.Context(), source)
	var req ingestTokenLabelRequest
	if !decodeCapped(w, r, maxIngestTokenBody, &req) {
		return
	}
	c, err := s.ingestTokens.Create(r.Context(), actorID(r), source, req.Label)
	if err != nil {
		writeIngestTokenError(w, err)
		return
	}
	ingesttoken.RecordCreate(r.Context(), c)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, createdIngestTokenDTO{ingestTokenDTO: toIngestTokenDTO(c.Token), Token: c.Secret})
}

func (s *Server) handleRenameIngestToken(w http.ResponseWriter, r *http.Request) {
	if !s.ingestTokensOn(w) {
		return
	}
	source, id := chi.URLParam(r, "source"), chi.URLParam(r, "id")
	ingesttoken.AnnotateToken(r.Context(), "ingest_token.update", source, id)
	var req ingestTokenLabelRequest
	if !decodeCapped(w, r, maxIngestTokenBody, &req) {
		return
	}
	before, after, err := s.ingestTokens.Rename(r.Context(), source, id, req.Label)
	if err != nil {
		writeIngestTokenError(w, err)
		return
	}
	ingesttoken.RecordRename(r.Context(), before, after)
	writeJSON(w, http.StatusOK, toIngestTokenDTO(after))
}

func (s *Server) handleRevokeIngestToken(w http.ResponseWriter, r *http.Request) {
	s.ingestTokenAction(w, r, "ingest_token.revoke", func(source, id string) (ingesttoken.TokenView, error) {
		return s.ingestTokens.Revoke(r.Context(), actorID(r), source, id)
	}, http.StatusOK)
}

func (s *Server) handleRestoreIngestToken(w http.ResponseWriter, r *http.Request) {
	s.ingestTokenAction(w, r, "ingest_token.restore", func(source, id string) (ingesttoken.TokenView, error) {
		return s.ingestTokens.Restore(r.Context(), source, id)
	}, http.StatusOK)
}

func (s *Server) handleDeleteIngestToken(w http.ResponseWriter, r *http.Request) {
	s.ingestTokenAction(w, r, "ingest_token.delete", func(source, id string) (ingesttoken.TokenView, error) {
		return s.ingestTokens.Delete(r.Context(), source, id)
	}, http.StatusNoContent)
}

// ingestTokenAction runs a body-less token write and records it.
func (s *Server) ingestTokenAction(w http.ResponseWriter, r *http.Request, action string,
	do func(source, id string) (ingesttoken.TokenView, error), status int) {
	if !s.ingestTokensOn(w) {
		return
	}
	source, id := chi.URLParam(r, "source"), chi.URLParam(r, "id")
	ingesttoken.AnnotateToken(r.Context(), action, source, id)
	t, err := do(source, id)
	if err != nil {
		writeIngestTokenError(w, err)
		return
	}
	ingesttoken.RecordAction(r.Context(), action, t)
	if status == http.StatusNoContent {
		w.WriteHeader(status)
		return
	}
	writeJSON(w, status, toIngestTokenDTO(t))
}

package api

import (
	"net/http"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/auth"
	"github.com/go-chi/chi/v5"
)

// #157: the signed-in user's own account and API tokens (PRD §13.30).
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/account", s.handleGetAccount)
		r.Post("/api/account/password", s.handleAccountPassword)
		r.Get("/api/account/tokens", s.handleListAccountTokens)
		r.Post("/api/account/tokens", s.handleCreateAccountToken)
		r.Delete("/api/account/tokens/{id}", s.handleRevokeAccountToken)
	})
}

// principal returns the signed-in principal, answering 401 when there
// is none (only reachable in tests that skip the middleware).
func principal(w http.ResponseWriter, r *http.Request) (*auth.Principal, bool) {
	p := auth.FromContext(r.Context())
	if p == nil || p.Anonymous {
		writeError(w, http.StatusUnauthorized, "unauthorized", "sign in or send an API token", nil)
		return nil, false
	}
	return p, true
}

func (s *Server) handleGetAccount(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	p, ok := principal(w, r)
	if !ok {
		return
	}
	dto, err := s.loadUserDTO(r.Context(), p.User.ID)
	if err != nil {
		writeAuthError(w, err)
		return
	}
	if p.GroupAdmin {
		dto.Role = "admin"
	}
	writeJSON(w, http.StatusOK, dto)
}

type accountPasswordRequest struct {
	CurrentPassword string `json:"current_password"`
	NewPassword     string `json:"new_password"`
}

func (s *Server) handleAccountPassword(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	p, ok := principal(w, r)
	if !ok {
		return
	}
	audit.Annotate(r.Context(), "auth.password_change", audit.Target{Type: "user", ID: p.User.ID, Name: p.User.Username}, nil)
	switch p.Method {
	case audit.MethodProxy:
		writeError(w, http.StatusNotFound, "not_found", "proxy users have no Logpond password", nil)
		return
	case audit.MethodToken:
		writeError(w, http.StatusForbidden, "session_required", "changing your password needs a browser sign-in, not an API token", nil)
		return
	}
	var req accountPasswordRequest
	if !decodeCapped(w, r, auth.MaxFormBody, &req) {
		return
	}
	if err := s.access.ChangeOwnPassword(w, r, p, req.CurrentPassword, req.NewPassword); err != nil {
		writeAuthError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListAccountTokens(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	p, ok := principal(w, r)
	if !ok {
		return
	}
	s.listTokens(w, r, p.User.ID)
}

func (s *Server) handleCreateAccountToken(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	p, ok := principal(w, r)
	if !ok {
		return
	}
	s.createToken(w, r, p.User)
}

func (s *Server) handleRevokeAccountToken(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	p, ok := principal(w, r)
	if !ok {
		return
	}
	ok, err := s.access.RevokeToken(r.Context(), p.User.ID, chi.URLParam(r, "id"))
	if err != nil {
		writeAuthError(w, err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", "token not found", nil)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/go-chi/chi/v5"
)

// #157: user and token management for admins (PRD §13.30).
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/admin/users", s.handleListUsers)
		r.Post("/api/admin/users", s.handleCreateUser)
		r.Get("/api/admin/users/{id}", s.handleGetUser)
		r.Patch("/api/admin/users/{id}", s.handlePatchUser)
		r.Delete("/api/admin/users/{id}", s.handleDeleteUser)
		r.Post("/api/admin/users/{id}/password", s.handleResetPassword)
		r.Get("/api/admin/users/{id}/tokens", s.handleListUserTokens)
		r.Post("/api/admin/users/{id}/tokens", s.handleCreateUserToken)
		r.Delete("/api/admin/users/{id}/tokens/{token_id}", s.handleRevokeUserToken)
	})
}

// userBodyCap bounds JSON bodies on the user and account routes; the
// password change is capped lower (auth.MaxFormBody).
const userBodyCap = 16 << 10

// UserDTO is the API's user object.
type UserDTO struct {
	ID               string      `json:"id"`
	Username         string      `json:"username"`
	Kind             string      `json:"kind"`
	Source           string      `json:"source"`
	Role             string      `json:"role"`
	Status           string      `json:"status"`
	ProxyGroupAdmin  bool        `json:"proxy_group_admin"`
	CreatedAt        string      `json:"created_at"`
	CreatedBy        *creatorDTO `json:"created_by"`
	CreatedVia       string      `json:"created_via"`
	LastSeenAt       *string     `json:"last_seen_at"`
	TokenCount       int         `json:"token_count"`
	TokensLastUsedAt *string     `json:"tokens_last_used_at"`
}

// TokenDTO is the API's token object; the secret is only in the create
// response.
type TokenDTO struct {
	ID         string      `json:"id"`
	Name       string      `json:"name"`
	Prefix     string      `json:"prefix"`
	ReadOnly   bool        `json:"read_only"`
	CreatedAt  string      `json:"created_at"`
	CreatedBy  *creatorDTO `json:"created_by"`
	LastUsedAt *string     `json:"last_used_at"`
	Token      string      `json:"token,omitempty"`
}

func rfc3339(t time.Time) string { return t.UTC().Format(time.RFC3339) }

func optTime(valid bool, t time.Time) *string {
	if !valid {
		return nil
	}
	s := rfc3339(t)
	return &s
}

// UserStatus is active, must_change_password or disabled.
func UserStatus(u catalog.User) string {
	switch {
	case u.Disabled:
		return "disabled"
	case u.MustChangePassword:
		return "must_change_password"
	}
	return "active"
}

func userDTO(u catalog.User, creator creatorResolver) UserDTO {
	return UserDTO{
		ID: u.ID, Username: u.Username, Kind: u.Kind, Source: u.Source, Role: u.Role, Status: UserStatus(u),
		ProxyGroupAdmin: u.ProxyGroupAdmin, CreatedAt: rfc3339(u.CreatedAt), CreatedBy: creator(u.CreatedBy),
		CreatedVia: u.CreatedVia, LastSeenAt: optTime(u.LastSeenAt.Valid, u.LastSeenAt.Time),
		TokenCount: u.TokenCount, TokensLastUsedAt: optTime(u.TokensLastUsedAt.Valid, u.TokensLastUsedAt.Time),
	}
}

func tokenDTO(t catalog.APIToken, creator creatorResolver) TokenDTO {
	return TokenDTO{ID: t.ID, Name: t.Name, Prefix: t.Prefix, ReadOnly: t.ReadOnly, CreatedAt: rfc3339(t.CreatedAt),
		CreatedBy: creator(t.CreatedBy), LastUsedAt: optTime(t.LastUsedAt.Valid, t.LastUsedAt.Time)}
}

// authOn answers 404 auth_disabled when sign-in is off, so nobody can
// pre-create accounts on an open instance. It also marks the response
// no-store.
func (s *Server) authOn(w http.ResponseWriter) bool {
	w.Header().Set("Cache-Control", "no-store")
	if !s.access.Enabled() {
		writeError(w, http.StatusNotFound, "auth_disabled", "sign-in is off; set auth.enabled to manage users and tokens", nil)
		return false
	}
	return true
}

// decodeCapped reads a JSON body of at most limit bytes into v.
func decodeCapped(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	defer r.Body.Close()
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit)).Decode(v)
	if err == nil {
		return true
	}
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", fmt.Sprintf("body exceeds %d bytes", limit), nil)
		return false
	}
	writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
	return false
}

// writeAuthError maps auth and catalog errors to responses.
func writeAuthError(w http.ResponseWriter, err error) {
	var pe auth.PasswordError
	var rl auth.RateLimitedError
	switch {
	case errors.As(err, &pe):
		writeError(w, http.StatusBadRequest, "bad_request", pe.Msg, map[string]any{"field": "password"})
	case errors.As(err, &rl):
		w.Header().Set("Retry-After", fmt.Sprint(int(rl.Wait.Seconds())+1))
		writeError(w, http.StatusTooManyRequests, "rate_limited", fmt.Sprintf("too many attempts; try again in %d minutes", rl.Minutes()), nil)
	case errors.Is(err, catalog.ErrUserNotFound):
		writeError(w, http.StatusNotFound, "not_found", "user not found", nil)
	case errors.Is(err, catalog.ErrUserConflict):
		writeError(w, http.StatusConflict, "user_conflict", "a user with that name already exists", map[string]any{"field": "username"})
	case errors.Is(err, catalog.ErrTokenConflict):
		writeError(w, http.StatusConflict, "token_conflict", "a token with that name already exists", map[string]any{"field": "name"})
	case errors.Is(err, catalog.ErrTokenLimit):
		writeError(w, http.StatusConflict, "token_limit", fmt.Sprintf("a user can have at most %d tokens", catalog.MaxTokensPerUser), nil)
	case errors.Is(err, catalog.ErrLastAdmin):
		writeError(w, http.StatusConflict, "last_admin", "this would leave no enabled admin", nil)
	case errors.Is(err, auth.ErrSelf):
		writeError(w, http.StatusForbidden, "forbidden", err.Error(), nil)
	case errors.Is(err, auth.ErrWrongCurrentPassword):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), map[string]any{"field": "current_password"})
	case errors.Is(err, auth.ErrNotBuiltin), errors.Is(err, auth.ErrConfirmMismatch), errors.Is(err, auth.ErrInvalidUsername),
		errors.Is(err, auth.ErrInvalidRole), errors.Is(err, auth.ErrInvalidKind), errors.Is(err, auth.ErrInvalidTokenName):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
	default:
		slog.Error("auth: request failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal error", nil)
	}
}

func (s *Server) loadUserDTO(ctx context.Context, id string) (UserDTO, error) {
	list, err := s.catalog.ListUsers(ctx)
	if err != nil {
		return UserDTO{}, err
	}
	for _, u := range list {
		if u.ID == id {
			return userDTO(u, s.creators(ctx, []string{u.CreatedBy})), nil
		}
	}
	return UserDTO{}, catalog.ErrUserNotFound
}

func (s *Server) handleListUsers(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	list, err := s.catalog.ListUsers(r.Context())
	if err != nil {
		writeAuthError(w, err)
		return
	}
	ids := make([]string, 0, len(list))
	for _, u := range list {
		ids = append(ids, u.CreatedBy)
	}
	creator := s.creators(r.Context(), ids)
	out := struct {
		Users []UserDTO `json:"users"`
	}{Users: make([]UserDTO, 0, len(list))}
	for _, u := range list {
		out.Users = append(out.Users, userDTO(u, creator))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleGetUser(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	u, err := s.loadUserDTO(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writeAuthError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, u)
}

type createUserRequest struct {
	Username string `json:"username"`
	Kind     string `json:"kind"`
	Role     string `json:"role"`
	Password string `json:"password"`
}

func (s *Server) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	var req createUserRequest
	if !decodeCapped(w, r, userBodyCap, &req) {
		return
	}
	if req.Kind == "" {
		req.Kind = catalog.UserKindPerson
	}
	if req.Role == "" {
		req.Role = catalog.RoleViewer
	}
	u, err := s.access.CreateUser(r.Context(), auth.FromContext(r.Context()), auth.NewUser{
		Username: req.Username, Kind: req.Kind, Role: req.Role, Password: req.Password})
	if err != nil {
		writeAuthError(w, err)
		return
	}
	dto, err := s.loadUserDTO(r.Context(), u.ID)
	if err != nil {
		writeAuthError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, dto)
}

type patchUserRequest struct {
	Role     *string `json:"role"`
	Disabled *bool   `json:"disabled"`
}

func (s *Server) handlePatchUser(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	var req patchUserRequest
	if !decodeCapped(w, r, userBodyCap, &req) {
		return
	}
	id := chi.URLParam(r, "id")
	if _, err := s.access.UpdateUser(r.Context(), auth.FromContext(r.Context()), id, req.Role, req.Disabled); err != nil {
		writeAuthError(w, err)
		return
	}
	dto, err := s.loadUserDTO(r.Context(), id)
	if err != nil {
		writeAuthError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, dto)
}

type resetPasswordRequest struct {
	Password string `json:"password"`
}

func (s *Server) handleResetPassword(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	var req resetPasswordRequest
	if !decodeCapped(w, r, userBodyCap, &req) {
		return
	}
	if err := s.access.ResetPassword(r.Context(), auth.FromContext(r.Context()), chi.URLParam(r, "id"), req.Password); err != nil {
		writeAuthError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type deleteUserRequest struct {
	ConfirmUsername string `json:"confirm_username"`
}

func (s *Server) handleDeleteUser(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	var req deleteUserRequest
	if !decodeCapped(w, r, userBodyCap, &req) {
		return
	}
	if err := s.access.DeleteUser(r.Context(), auth.FromContext(r.Context()), chi.URLParam(r, "id"), req.ConfirmUsername); err != nil {
		writeAuthError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) listTokens(w http.ResponseWriter, r *http.Request, userID string) {
	list, err := s.catalog.ListAPITokens(r.Context(), userID)
	if err != nil {
		writeAuthError(w, err)
		return
	}
	ids := make([]string, 0, len(list))
	for _, t := range list {
		ids = append(ids, t.CreatedBy)
	}
	creator := s.creators(r.Context(), ids)
	out := struct {
		Tokens []TokenDTO `json:"tokens"`
	}{Tokens: make([]TokenDTO, 0, len(list))}
	for _, t := range list {
		out.Tokens = append(out.Tokens, tokenDTO(t, creator))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleListUserTokens(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	id := chi.URLParam(r, "id")
	if _, err := s.catalog.GetUser(r.Context(), id); err != nil {
		writeAuthError(w, err)
		return
	}
	s.listTokens(w, r, id)
}

type createTokenRequest struct {
	Name     string `json:"name"`
	ReadOnly bool   `json:"read_only"`
}

func (s *Server) createToken(w http.ResponseWriter, r *http.Request, owner catalog.User) {
	var req createTokenRequest
	if !decodeCapped(w, r, userBodyCap, &req) {
		return
	}
	p := auth.FromContext(r.Context())
	tok, t, err := s.access.CreateToken(r.Context(), p, owner, req.Name, req.ReadOnly)
	if err != nil {
		writeAuthError(w, err)
		return
	}
	dto := tokenDTO(t, s.creators(r.Context(), []string{t.CreatedBy}))
	dto.Token = tok
	writeJSON(w, http.StatusCreated, dto)
}

func (s *Server) handleCreateUserToken(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	u, err := s.catalog.GetUser(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		writeAuthError(w, err)
		return
	}
	if u.Kind != catalog.UserKindService {
		writeError(w, http.StatusBadRequest, "bad_request", "admins create tokens for service accounts only; people create their own on /account", nil)
		return
	}
	s.createToken(w, r, u)
}

func (s *Server) handleRevokeUserToken(w http.ResponseWriter, r *http.Request) {
	if !s.authOn(w) {
		return
	}
	ok, err := s.access.RevokeToken(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "token_id"))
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

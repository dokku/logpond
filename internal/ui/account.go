package ui

import (
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/go-chi/chi/v5"
)

// #157: the signed-in user's password and API tokens.
func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/account", s.handleAccountPage)
		r.Get("/account/password", s.handlePasswordPage)
		r.Post("/account/password", s.handlePasswordSubmit)
		r.Get("/ui/account/tokens", s.handleAccountTokens)
		r.Post("/ui/account/tokens", s.handleAccountTokenCreate)
		r.Delete("/ui/account/tokens/{id}", s.handleAccountTokenRevoke)
	})
}

// passwordPage is the forced or voluntary password change.
type passwordPage struct {
	Name string
	// Forced is the first sign-in after an admin set the password: no
	// current password, no Cancel.
	Forced bool
	Next   string
	Error  string
}

// signedIn returns the principal of a signed-in user, or nil.
func signedIn(r *http.Request) *auth.Principal {
	p := auth.FromContext(r.Context())
	if p == nil || p.Anonymous {
		return nil
	}
	return p
}

// passwordPrincipal checks the password page is usable: sign-in on, a
// built-in user, a browser session. It answers the request when not.
func (s *Server) passwordPrincipal(w http.ResponseWriter, r *http.Request) *auth.Principal {
	if !s.auth.Enabled() {
		s.renderAuthOff(w, r, "Change password")
		return nil
	}
	p := signedIn(r)
	if p == nil || p.User.Source != catalog.UserSourceBuiltin || p.Method != audit.MethodSession {
		noStore(w)
		http.NotFound(w, r)
		return nil
	}
	return p
}

func (s *Server) renderPassword(w http.ResponseWriter, r *http.Request, page passwordPage, status int) {
	noStore(w)
	title := "Change password"
	if page.Forced {
		title = "Choose a new password"
	}
	data := s.newPageData(r, title, "password")
	data.Page = page
	s.renderHTML(w, "password.html", data, status)
}

func (s *Server) handlePasswordPage(w http.ResponseWriter, r *http.Request) {
	p := s.passwordPrincipal(w, r)
	if p == nil {
		return
	}
	s.renderPassword(w, r, passwordPage{Name: p.User.Username, Forced: p.User.MustChangePassword}, http.StatusOK)
}

func (s *Server) handlePasswordSubmit(w http.ResponseWriter, r *http.Request) {
	p := s.passwordPrincipal(w, r)
	if p == nil {
		return
	}
	audit.Annotate(r.Context(), "auth.password_change", audit.Target{Type: "user", ID: p.User.ID, Name: p.User.Username}, nil)
	page := passwordPage{Name: p.User.Username, Forced: p.User.MustChangePassword}
	r.Body = http.MaxBytesReader(w, r.Body, auth.MaxFormBody)
	if err := r.ParseForm(); err != nil {
		page.Error = "The form was too large."
		s.renderPassword(w, r, page, http.StatusRequestEntityTooLarge)
		return
	}
	next := r.PostFormValue("new_password")
	if next != r.PostFormValue("confirm_password") {
		page.Error = "The two new passwords don't match."
		s.renderPassword(w, r, page, http.StatusBadRequest)
		return
	}
	err := s.auth.ChangeOwnPassword(w, r, p, r.PostFormValue("current_password"), next)
	if err != nil {
		var pe auth.PasswordError
		var rl auth.RateLimitedError
		status := http.StatusBadRequest
		switch {
		case errors.As(err, &pe):
			page.Error = pe.Msg
		case errors.As(err, &rl):
			page.Error = rateLimitMessage(rl)
			status = http.StatusTooManyRequests
		case errors.Is(err, auth.ErrWrongCurrentPassword):
			page.Error = "Your current password is not right."
		default:
			s.logger.Error("ui: change password", "err", err)
			page.Error = "Something went wrong. Try again."
			status = http.StatusInternalServerError
		}
		s.renderPassword(w, r, page, status)
		return
	}
	if page.Forced {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	http.Redirect(w, r, "/account?changed=1", http.StatusSeeOther)
}

// tokenRow is one API token in a table.
type tokenRow struct {
	ID       string
	Name     string
	Prefix   string
	ReadOnly bool
	// Access is "read-only" or the owner's role.
	Access    string
	CreatedAt time.Time
	LastUsed  *time.Time
}

// tokensCard is the API tokens card on /account and a service
// account's detail.
type tokensCard struct {
	// Base is the fragment URL the forms post to:
	// /ui/account/tokens or /ui/admin/users/<id>/tokens.
	Base   string
	Target string // the element the forms swap
	Tokens []tokenRow
	// New is the token just created, shown once.
	New     string
	NewName string
	Error   string
	// CanCreate is false for a person's tokens on the Users tab and for
	// a request made with a token.
	CanCreate bool
	Limit     int
}

// accountPage is the body of /account.
type accountPage struct {
	Name              string
	RoleLabel         string
	SourceLabel       string
	CanChangePassword bool
	Changed           bool
	Tokens            tokensCard
}

func (s *Server) buildTokenRows(r *http.Request, u catalog.User) ([]tokenRow, error) {
	list, err := s.catalog.ListAPITokens(r.Context(), u.ID)
	if err != nil {
		return nil, err
	}
	rows := make([]tokenRow, 0, len(list))
	for _, t := range list {
		row := tokenRow{ID: t.ID, Name: t.Name, Prefix: t.Prefix, ReadOnly: t.ReadOnly, CreatedAt: t.CreatedAt, Access: u.Role}
		if t.ReadOnly {
			row.Access = "read-only"
		}
		if t.LastUsedAt.Valid {
			lu := t.LastUsedAt.Time
			row.LastUsed = &lu
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (s *Server) accountTokensCard(r *http.Request, p *auth.Principal) tokensCard {
	card := tokensCard{Base: "/ui/account/tokens", Target: "#account-tokens", CanCreate: p.Browser(), Limit: catalog.MaxTokensPerUser}
	rows, err := s.buildTokenRows(r, p.User)
	if err != nil {
		card.Error = s.internalError("listing tokens", err)
	}
	card.Tokens = rows
	return card
}

// accountPrincipal answers the request unless sign-in is on and a user
// is signed in.
func (s *Server) accountPrincipal(w http.ResponseWriter, r *http.Request, title string) *auth.Principal {
	noStore(w)
	if !s.auth.Enabled() {
		s.renderAuthOff(w, r, title)
		return nil
	}
	p := signedIn(r)
	if p == nil {
		http.NotFound(w, r)
	}
	return p
}

func (s *Server) handleAccountPage(w http.ResponseWriter, r *http.Request) {
	p := s.accountPrincipal(w, r, "Account")
	if p == nil {
		return
	}
	data := s.newPageData(r, "Account", "account")
	data.Page = accountPage{
		Name: p.User.Username, RoleLabel: data.Auth.RoleLabel, SourceLabel: data.Auth.SourceLabel,
		CanChangePassword: data.Auth.CanChangePassword, Changed: r.URL.Query().Get("changed") == "1",
		Tokens: s.accountTokensCard(r, p),
	}
	s.renderHTML(w, "account.html", data, http.StatusOK)
}

func (s *Server) handleAccountTokens(w http.ResponseWriter, r *http.Request) {
	p := s.accountPrincipal(w, r, "Account")
	if p == nil {
		return
	}
	s.renderHTML(w, "fragments/tokens_card.html", s.accountTokensCard(r, p), http.StatusOK)
}

// formError answers an htmx form with a 4xx and a plain message, which
// 157-auth.js shows in the form's [data-auth-error] box.
func formError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(msg))
}

// authErrorMessage maps the auth and catalog errors of a form to a
// status and a sentence.
func authErrorMessage(err error) (int, string) {
	var pe auth.PasswordError
	switch {
	case errors.As(err, &pe):
		return http.StatusBadRequest, pe.Msg
	case errors.Is(err, catalog.ErrUserConflict):
		return http.StatusConflict, "A user with that name already exists."
	case errors.Is(err, catalog.ErrTokenConflict):
		return http.StatusConflict, "A token with that name already exists."
	case errors.Is(err, catalog.ErrTokenLimit):
		return http.StatusConflict, "A user can have at most 50 tokens. Revoke one first."
	case errors.Is(err, catalog.ErrLastAdmin):
		return http.StatusConflict, "This would leave no enabled admin."
	case errors.Is(err, catalog.ErrUserNotFound):
		return http.StatusNotFound, "That user no longer exists."
	case errors.Is(err, auth.ErrSelf):
		return http.StatusForbidden, "You can't change your own role, or disable or delete yourself."
	case errors.Is(err, auth.ErrNotBuiltin), errors.Is(err, auth.ErrConfirmMismatch), errors.Is(err, auth.ErrInvalidUsername),
		errors.Is(err, auth.ErrInvalidRole), errors.Is(err, auth.ErrInvalidKind), errors.Is(err, auth.ErrInvalidTokenName):
		msg := err.Error()
		return http.StatusBadRequest, strings.ToUpper(msg[:1]) + msg[1:] + "."
	}
	slog.Error("auth: request failed", "err", err)
	return http.StatusInternalServerError, "Something went wrong. Try again."
}

// parseSmallForm reads a form body capped at 16KB.
func parseSmallForm(w http.ResponseWriter, r *http.Request) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if err := r.ParseForm(); err != nil {
		formError(w, http.StatusRequestEntityTooLarge, "The form was too large.")
		return false
	}
	return true
}

func (s *Server) handleAccountTokenCreate(w http.ResponseWriter, r *http.Request) {
	p := s.accountPrincipal(w, r, "Account")
	if p == nil || !parseSmallForm(w, r) {
		return
	}
	secret, t, err := s.auth.CreateToken(r.Context(), p, p.User, r.PostFormValue("name"), r.PostFormValue("read_only") != "")
	if err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	card := s.accountTokensCard(r, p)
	card.New, card.NewName = secret, t.Name
	s.renderHTML(w, "fragments/tokens_card.html", card, http.StatusOK)
}

func (s *Server) handleAccountTokenRevoke(w http.ResponseWriter, r *http.Request) {
	p := s.accountPrincipal(w, r, "Account")
	if p == nil {
		return
	}
	if _, err := s.auth.RevokeToken(r.Context(), p.User.ID, chi.URLParam(r, "id")); err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	s.renderHTML(w, "fragments/tokens_card.html", s.accountTokensCard(r, p), http.StatusOK)
}

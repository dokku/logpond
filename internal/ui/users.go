package ui

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/go-chi/chi/v5"
)

// #157: the Admin Users tab (design Users B: a list and a detail).
// Every write answers with the whole pane, so the list and the detail
// stay in step.
func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/admin/users", s.adminTabHandler(adminTabUsers))
		r.Get("/ui/admin/users", s.handleUsersPane)
		r.Get("/ui/admin/users/{id}", s.handleUsersPane)
		r.Post("/ui/admin/users", s.handleUserCreate)
		r.Patch("/ui/admin/users/{id}", s.handleUserPatch)
		r.Post("/ui/admin/users/{id}/password", s.handleUserReset)
		r.Delete("/ui/admin/users/{id}", s.handleUserDelete)
		r.Post("/ui/admin/users/{id}/tokens", s.handleUserTokenCreate)
		r.Delete("/ui/admin/users/{id}/tokens/{token_id}", s.handleUserTokenRevoke)
	})
}

// userRow is one entry in the Users list.
type userRow struct {
	ID         string
	Username   string
	Role       string
	Service    bool
	Disabled   bool
	MustChange bool
	You        bool
	Selected   bool
}

// userDetail is the right-hand detail of the selected user.
type userDetail struct {
	ID         string
	Username   string
	KindLabel  string // Built-in user, Proxy user, Service account
	Service    bool
	Builtin    bool // a built-in person: has a password
	Role       string
	Status     string // active, must_change_password, disabled
	Disabled   bool
	GroupAdmin bool
	LastSeen   *time.Time
	CreatedAt  time.Time
	CreatedBy  string // "", a name, or "deleted user"
	CreatedVia string
	TokenCount int
	TokensUsed *time.Time
	Owns       string // "4 saved queries, 1 alert, 2 facet sets"
	You        bool
	// CanDelete is false for yourself and the last enabled admin.
	CanDelete bool
	Tokens    tokensCard
}

// usersPane is the Users tab body.
type usersPane struct {
	Enabled  bool
	DocsURL  string
	People   []userRow
	Services []userRow
	Selected *userDetail
	// Notice is a one-line success message ("Password reset").
	Notice string
	Error  string
}

func (s *Server) buildUsersPane(r *http.Request, selected string) usersPane {
	pane := usersPane{Enabled: s.auth.Enabled(), DocsURL: authDocsURL}
	if !pane.Enabled || s.catalog == nil {
		return pane
	}
	ctx := r.Context()
	me := ""
	if p := signedIn(r); p != nil {
		me = p.User.ID
	}
	list, err := s.catalog.ListUsers(ctx)
	if err != nil {
		pane.Error = s.internalError("listing users", err)
		return pane
	}
	admins, _ := s.catalog.CountEnabledAdmins(ctx)
	var sel *catalog.User
	for i, u := range list {
		row := userRow{ID: u.ID, Username: u.Username, Role: u.Role, Service: u.Kind == catalog.UserKindService,
			Disabled: u.Disabled, MustChange: u.MustChangePassword, You: u.ID == me, Selected: u.ID == selected}
		if row.Selected {
			sel = &list[i]
		}
		if row.Service {
			pane.Services = append(pane.Services, row)
		} else {
			pane.People = append(pane.People, row)
		}
	}
	if sel == nil {
		return pane
	}
	u := *sel
	d := &userDetail{ID: u.ID, Username: u.Username, Service: u.Kind == catalog.UserKindService,
		Builtin: u.Kind == catalog.UserKindPerson && u.Source == catalog.UserSourceBuiltin, Role: u.Role,
		Status: statusOf(u), Disabled: u.Disabled, GroupAdmin: u.ProxyGroupAdmin, CreatedAt: u.CreatedAt,
		CreatedVia: u.CreatedVia, TokenCount: u.TokenCount, You: u.ID == me}
	switch {
	case d.Service:
		d.KindLabel = "Service account"
	case u.Source == catalog.UserSourceProxy:
		d.KindLabel = "Proxy user"
	default:
		d.KindLabel = "Built-in user"
	}
	if u.LastSeenAt.Valid {
		t := u.LastSeenAt.Time
		d.LastSeen = &t
	}
	if u.TokensLastUsedAt.Valid {
		t := u.TokensLastUsedAt.Time
		d.TokensUsed = &t
	}
	if u.CreatedBy != "" {
		names, _ := s.catalog.UsernamesByID(ctx, []string{u.CreatedBy})
		if n, ok := names[u.CreatedBy]; ok {
			d.CreatedBy = n
		} else {
			d.CreatedBy = "deleted user"
		}
	}
	lastAdmin := u.Role == catalog.RoleAdmin && !u.Disabled && admins <= 1
	d.CanDelete = !d.You && !lastAdmin
	if counts, err := s.catalog.CountCreatedBy(ctx, u.ID); err == nil {
		d.Owns = ownsLine(counts)
	}
	rows, err := s.buildTokenRows(r, u)
	if err != nil {
		pane.Error = s.internalError("listing tokens", err)
	}
	p := signedIn(r)
	d.Tokens = tokensCard{Base: "/ui/admin/users/" + u.ID + "/tokens", Target: "#users-pane", Tokens: rows,
		CanCreate: d.Service && p != nil && p.Browser(), Limit: catalog.MaxTokensPerUser}
	pane.Selected = d
	return pane
}

func statusOf(u catalog.User) string {
	switch {
	case u.Disabled:
		return "disabled"
	case u.MustChangePassword:
		return "must_change_password"
	}
	return "active"
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return strconv.Itoa(n) + " " + many
}

// ownsLine is the "Owns" line: what the user created.
func ownsLine(c catalog.CreatedCounts) string {
	var parts []string
	if c.SavedQueries > 0 {
		parts = append(parts, plural(c.SavedQueries, "saved query", "saved queries"))
	}
	if c.Alerts > 0 {
		parts = append(parts, plural(c.Alerts, "alert", "alerts"))
	}
	if c.FacetSets > 0 {
		parts = append(parts, plural(c.FacetSets, "facet set", "facet sets"))
	}
	if len(parts) == 0 {
		return "nothing yet"
	}
	return strings.Join(parts, ", ")
}

// renderUsersPane answers with the pane, and points the browser's URL
// at the selection.
func (s *Server) renderUsersPane(w http.ResponseWriter, r *http.Request, pane usersPane) {
	noStore(w)
	u := "/admin/users"
	if pane.Selected != nil {
		u += "?user=" + url.QueryEscape(pane.Selected.ID)
	}
	w.Header().Set("HX-Replace-Url", u)
	s.renderHTML(w, "fragments/users_pane.html", pane, http.StatusOK)
}

func (s *Server) handleUsersPane(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if id == "" {
		id = r.URL.Query().Get("user")
	}
	s.renderUsersPane(w, r, s.buildUsersPane(r, id))
}

// usersAuthOn answers a write with 404 when sign-in is off.
func (s *Server) usersAuthOn(w http.ResponseWriter) bool {
	noStore(w)
	if !s.auth.Enabled() {
		formError(w, http.StatusNotFound, "Sign-in is off.")
		return false
	}
	return true
}

func (s *Server) handleUserCreate(w http.ResponseWriter, r *http.Request) {
	if !s.usersAuthOn(w) || !parseSmallForm(w, r) {
		return
	}
	kind := r.PostFormValue("kind")
	if kind == "" {
		kind = catalog.UserKindPerson
	}
	u, err := s.auth.CreateUser(r.Context(), auth.FromContext(r.Context()), auth.NewUser{
		Username: strings.TrimSpace(r.PostFormValue("username")), Kind: kind,
		Role: r.PostFormValue("role"), Password: r.PostFormValue("password")})
	if err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	pane := s.buildUsersPane(r, u.ID)
	if kind == catalog.UserKindPerson {
		pane.Notice = "Added " + u.Username + ". They must change the password at first sign-in."
	} else {
		pane.Notice = "Added " + u.Username + ". Create a token for it below."
	}
	s.renderUsersPane(w, r, pane)
}

func (s *Server) handleUserPatch(w http.ResponseWriter, r *http.Request) {
	if !s.usersAuthOn(w) || !parseSmallForm(w, r) {
		return
	}
	id := chi.URLParam(r, "id")
	var role *string
	var disabled *bool
	if v := r.PostFormValue("role"); v != "" {
		role = &v
	}
	if v := r.PostFormValue("disabled"); v != "" {
		b := v == "true"
		disabled = &b
	}
	if _, err := s.auth.UpdateUser(r.Context(), auth.FromContext(r.Context()), id, role, disabled); err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	s.renderUsersPane(w, r, s.buildUsersPane(r, id))
}

func (s *Server) handleUserReset(w http.ResponseWriter, r *http.Request) {
	if !s.usersAuthOn(w) || !parseSmallForm(w, r) {
		return
	}
	id := chi.URLParam(r, "id")
	if err := s.auth.ResetPassword(r.Context(), auth.FromContext(r.Context()), id, r.PostFormValue("password")); err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	pane := s.buildUsersPane(r, id)
	pane.Notice = "Password reset. They are signed out and must change it at next sign-in."
	s.renderUsersPane(w, r, pane)
}

func (s *Server) handleUserDelete(w http.ResponseWriter, r *http.Request) {
	if !s.usersAuthOn(w) || !parseSmallForm(w, r) {
		return
	}
	id := chi.URLParam(r, "id")
	confirm := r.PostFormValue("confirm_username")
	if confirm == "" {
		confirm = r.URL.Query().Get("confirm_username")
	}
	if err := s.auth.DeleteUser(r.Context(), auth.FromContext(r.Context()), id, confirm); err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	pane := s.buildUsersPane(r, "")
	pane.Notice = "Deleted " + confirm + "."
	s.renderUsersPane(w, r, pane)
}

func (s *Server) handleUserTokenCreate(w http.ResponseWriter, r *http.Request) {
	if !s.usersAuthOn(w) || !parseSmallForm(w, r) {
		return
	}
	id := chi.URLParam(r, "id")
	u, err := s.catalog.GetUser(r.Context(), id)
	if err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	if u.Kind != catalog.UserKindService {
		formError(w, http.StatusBadRequest, "Admins create tokens for service accounts only.")
		return
	}
	secret, t, err := s.auth.CreateToken(r.Context(), auth.FromContext(r.Context()), u, r.PostFormValue("name"), r.PostFormValue("read_only") != "")
	if err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	pane := s.buildUsersPane(r, id)
	if pane.Selected != nil {
		pane.Selected.Tokens.New, pane.Selected.Tokens.NewName = secret, t.Name
	}
	s.renderUsersPane(w, r, pane)
}

func (s *Server) handleUserTokenRevoke(w http.ResponseWriter, r *http.Request) {
	if !s.usersAuthOn(w) {
		return
	}
	id := chi.URLParam(r, "id")
	if _, err := s.auth.RevokeToken(r.Context(), id, chi.URLParam(r, "token_id")); err != nil {
		status, msg := authErrorMessage(err)
		formError(w, status, msg)
		return
	}
	s.renderUsersPane(w, r, s.buildUsersPane(r, id))
}

package ui

import (
	"errors"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/audit"

	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
)

// #157: sign-in pages, the banner, the user menu and the page data
// every full page shares.
func init() {
	registerIcons(map[string]template.HTML{
		"bell": lucide(`<path d="M10.268 21a2 2 0 0 0 3.464 0"/><path d="M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326"/>`),
	})
	registerRoutes(func(s *Server, r Router) {
		r.Get("/login", s.handleLoginPage)
		r.Post("/login", s.handleLoginSubmit)
		r.Post("/logout", s.handleLogout)
		r.Get("/alerts", s.handleAlertsPage)
		r.Get("/admin/alerts", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/alerts", http.StatusPermanentRedirect)
		})
	})
}

// authDocsURL is where the banner and the "Sign-in is off" notices
// point.
const authDocsURL = "https://github.com/dokku/logpond/blob/main/docs/authentication.md"

// authView is the sign-in state the shared templates read.
type authView struct {
	// Enabled is auth.enabled.
	Enabled bool
	// ShowBanner shows the unauthenticated banner.
	ShowBanner bool
	DocsURL    string
	// SignedIn is true when a user (not an anonymous admin) is signed in.
	SignedIn bool
	UserID   string
	Name     string
	Initials string
	// Role is "admin" or "viewer" (effective, so a proxy group admin
	// reads admin); RoleLabel is "Admin" or "Viewer".
	Role      string
	RoleLabel string
	// SourceLabel is "built-in user" or "proxy user".
	SourceLabel string
	IsAdmin     bool
	// CanChangePassword and CanSignOut are false for proxy users.
	CanChangePassword bool
	CanSignOut        bool
}

// isAdmin reports whether the request may use admin screens: always
// with auth off (or no auth service), else when the principal's
// effective role is admin. It is the only such helper (#157, X4).
func (s *Server) isAdmin(r *http.Request) bool {
	if !s.auth.Enabled() {
		return true
	}
	return auth.FromContext(r.Context()).IsAdmin()
}

// buildAuthView fills authView for a request.
func (s *Server) buildAuthView(r *http.Request) authView {
	v := authView{DocsURL: authDocsURL, IsAdmin: s.isAdmin(r)}
	if !s.auth.Enabled() {
		v.ShowBanner = s.auth != nil && !s.auth.Config().HideUnauthenticatedBanner
		return v
	}
	v.Enabled = true
	p := auth.FromContext(r.Context())
	if p == nil || p.Anonymous {
		return v
	}
	v.SignedIn = true
	v.UserID = p.User.ID
	v.Name = p.User.Username
	v.Initials = initials(p.User.Username)
	v.Role = p.Role
	v.RoleLabel = roleLabel(p.Role)
	v.SourceLabel = "built-in user"
	if p.User.Source == catalog.UserSourceProxy {
		v.SourceLabel = "proxy user"
	}
	v.CanChangePassword = p.User.Source == catalog.UserSourceBuiltin && p.Method == audit.MethodSession
	v.CanSignOut = p.Method == audit.MethodSession
	return v
}

// newPageData is the shared top-level data of a full page.
func (s *Server) newPageData(r *http.Request, title, view string) pageData {
	d := pageData{Title: title, View: view, Archive: s.ArchiveInfo(), Auth: s.buildAuthView(r)}
	d.Rehydrate156 = s.rehydrateDialog(view, d.Auth.IsAdmin)
	d.Unopened = s.unopenedNotice(view)
	if view == "admin" {
		d.Unreadable = s.executor.UnreadableFiles(r.Context())
	}
	if d.Auth.SignedIn || !d.Auth.Enabled {
		d.AlertsFiring = s.countTriggeredAlerts(r)
	}
	return d
}

func roleLabel(role string) string {
	if role == catalog.RoleAdmin {
		return "Admin"
	}
	return "Viewer"
}

// initials is up to two letters for the user menu button: the first
// letters of the first two words of the name (split on . _ - @ + and
// spaces), else its first two letters.
func initials(name string) string {
	parts := strings.FieldsFunc(name, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	var b []rune
	for _, p := range parts {
		r, _ := utf8.DecodeRuneInString(p)
		b = append(b, unicode.ToUpper(r))
		if len(b) == 2 {
			break
		}
	}
	if len(b) == 1 && len(parts) == 1 {
		rs := []rune(parts[0])
		if len(rs) > 1 {
			b = append(b, unicode.ToUpper(rs[1]))
		}
	}
	if len(b) == 0 {
		return "?"
	}
	return string(b)
}

// noStore keeps a page out of the back/forward cache (#157, S18).
func noStore(w http.ResponseWriter) { w.Header().Set("Cache-Control", "no-store") }

// noticePage is a small page with a title, a message and a link: the
// forbidden page and "Sign-in is off".
type noticePage struct {
	Heading  string
	Message  string
	LinkText string
	LinkURL  string
}

// renderForbidden is the page the auth middleware shows for a 403 on a
// page GET. The middleware has already written the status.
func (s *Server) renderForbidden(w http.ResponseWriter, r *http.Request) {
	data := s.newPageData(r, "Not allowed", "")
	data.Page = noticePage{Heading: "You don't have access to this page",
		Message: "This page is for admins. Ask an admin if you need it.", LinkText: "Go to Search", LinkURL: "/"}
	body, err := s.tmpl.render("notice.html", data)
	if err != nil {
		s.logger.Error("template render failed", "name", "notice.html", "err", err)
		return
	}
	_, _ = w.Write(body)
}

// renderAuthOff answers a sign-in-only page when auth is off.
func (s *Server) renderAuthOff(w http.ResponseWriter, r *http.Request, title string) {
	noStore(w)
	data := s.newPageData(r, title, "")
	data.Page = noticePage{Heading: "Sign-in is off",
		Message: "Logpond has no users while auth.enabled is false.", LinkText: "Turn on sign-in", LinkURL: authDocsURL}
	s.renderHTML(w, "notice.html", data, http.StatusNotFound)
}

// loginPage is the sign-in form.
type loginPage struct {
	Next     string
	Username string
	// Error is the warning under the card title.
	Error string
}

func (s *Server) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	if !s.auth.Enabled() {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	next := auth.SafeNext(r.URL.Query().Get("next"))
	if p := s.auth.Lookup(r); p != nil && !p.Anonymous {
		http.Redirect(w, r, next, http.StatusSeeOther)
		return
	}
	s.renderLogin(w, r, loginPage{Next: next}, http.StatusOK)
}

func (s *Server) renderLogin(w http.ResponseWriter, r *http.Request, page loginPage, status int) {
	noStore(w)
	data := s.newPageData(r, "Sign in", "login")
	data.Page = page
	s.renderHTML(w, "login.html", data, status)
}

func (s *Server) handleLoginSubmit(w http.ResponseWriter, r *http.Request) {
	if !s.auth.Enabled() {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, auth.MaxFormBody)
	if err := r.ParseForm(); err != nil {
		s.renderLogin(w, r, loginPage{Next: "/", Error: "The form was too large. Try again."}, http.StatusRequestEntityTooLarge)
		return
	}
	name := strings.TrimSpace(r.PostFormValue("username"))
	next := auth.SafeNext(r.PostFormValue("next"))
	u, err := s.auth.SignIn(w, r, name, r.PostFormValue("password"))
	if err != nil {
		page := loginPage{Next: next, Username: name, Error: "That username and password don't match."}
		status := http.StatusUnauthorized
		var rl auth.RateLimitedError
		if errors.As(err, &rl) {
			page.Error = rateLimitMessage(rl)
			status = http.StatusTooManyRequests
		}
		s.renderLogin(w, r, page, status)
		return
	}
	if u.MustChangePassword {
		next = "/account/password"
	}
	http.Redirect(w, r, next, http.StatusSeeOther)
}

func rateLimitMessage(rl auth.RateLimitedError) string {
	if m := rl.Minutes(); m > 1 {
		return "Too many attempts. Try again in " + strconv.Itoa(m) + " minutes."
	}
	return "Too many attempts. Try again in a minute."
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if !s.auth.Enabled() {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	s.auth.SignOut(w, r)
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

// alertsPage is the body of the /alerts page.
type alertsPage struct {
	// Mine starts the list on "Mine" (?mine=1).
	Mine bool
}

func (s *Server) handleAlertsPage(w http.ResponseWriter, r *http.Request) {
	data := s.newPageData(r, "Alerts", "alerts")
	data.Page = alertsPage{Mine: r.URL.Query().Get("mine") == "1"}
	s.renderHTML(w, "alerts.html", data, http.StatusOK)
}

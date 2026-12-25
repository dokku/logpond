package ui

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/go-chi/chi/v5"
)

// #160: the Admin Sources tab (design variant C): a list of sources and
// the selected source's Require a token switch, UI tokens, config
// tokens and revoked tokens. Every write answers with the whole pane.
func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/admin/sources", s.adminTabHandler(adminTabSources))
		r.Get("/ui/admin/sources/{source}", s.handleSourcesPane)
		r.Patch("/ui/admin/sources/{source}", s.handleSourceRequire)
		r.Post("/ui/admin/sources/{source}/tokens", s.handleSourceTokenCreate)
		r.Patch("/ui/admin/sources/{source}/tokens/{id}", s.handleSourceTokenRename)
		r.Post("/ui/admin/sources/{source}/tokens/{id}/revoke", s.handleSourceTokenRevoke)
		r.Post("/ui/admin/sources/{source}/tokens/{id}/restore", s.handleSourceTokenRestore)
		r.Delete("/ui/admin/sources/{source}/tokens/{id}", s.handleSourceTokenDelete)
	})
}

// sourcesPane is the Sources tab body.
type sourcesPane struct {
	Configured []sourceListRow
	Orphans    []sourceListRow // sources not in the config that have tokens
	Selected   *sourceDetail
	// Missing names a ?source= that matched nothing.
	Missing string
	Notice  string
	Error   string
	// New is the token just created, shown once in the flyout.
	New *newIngestToken
}

type sourceListRow struct {
	Name      string
	Status    string
	Open      bool // shown in the warn colour
	Conflicts int
	Selected  bool
}

type newIngestToken struct {
	Label, Secret string
	AutoOn        bool
}

// relTime is a time shown relative to now, with the absolute UTC time
// in the title.
type relTime struct {
	Set   bool
	ISO   string
	Title string
	Text  string
}

type ingestTokenRow struct {
	Source            string
	ID, Label, Prefix string
	Created           string
	CreatedISO        string
	CreatedBy         string
	LastUsed          relTime
	// AlsoHere: the secret is also in this source's config. AlsoOther:
	// the other sources whose config has it.
	AlsoHere  bool
	AlsoOther string
	Revoked   string // "Dec 22 by jose"
	DaysLeft  string
	// Expired: past the restore window, waiting for the hourly purge;
	// it can't be restored any more.
	Expired bool
	// RevokeNote is the revoke confirm's body.
	RevokeNote string
	LastOne    bool
}

type configTokenRow struct {
	Origin      string // config file, env var, or both
	Fingerprint string
	LastUsed    relTime
	Change      string // file, env, json, both
	EnvVar      string
}

type sourceDetail struct {
	Name           string
	Endpoint       string
	Configured     bool
	Require        bool
	RequireSetting bool
	Locked         bool
	Tokens         []ingestTokenRow
	Config         []configTokenRow
	Revoked        []ingestTokenRow
	// ActiveSummary lists the active tokens for the switch-on confirm.
	ActiveSummary []string
	// Tab is the section shown, tokens or rules (#159); ActiveTokens is
	// the Tokens tab's count and Rules the Extraction rules tab, nil
	// when rules aren't managed here.
	Tab          string
	ActiveTokens int
	Rules        *extractPane
}

func relativeTime(t, now time.Time) relTime {
	t = t.UTC()
	r := relTime{Set: true, ISO: t.Format(time.RFC3339), Title: t.Format("2006-01-02 15:04:05") + " UTC"}
	d := now.Sub(t)
	switch {
	case d < time.Minute:
		r.Text = "less than a minute ago"
	case d < time.Hour:
		r.Text = fmt.Sprintf("%d min ago", int(d/time.Minute))
	case d < 2*time.Hour:
		r.Text = "1 hour ago"
	case d < 24*time.Hour:
		r.Text = fmt.Sprintf("%d hours ago", int(d/time.Hour))
	case d < 48*time.Hour:
		r.Text = "1 day ago"
	case d < 30*24*time.Hour:
		r.Text = fmt.Sprintf("%d days ago", int(d/(24*time.Hour)))
	default:
		r.Text = t.Format("Jan 2, 2006")
	}
	return r
}

func relativeTimePtr(t *time.Time, now time.Time) relTime {
	if t == nil {
		return relTime{}
	}
	return relativeTime(*t, now)
}

// daysLeft is the restore window left: whole days rounded up, or "less
// than a day left" on the last day.
func daysLeft(deletes *time.Time, now time.Time) string {
	if deletes == nil {
		return ""
	}
	left := deletes.Sub(now)
	if left < 24*time.Hour {
		return "less than a day left"
	}
	n := int(math.Ceil(float64(left) / float64(24*time.Hour)))
	return fmt.Sprintf("%d days left", n)
}

func (s *Server) buildSourcesPane(selected string) sourcesPane {
	return s.buildSourcesPaneTab(selected, sourceTabTokens)
}

// rulesStatus is the part of a list row's status line about extraction
// rules, and the number of rule conflicts (#159).
func (s *Server) rulesStatus(v ingesttoken.SourceView) (string, int) {
	if s.extraction == nil {
		return "", 0
	}
	view, ok := s.extraction.View(v.Name)
	if !ok {
		return "", 0
	}
	ui, builtin := 0, false
	for _, f := range view.Fields {
		if f.HasUI {
			ui++
		}
		builtin = builtin || f.Origin == extraction.OriginDefault
	}
	switch {
	case !view.Configured && ui > 0:
		return plural(ui, "inactive rule", "inactive rules"), 0
	case ui > 0:
		return plural(ui, "UI rule", "UI rules"), view.Conflicts
	case builtin:
		return "built-in rules", 0
	}
	return "", 0
}

// buildSourcesPaneTab builds the pane with the selected source's tab,
// tokens or rules.
func (s *Server) buildSourcesPaneTab(selected, tab string) sourcesPane {
	pane := sourcesPane{}
	if s.ingestTokens == nil {
		pane.Error = "Ingest token management is not configured."
		return pane
	}
	now := time.Now()
	list := s.ingestTokens.List()
	if s.extraction != nil {
		// A source that left the config with stored rules and no tokens.
		for _, name := range s.extraction.Orphans() {
			if !slices.ContainsFunc(list, func(v ingesttoken.SourceView) bool { return v.Name == name }) {
				list = append(list, ingesttoken.SourceView{Name: name, Endpoint: "/ingest/" + name})
			}
		}
	}
	var sel *ingesttoken.SourceView
	for i, v := range list {
		if v.Name == selected {
			sel = &list[i]
		}
	}
	if sel == nil {
		if selected != "" {
			pane.Missing = selected
		}
		if len(list) > 0 {
			sel = &list[0]
		}
	}
	for _, v := range list {
		row := sourceListRow{Name: v.Name, Conflicts: v.Conflicts, Selected: sel != nil && v.Name == sel.Name}
		rules, ruleConflicts := s.rulesStatus(v)
		row.Conflicts += ruleConflicts
		if v.Configured {
			active := len(v.Tokens) + len(v.ConfigTokens)
			switch {
			case v.RequireToken:
				row.Status = "token required · " + plural(active, "active", "active")
			case active == 0:
				row.Status, row.Open = "open · no tokens", true
			default:
				row.Status, row.Open = "open · "+plural(active, "token", "tokens"), true
			}
			if n := len(v.Revoked); n > 0 {
				row.Status += ", " + plural(n, "revoked", "revoked")
			}
			if rules != "" {
				row.Status += " · " + rules
			}
			pane.Configured = append(pane.Configured, row)
		} else {
			var parts []string
			if n := len(v.Tokens) + len(v.Revoked); n > 0 || rules == "" {
				parts = append(parts, plural(n, "inactive token", "inactive tokens"))
			}
			if rules != "" {
				parts = append(parts, rules)
			}
			row.Status = strings.Join(parts, " · ")
			pane.Orphans = append(pane.Orphans, row)
		}
	}
	if sel != nil {
		pane.Selected = buildSourceDetail(*sel, now)
		pane.Selected.Tab = sourceTabTokens
		pane.Selected.ActiveTokens = len(sel.Tokens) + len(sel.ConfigTokens)
		if rules, ok := s.buildExtractPane(sel.Name); ok {
			pane.Selected.Rules = rules
			if tab == sourceTabRules && sel.Configured {
				pane.Selected.Tab = sourceTabRules
			}
		}
	}
	return pane
}

func buildSourceDetail(v ingesttoken.SourceView, now time.Time) *sourceDetail {
	d := &sourceDetail{Name: v.Name, Endpoint: "POST " + v.Endpoint, Configured: v.Configured, Require: v.RequireToken,
		RequireSetting: v.RequireTokenSetting, Locked: v.RequireLocked}
	for _, t := range v.Tokens {
		row := ingestTokenRowOf(v.Name, t, now)
		last := relativeTimePtr(t.LastUsedAt, now)
		used := "Never used."
		if last.Set {
			used = "Last used " + last.Text + "."
		}
		switch {
		case row.AlsoHere:
			row.RevokeNote = used + " It keeps working on this source while the config has it. Restorable for 7 days."
		case v.RequireToken:
			row.RevokeNote = used + " Senders using it will get 401. Restorable for 7 days."
		default:
			row.RevokeNote = used + " Require a token is off, so senders without a token keep working. Restorable for 7 days."
		}
		row.LastOne = v.RequireToken && !row.AlsoHere && len(v.Tokens) == 1 && len(v.ConfigTokens) == 0
		d.Tokens = append(d.Tokens, row)
		summary := t.Label + " (" + t.Prefix + "…), "
		if last.Set {
			summary += "last used " + last.Text
		} else {
			summary += "never used"
		}
		d.ActiveSummary = append(d.ActiveSummary, summary)
	}
	for _, t := range v.Revoked {
		row := ingestTokenRowOf(v.Name, t, now)
		if t.RevokedAt != nil {
			row.Revoked = t.RevokedAt.UTC().Format("Jan 2")
			if t.RevokedBy != "" {
				row.Revoked += " by " + t.RevokedBy
			}
		}
		row.DaysLeft = daysLeft(t.DeletesAt, now)
		if t.DeletesAt != nil && !t.DeletesAt.After(now) {
			row.DaysLeft, row.Expired = "deleting soon", true
		}
		d.Revoked = append(d.Revoked, row)
	}
	for _, c := range v.ConfigTokens {
		row := configTokenRow{Fingerprint: "#" + c.Fingerprint, LastUsed: relativeTimePtr(c.LastUsedAt, now), EnvVar: c.EnvVar}
		var file, env, json bool
		for _, o := range c.Origins {
			switch o {
			case config.TokenOriginFile:
				file = true
			case config.TokenOriginEnv:
				env = true
			case config.TokenOriginSourcesJSON:
				json = true
			}
		}
		switch {
		case file && env:
			row.Origin, row.Change = "config file, env var", "both"
		case env:
			row.Origin, row.Change = "env var", "env"
		case json:
			row.Origin, row.Change = "env var", "json"
		default:
			row.Origin, row.Change = "config file", "file"
		}
		d.Config = append(d.Config, row)
	}
	return d
}

func ingestTokenRowOf(source string, t ingesttoken.TokenView, now time.Time) ingestTokenRow {
	row := ingestTokenRow{Source: source, ID: t.ID, Label: t.Label, Prefix: t.Prefix, Created: t.CreatedAt.UTC().Format("Jan 2, 2006"),
		CreatedISO: t.CreatedAt.UTC().Format(time.RFC3339), CreatedBy: t.CreatedBy, LastUsed: relativeTimePtr(t.LastUsedAt, now)}
	var others []string
	for _, other := range t.AlsoInConfig {
		if other == source {
			row.AlsoHere = true
		} else {
			others = append(others, other)
		}
	}
	row.AlsoOther = strings.Join(others, ", ")
	return row
}

// renderSourcesPane answers with the pane and points the browser's URL
// at the selection.
func (s *Server) renderSourcesPane(w http.ResponseWriter, pane sourcesPane) {
	noStore(w)
	u := "/admin/sources"
	if pane.Selected != nil {
		u += "?source=" + url.QueryEscape(pane.Selected.Name)
		if pane.Selected.Tab == sourceTabRules {
			u += "&tab=" + sourceTabRules
		}
	}
	w.Header().Set("HX-Replace-Url", u)
	s.renderHTML(w, "fragments/sources_pane.html", pane, http.StatusOK)
}

func (s *Server) handleSourcesPane(w http.ResponseWriter, r *http.Request) {
	s.renderSourcesPane(w, s.buildSourcesPaneTab(chi.URLParam(r, "source"), r.URL.Query().Get("tab")))
}

// sourcesWrite checks a write can run and parses its form.
func (s *Server) sourcesWrite(w http.ResponseWriter, r *http.Request) bool {
	noStore(w)
	if s.ingestTokens == nil {
		formError(w, http.StatusServiceUnavailable, "Ingest token management is not configured.")
		return false
	}
	return parseSmallForm(w, r)
}

func actorOf(r *http.Request) string {
	if p := signedIn(r); p != nil {
		return p.User.ID
	}
	return ""
}

// sourcesErrorMessage maps registry errors to a status and a sentence.
func sourcesErrorMessage(err error) (int, string) {
	switch {
	case errors.Is(err, ingesttoken.ErrUnknownSource):
		return http.StatusNotFound, "That source isn't in the config. Reload the page."
	case errors.Is(err, ingesttoken.ErrNotFound):
		return http.StatusNotFound, "That token no longer exists. Reload the page."
	case errors.Is(err, ingesttoken.ErrInvalidLabel):
		return http.StatusBadRequest, "Give the token a label of 1-200 characters."
	case errors.Is(err, ingesttoken.ErrRevoked):
		return http.StatusBadRequest, "The token is revoked. Restore it first."
	case errors.Is(err, ingesttoken.ErrConflict):
		return http.StatusConflict, "An active token of this source already has that label."
	case errors.Is(err, ingesttoken.ErrLimit):
		return http.StatusConflict, upperFirst(err.Error()) + "."
	case errors.Is(err, ingesttoken.ErrActive):
		return http.StatusConflict, "The token is active. Revoke it first."
	}
	return http.StatusInternalServerError, "That didn't work. Try again."
}

func (s *Server) sourcesFail(w http.ResponseWriter, err error) {
	status, msg := sourcesErrorMessage(err)
	if status == http.StatusInternalServerError {
		s.logger.Warn("ui: ingest token write", "err", err)
	}
	formError(w, status, upperFirst(msg))
}

func (s *Server) handleSourceRequire(w http.ResponseWriter, r *http.Request) {
	if !s.sourcesWrite(w, r) {
		return
	}
	source := chi.URLParam(r, "source")
	ingesttoken.AnnotateSourceUpdate(r.Context(), source)
	on := r.PostFormValue("require_token") == "true"
	was, _, err := s.ingestTokens.SetRequire(r.Context(), actorOf(r), source, on)
	if err != nil {
		s.sourcesFail(w, err)
		return
	}
	ingesttoken.RecordSourceUpdate(r.Context(), source, was, on)
	s.renderSourcesPane(w, s.buildSourcesPane(source))
}

func (s *Server) handleSourceTokenCreate(w http.ResponseWriter, r *http.Request) {
	if !s.sourcesWrite(w, r) {
		return
	}
	source := chi.URLParam(r, "source")
	ingesttoken.AnnotateCreate(r.Context(), source)
	c, err := s.ingestTokens.Create(r.Context(), actorOf(r), source, r.PostFormValue("label"))
	if err != nil {
		s.sourcesFail(w, err)
		return
	}
	ingesttoken.RecordCreate(r.Context(), c)
	pane := s.buildSourcesPane(source)
	pane.New = &newIngestToken{Label: c.Token.Label, Secret: c.Secret, AutoOn: c.AutoOn}
	s.renderSourcesPane(w, pane)
}

func (s *Server) handleSourceTokenRename(w http.ResponseWriter, r *http.Request) {
	if !s.sourcesWrite(w, r) {
		return
	}
	source, id := chi.URLParam(r, "source"), chi.URLParam(r, "id")
	ingesttoken.AnnotateToken(r.Context(), "ingest_token.update", source, id)
	before, after, err := s.ingestTokens.Rename(r.Context(), source, id, r.PostFormValue("label"))
	if err != nil {
		s.sourcesFail(w, err)
		return
	}
	ingesttoken.RecordRename(r.Context(), before, after)
	s.renderSourcesPane(w, s.buildSourcesPane(source))
}

func (s *Server) sourceTokenAction(w http.ResponseWriter, r *http.Request, action string,
	do func(source, id string) (ingesttoken.TokenView, error), notice func(ingesttoken.TokenView) string) {
	if !s.sourcesWrite(w, r) {
		return
	}
	source, id := chi.URLParam(r, "source"), chi.URLParam(r, "id")
	ingesttoken.AnnotateToken(r.Context(), action, source, id)
	t, err := do(source, id)
	if err != nil {
		s.sourcesFail(w, err)
		return
	}
	ingesttoken.RecordAction(r.Context(), action, t)
	// Deleting the last token of a source not in the config removes the
	// source from the list; show the first source rather than a "No
	// source named" warning.
	if _, ok := s.ingestTokens.Source(source); !ok {
		source = ""
	}
	pane := s.buildSourcesPane(source)
	pane.Notice = notice(t)
	s.renderSourcesPane(w, pane)
}

func (s *Server) handleSourceTokenRevoke(w http.ResponseWriter, r *http.Request) {
	s.sourceTokenAction(w, r, "ingest_token.revoke", func(source, id string) (ingesttoken.TokenView, error) {
		return s.ingestTokens.Revoke(r.Context(), actorOf(r), source, id)
	}, func(t ingesttoken.TokenView) string { return "Revoked " + t.Label + ". You can restore it for 7 days." })
}

func (s *Server) handleSourceTokenRestore(w http.ResponseWriter, r *http.Request) {
	s.sourceTokenAction(w, r, "ingest_token.restore", func(source, id string) (ingesttoken.TokenView, error) {
		return s.ingestTokens.Restore(r.Context(), source, id)
	}, func(t ingesttoken.TokenView) string { return "Restored " + t.Label + "." })
}

func (s *Server) handleSourceTokenDelete(w http.ResponseWriter, r *http.Request) {
	s.sourceTokenAction(w, r, "ingest_token.delete", func(source, id string) (ingesttoken.TokenView, error) {
		return s.ingestTokens.Delete(r.Context(), source, id)
	}, func(t ingesttoken.TokenView) string { return "Deleted " + t.Label + "." })
}

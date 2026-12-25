package ui

import (
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/extraction"
	"github.com/go-chi/chi/v5"
)

// #159: the Sources tab's Extraction rules (design variant A): a table
// of the five fields and their paths, an edit form with a live preview
// on the source's latest stored events and on pasted lines, and the
// saved versions with Restore. Every write answers with the whole
// pane, as the token writes do.
func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/ui/admin/sources/{source}/extract/hits", s.handleExtractHits)
		r.Get("/ui/admin/sources/{source}/extract/edit", s.handleExtractEdit)
		r.Post("/ui/admin/sources/{source}/extract/preview", s.handleExtractPreview)
		r.Put("/ui/admin/sources/{source}/extract", s.handleExtractSave)
		r.Delete("/ui/admin/sources/{source}/extract/{field}", s.handleExtractResetField)
		r.Delete("/ui/admin/sources/{source}/extract", s.handleExtractResetAll)
		r.Post("/ui/admin/sources/{source}/extract/versions/{revision}/restore", s.handleExtractRestore)
	})
}

const (
	sourceTabTokens = "tokens"
	sourceTabRules  = "rules"

	// maxExtractForm caps a rules save: five fields of 16 paths of 256
	// characters as JSON in a form value.
	maxExtractForm = 512 << 10
	// maxExtractPreviewForm caps a preview form: 256 KiB of pasted
	// lines can take three times that form-encoded, plus the rules.
	maxExtractPreviewForm = 3 << 19 // 1.5 MiB

	// historyShown is how many versions the history lists before the
	// "older versions" fold.
	historyShown = 5
)

type extractChip struct {
	N     int
	Path  string
	Error string // why a stored path no longer validates
}

type extractFieldRow struct {
	Field       string
	Chips       []extractChip
	Origin      string
	OriginLabel string
	// SetBy is who last changed the UI rule and when ("ana, Dec 20").
	SetBy string
	// Ignored: a UI rule is stored and the config sets the field.
	Ignored      bool
	IgnoredChips []extractChip
	Hits         string
	HitsWarn     string
}

type extractVersionRow struct {
	Revision int
	Saved    string
	SavedISO string
	By       string
	Changes  []string
	Current  bool
	Folded   bool
	// Restore is the restore confirm's data, as JSON.
	Restore string
}

type extractSaved struct {
	Message string
	// UndoRestore is the restore confirm's data for the version before,
	// when it can still be restored; UndoRemove offers to remove the
	// rules after a source's first save.
	UndoRestore string
	UndoVersion int
	UndoRemove  bool
}

// extractPane is the Extraction rules tab of one source.
type extractPane struct {
	Source     string
	Configured bool
	// EnvConfig: the config's sources come from LOGPOND_SOURCES_JSON,
	// so a config field changes there and with a restart.
	EnvConfig bool
	Mode      string // view, edit, version
	Revision  int
	Version   string // "Version 7 · Dec 22 by jose"
	Conflicts int
	UIRules   int
	Fields    []extractFieldRow
	// HitsState is pending (the cells load after the tab), done, none
	// (no stored events) or error.
	HitsState string
	HitsNote  string
	YAML      string
	History   []extractVersionRow
	Older     int
	Saved     *extractSaved
	// Edit is the editor's starting state, as JSON, in edit and version
	// mode; Viewing describes the version being previewed.
	Edit    string
	Viewing *extractViewing
}

type extractViewing struct {
	Revision int
	Saved    string
	Current  int
	Restore  string
}

func originLabel(origin, configOrigin string) string {
	switch origin {
	case extraction.OriginConfig:
		if configOrigin == "sources_json" {
			return "env var"
		}
		return "config file"
	case extraction.OriginUI:
		return "UI"
	case extraction.OriginDefault:
		return "built-in"
	}
	return "not set"
}

func chipsOf(paths []string, invalid []extraction.InvalidPath) []extractChip {
	out := make([]extractChip, len(paths))
	for i, p := range paths {
		out[i] = extractChip{N: i + 1, Path: p}
	}
	for _, inv := range invalid {
		if inv.Index < len(out) {
			out[inv.Index].Error = inv.Message
		}
	}
	return out
}

func savedBy(at time.Time, by, layout string) string {
	s := at.UTC().Format(layout)
	if by != "" {
		s += " by " + by
	}
	return s
}

// changeLine says what a version did to one field.
func changeLine(c extraction.FieldChange) string {
	switch {
	case c.Had && !c.Has:
		return c.Field + ": reset"
	case !c.Had:
		if len(c.After) == 0 {
			return c.Field + ": set to no paths"
		}
		return c.Field + ": set to " + strings.Join(c.After, ", ")
	}
	var added, removed []string
	for _, p := range c.After {
		if !slices.Contains(c.Before, p) {
			added = append(added, p)
		}
	}
	for _, p := range c.Before {
		if !slices.Contains(c.After, p) {
			removed = append(removed, p)
		}
	}
	var parts []string
	if len(added) > 0 {
		parts = append(parts, "added "+strings.Join(added, ", "))
	}
	if len(removed) > 0 {
		parts = append(parts, "removed "+strings.Join(removed, ", "))
	}
	if len(parts) == 0 {
		return c.Field + ": reordered"
	}
	return c.Field + ": " + strings.Join(parts, "; ")
}

// restoreConfirm is the restore dialog's data.
type restoreConfirm struct {
	Revision int               `json:"revision"`
	Saved    string            `json:"saved"`
	Current  int               `json:"current"`
	Next     int               `json:"next"`
	Rows     []restoreFieldRow `json:"rows"`
	// Ignored names the version's fields the config sets now.
	Ignored []string `json:"ignored"`
}

type restoreFieldRow struct {
	Field string   `json:"field"`
	Now   []string `json:"now"`
	After []string `json:"after"`
	// HasNow and HasAfter say whether a UI rule exists on each side.
	HasNow   bool `json:"hasNow"`
	HasAfter bool `json:"hasAfter"`
}

func restoreJSON(view extraction.View, v extraction.VersionView) string {
	rc := restoreConfirm{Revision: v.Revision, Saved: savedBy(v.CreatedAt, v.CreatedBy, "Jan 2"), Current: view.Revision,
		Next: view.Revision + 1, Rows: []restoreFieldRow{}, Ignored: []string{}}
	for _, name := range extraction.Fields {
		f := view.Field(name)
		after, hasAfter := v.Fields[name]
		if hasAfter && f.Origin == extraction.OriginConfig {
			rc.Ignored = append(rc.Ignored, name)
		}
		if f.HasUI == hasAfter && slices.Equal(f.UIPaths, after) {
			continue
		}
		row := restoreFieldRow{Field: name, Now: f.UIPaths, After: after, HasNow: f.HasUI, HasAfter: hasAfter}
		if row.Now == nil {
			row.Now = []string{}
		}
		if row.After == nil {
			row.After = []string{}
		}
		rc.Rows = append(rc.Rows, row)
	}
	b, _ := json.Marshal(rc)
	return string(b)
}

// extractYAML writes UI rules as an extract block for the config, with
// each path in YAML single quotes.
func extractYAML(fields map[string][]string) string {
	var b strings.Builder
	b.WriteString("extract:\n")
	for _, name := range extraction.Fields {
		paths, ok := fields[name]
		if !ok {
			continue
		}
		if len(paths) == 0 {
			b.WriteString("  " + name + ": []\n")
			continue
		}
		b.WriteString("  " + name + ":\n")
		for _, p := range paths {
			b.WriteString("    - '" + strings.ReplaceAll(p, "'", "''") + "'\n")
		}
	}
	return b.String()
}

// editorState is the edit form's starting state.
type editorState struct {
	Source   string        `json:"source"`
	Revision int           `json:"revision"`
	Mode     string        `json:"mode"`
	Version  int           `json:"version,omitempty"`
	MaxPaths int           `json:"maxPaths"`
	Fields   []editorField `json:"fields"`
}

type editorField struct {
	Name        string `json:"name"`
	ReadOnly    bool   `json:"readOnly"`
	OriginLabel string `json:"originLabel"`
	// HasRule: a UI rule is stored for the field.
	HasRule bool `json:"hasRule"`
	Ignored bool `json:"ignored"`
	// Paths are what the form starts with: the stored UI rule, else the
	// paths in effect.
	Paths []string `json:"paths"`
	// Errors are the stored paths that no longer validate, by index.
	Errors map[int]string `json:"errors,omitempty"`
	// Fallback says what the field takes when no path matches.
	Fallback string `json:"fallback"`
}

func fallbackWords(field string) string {
	switch field {
	case "timestamp":
		return "fall back to ingest time"
	case "level":
		return "fall back to info"
	}
	return "left empty"
}

func missWords(field string, n int) string {
	if n == 1 && field != "timestamp" && field != "level" {
		return "1 left empty"
	}
	if n == 1 {
		return "1 falls back to " + strings.TrimPrefix(fallbackWords(field), "fall back to ")
	}
	return strconv.Itoa(n) + " " + fallbackWords(field)
}

// buildExtractPane builds the rules tab of a source in view mode. ok is
// false when the extraction registry doesn't know the source.
func (s *Server) buildExtractPane(source string) (*extractPane, bool) {
	if s.extraction == nil {
		return nil, false
	}
	view, ok := s.extraction.View(source)
	if !ok {
		return nil, false
	}
	versions, _ := s.extraction.Versions(source)
	p := &extractPane{Source: source, Configured: view.Configured, Mode: "view", Revision: view.Revision,
		Conflicts: view.Conflicts, HitsState: "pending", EnvConfig: view.ConfigOrigin == "sources_json"}
	if view.Revision > 0 {
		p.Version = fmt.Sprintf("Version %d · %s", view.Revision, savedBy(view.UpdatedAt, view.UpdatedBy, "Jan 2"))
	}
	ui := map[string][]string{}
	for _, f := range view.Fields {
		row := extractFieldRow{Field: f.Field, Origin: f.Origin, OriginLabel: originLabel(f.Origin, f.ConfigOrigin)}
		if f.HasUI {
			ui[f.Field] = f.UIPaths
			p.UIRules++
		}
		switch {
		case !view.Configured:
			row.Chips = chipsOf(f.UIPaths, f.Invalid)
		case f.Origin == extraction.OriginUI:
			row.Chips = chipsOf(f.UIPaths, f.Invalid)
		default:
			row.Chips = chipsOf(f.Paths, nil)
		}
		if f.Ignored {
			row.Ignored = true
			row.IgnoredChips = chipsOf(f.UIPaths, f.Invalid)
		}
		if f.HasUI && !f.Ignored {
			for _, v := range versions {
				changed := false
				for _, c := range v.Changes {
					changed = changed || c.Field == f.Field
				}
				if changed {
					row.SetBy = v.CreatedAt.UTC().Format("Jan 2")
					if v.CreatedBy != "" {
						row.SetBy = v.CreatedBy + ", " + row.SetBy
					}
					break
				}
			}
		}
		p.Fields = append(p.Fields, row)
	}
	p.YAML = extractYAML(ui)
	for i, v := range versions {
		row := extractVersionRow{Revision: v.Revision, Saved: v.CreatedAt.UTC().Format("Jan 2, 15:04"),
			SavedISO: v.CreatedAt.UTC().Format(time.RFC3339), By: v.CreatedBy, Current: v.Current, Folded: i >= historyShown}
		if v.Action == "restore" {
			row.Changes = append(row.Changes, fmt.Sprintf("restored version %d", v.RestoredFrom))
		}
		for _, c := range v.Changes {
			row.Changes = append(row.Changes, changeLine(c))
		}
		if len(row.Changes) == 0 {
			row.Changes = []string{"no change"}
		}
		if !v.Current {
			row.Restore = restoreJSON(view, v)
		}
		if row.Folded {
			p.Older++
		}
		p.History = append(p.History, row)
	}
	return p, true
}

// fillHits runs the view's preview and writes each field's count.
func (s *Server) fillHits(r *http.Request, p *extractPane) {
	res, err := s.extraction.Preview(r.Context(), s.extractSampler, p.Source, extraction.PreviewOptions{})
	if err != nil {
		p.HitsState, p.HitsNote = "error", "Couldn't read stored events."
		return
	}
	if res.Total == 0 {
		p.HitsState = "none"
		p.HitsNote = "No events from this source in the last 7 days. Send some, then Refresh."
		switch {
		case res.SamplesError != "":
			p.HitsState, p.HitsNote = "error", res.SamplesError
		case res.TooLarge > 0:
			p.HitsNote = "The latest events from this source are too large to preview."
		}
		return
	}
	p.HitsState, p.HitsNote = "done", res.SamplesError
	for i := range p.Fields {
		f := res.Field(p.Fields[i].Field)
		p.Fields[i].Hits = strconv.Itoa(f.Matched) + " matched"
		if miss := f.Total - f.Matched; miss > 0 {
			p.Fields[i].HitsWarn = missWords(f.Field, miss)
		}
	}
}

// extractOn checks the registry is there.
func (s *Server) extractOn(w http.ResponseWriter) bool {
	noStore(w)
	if s.extraction == nil {
		formError(w, http.StatusServiceUnavailable, "Extraction rule management is not configured.")
		return false
	}
	return true
}

func (s *Server) handleExtractHits(w http.ResponseWriter, r *http.Request) {
	if !s.extractOn(w) {
		return
	}
	p, ok := s.buildExtractPane(chi.URLParam(r, "source"))
	if !ok || !p.Configured {
		formError(w, http.StatusNotFound, "That source isn't in the config. Reload the page.")
		return
	}
	s.fillHits(r, p)
	s.renderHTML(w, "fragments/sources_extract_table.html", p, http.StatusOK)
}

// handleExtractEdit answers with the pane in edit mode, or with a saved
// version to look at (?version=n). It runs no search: the preview loads
// with a request of its own.
func (s *Server) handleExtractEdit(w http.ResponseWriter, r *http.Request) {
	if !s.extractOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	view, ok := s.extraction.View(source)
	if !ok || !view.Configured {
		formError(w, http.StatusNotFound, "That source isn't in the config. Reload the page.")
		return
	}
	pane := s.buildSourcesPaneTab(source, sourceTabRules)
	if pane.Selected == nil || pane.Selected.Rules == nil {
		formError(w, http.StatusNotFound, "That source isn't in the config. Reload the page.")
		return
	}
	rules := pane.Selected.Rules
	state := editorState{Source: source, Revision: view.Revision, Mode: "edit", MaxPaths: extraction.MaxPaths}
	rules.Mode = "edit"
	var version *extraction.VersionView
	if q := r.URL.Query().Get("version"); q != "" {
		n, _ := strconv.Atoi(q)
		versions, _ := s.extraction.Versions(source)
		for i := range versions {
			if versions[i].Revision == n {
				version = &versions[i]
			}
		}
		if version == nil {
			formError(w, http.StatusNotFound, "That version is no longer kept. Reload the page.")
			return
		}
		state.Mode, state.Version = "version", n
		rules.Mode = "version"
		rules.Viewing = &extractViewing{Revision: n, Saved: savedBy(version.CreatedAt, version.CreatedBy, "Jan 2"),
			Current: view.Revision, Restore: restoreJSON(view, *version)}
	}
	for _, f := range view.Fields {
		ef := editorField{Name: f.Field, OriginLabel: originLabel(f.Origin, f.ConfigOrigin), HasRule: f.HasUI,
			Ignored: f.Ignored, Paths: f.Paths, Fallback: fallbackWords(f.Field)}
		switch {
		case f.Origin == extraction.OriginConfig:
			ef.ReadOnly = true
		case version != nil:
			ef.ReadOnly = true
			if paths, has := version.Fields[f.Field]; has {
				ef.Paths, ef.OriginLabel = paths, "UI"
			} else if f.Origin == extraction.OriginUI {
				// The version has no rule for the field, so it would go
				// back to the built-in paths, or to nothing set.
				ef.Paths, ef.OriginLabel = []string{}, "not set"
				if f.HasDefault {
					ef.Paths, ef.OriginLabel = f.Defaults, "built-in"
				}
			}
		case f.HasUI:
			ef.Paths = f.UIPaths
			for _, inv := range f.Invalid {
				if ef.Errors == nil {
					ef.Errors = map[int]string{}
				}
				ef.Errors[inv.Index] = inv.Message
			}
		}
		if ef.Paths == nil {
			ef.Paths = []string{}
		}
		state.Fields = append(state.Fields, ef)
	}
	b, _ := json.Marshal(state)
	rules.Edit = string(b)
	s.renderSourcesPane(w, pane)
}

// rulesForm reads the rules a form carries as JSON.
func rulesForm(r *http.Request) (map[string][]string, error) {
	raw := r.PostFormValue("rules")
	if raw == "" {
		return nil, nil
	}
	var fields map[string][]string
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return nil, errors.New("the form's rules were not readable")
	}
	return fields, nil
}

// extractErrorMessage maps registry errors to a status and a sentence.
func extractErrorMessage(err error) (int, string) {
	var stale *extraction.StaleError
	var cf *extraction.ConfigFieldError
	var inv *extraction.InvalidError
	var lim *extraction.LimitError
	switch {
	case errors.Is(err, extraction.ErrUnknownSource):
		return http.StatusNotFound, "That source isn't in the config. Reload the page."
	case errors.Is(err, extraction.ErrVersionNotFound):
		return http.StatusNotFound, "That version is no longer kept. Reload the page."
	case errors.Is(err, extraction.ErrConfigured):
		return http.StatusConflict, "The source is in the config again. Reload the page."
	case errors.As(err, &stale):
		who := "Someone"
		if stale.By != "" {
			who = stale.By
		}
		if stale.Current == 0 {
			return http.StatusConflict, "The rules were removed while you were editing, so nothing was saved. Load the current rules and make your change again, or copy your paths as YAML first."
		}
		return http.StatusConflict, fmt.Sprintf("%s saved version %d while you were editing, so nothing was saved. Load version %d and make your change again, or copy your paths as YAML first.", who, stale.Current, stale.Current)
	case errors.As(err, &cf):
		names := strings.Join(cf.Fields, ", ")
		where := "sources[].extract." + cf.Fields[0] + " in the config"
		if cf.Origin == "sources_json" {
			where = "LOGPOND_SOURCES_JSON and restart"
		}
		return http.StatusConflict, fmt.Sprintf("The config now sets %s, so it can't be changed here. Your other fields weren't saved either. Remove %s from this edit, or change %s.", names, names, where)
	case errors.As(err, &inv):
		return http.StatusBadRequest, plural(len(inv.Errors), "path needs", "paths need") + " fixing before you can save."
	case errors.As(err, &lim):
		return http.StatusBadRequest, lim.Message
	}
	return http.StatusInternalServerError, "That didn't work. Try again."
}

func (s *Server) extractFail(w http.ResponseWriter, err error) {
	status, msg := extractErrorMessage(err)
	if status == http.StatusInternalServerError {
		s.logger.Warn("ui: extraction rules write", "err", err)
	}
	var stale *extraction.StaleError
	if errors.As(err, &stale) {
		// The editor offers to load the current rules.
		w.Header().Set("X-Extract-Stale", strconv.Itoa(stale.Current))
	}
	formError(w, status, msg)
}

// extractWrite checks a write can run and parses its form.
func (s *Server) extractWrite(w http.ResponseWriter, r *http.Request, action string) (string, bool) {
	if !s.extractOn(w) {
		return "", false
	}
	source := chi.URLParam(r, "source")
	extraction.Annotate(r.Context(), action, source)
	r.Body = http.MaxBytesReader(w, r.Body, maxExtractForm)
	if err := r.ParseForm(); err != nil {
		if formTooLarge(err) {
			formError(w, http.StatusRequestEntityTooLarge, "The form was too large.")
		} else {
			formError(w, http.StatusBadRequest, "The form was not readable. Reload the page.")
		}
		return "", false
	}
	return source, true
}

// formTooLarge reports whether a form failed to parse because it passed
// its size cap.
func formTooLarge(err error) bool {
	var tooBig *http.MaxBytesError
	return errors.As(err, &tooBig)
}

// formRevision reads the revision a write expects, from the form or
// the query (htmx sends a DELETE's values in the query).
func formRevision(r *http.Request) (int, bool) {
	n, err := strconv.Atoi(r.FormValue("revision"))
	return n, err == nil && n >= 0
}

// finishExtract records a write and answers with the pane.
func (s *Server) finishExtract(w http.ResponseWriter, r *http.Request, action string, ch extraction.Change, notice string) {
	extraction.Record(r.Context(), action, ch)
	pane := s.buildSourcesPaneTab(ch.Source, sourceTabRules)
	if ch.NoChange {
		notice = "Nothing changed, so nothing was saved."
	}
	pane.Notice = notice
	s.renderSourcesPane(w, pane)
}

func (s *Server) handleExtractSave(w http.ResponseWriter, r *http.Request) {
	source, ok := s.extractWrite(w, r, extraction.ActionUpdate)
	if !ok {
		return
	}
	rev, ok := formRevision(r)
	fields, err := rulesForm(r)
	if !ok || err != nil || fields == nil {
		formError(w, http.StatusBadRequest, "The form was incomplete. Reload the page.")
		return
	}
	ch, err := s.extraction.Save(r.Context(), actorOf(r), source, rev, fields)
	if err != nil {
		s.extractFail(w, err)
		return
	}
	extraction.Record(r.Context(), extraction.ActionUpdate, ch)
	pane := s.buildSourcesPaneTab(source, sourceTabRules)
	if ch.NoChange {
		pane.Notice = "Nothing changed, so nothing was saved."
	} else if pane.Selected != nil && pane.Selected.Rules != nil {
		pane.Selected.Rules.Saved = s.savedNotice(source, ch.Revision)
	}
	s.renderSourcesPane(w, pane)
}

// savedNotice is the notice after a save, with its Undo.
func (s *Server) savedNotice(source string, revision int) *extractSaved {
	n := &extractSaved{Message: fmt.Sprintf("Saved as version %d.", revision)}
	view, ok := s.extraction.View(source)
	if !ok {
		return n
	}
	if revision == 1 {
		n.UndoRemove = true
		return n
	}
	versions, _ := s.extraction.Versions(source)
	for _, v := range versions {
		if v.Revision == revision-1 {
			n.UndoVersion, n.UndoRestore = v.Revision, restoreJSON(view, v)
		}
	}
	return n
}

func (s *Server) handleExtractResetField(w http.ResponseWriter, r *http.Request) {
	source, ok := s.extractWrite(w, r, extraction.ActionReset)
	if !ok {
		return
	}
	rev, ok := formRevision(r)
	if !ok {
		formError(w, http.StatusBadRequest, "The form was incomplete. Reload the page.")
		return
	}
	field := chi.URLParam(r, "field")
	ch, err := s.extraction.ResetField(r.Context(), actorOf(r), source, rev, field)
	if err != nil {
		s.extractFail(w, err)
		return
	}
	s.finishExtract(w, r, extraction.ActionReset, ch, fmt.Sprintf("Removed the UI rule for %s. Saved as version %d.", field, ch.Revision))
}

// handleExtractResetAll removes every rule of a configured source, or
// deletes the stored rules of a source that left the config.
func (s *Server) handleExtractResetAll(w http.ResponseWriter, r *http.Request) {
	if !s.extractOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	if view, ok := s.extraction.View(source); ok && !view.Configured {
		extraction.Annotate(r.Context(), extraction.ActionDelete, source)
		ch, err := s.extraction.Delete(r.Context(), source)
		if err != nil {
			s.extractFail(w, err)
			return
		}
		extraction.Record(r.Context(), extraction.ActionDelete, ch)
		// The source leaves the list when it has no tokens either.
		pane := s.buildSourcesPaneTab(source, sourceTabTokens)
		if pane.Missing != "" {
			pane = s.buildSourcesPaneTab("", sourceTabTokens)
		}
		pane.Notice = "Deleted the extraction rules of " + source + "."
		s.renderSourcesPane(w, pane)
		return
	}
	source, ok := s.extractWrite(w, r, extraction.ActionReset)
	if !ok {
		return
	}
	rev, ok := formRevision(r)
	if !ok {
		formError(w, http.StatusBadRequest, "The form was incomplete. Reload the page.")
		return
	}
	ch, err := s.extraction.ResetAll(r.Context(), actorOf(r), source, rev)
	if err != nil {
		s.extractFail(w, err)
		return
	}
	s.finishExtract(w, r, extraction.ActionReset, ch, fmt.Sprintf("Removed the UI rules. Saved as version %d.", ch.Revision))
}

func (s *Server) handleExtractRestore(w http.ResponseWriter, r *http.Request) {
	source, ok := s.extractWrite(w, r, extraction.ActionRestore)
	if !ok {
		return
	}
	rev, ok := formRevision(r)
	version, err := strconv.Atoi(chi.URLParam(r, "revision"))
	if !ok || err != nil {
		formError(w, http.StatusBadRequest, "The form was incomplete. Reload the page.")
		return
	}
	ch, err := s.extraction.Restore(r.Context(), actorOf(r), source, rev, version)
	if err != nil {
		s.extractFail(w, err)
		return
	}
	s.finishExtract(w, r, extraction.ActionRestore, ch, fmt.Sprintf("Restored version %d as version %d. New events use these rules from the next request.", version, ch.Revision))
}

// ---- the preview fragment ----

type previewCell struct {
	Field string
	Value string
	Path  string
	Old   string
	// Changed: the value or where it comes from differs from the rules
	// in effect.
	Changed bool
	Miss    string
}

type previewRow struct {
	N       int
	Pasted  bool
	Label   string
	Error   string
	Changed bool
	Missed  bool
	Cells   []previewCell
	Tree    template.HTML
}

type previewFieldResult struct {
	Hits          []int  `json:"hits"`
	Matched       int    `json:"matched"`
	Total         int    `json:"total"`
	MatchedBefore int    `json:"matchedBefore"`
	TotalBefore   int    `json:"totalBefore"`
	Miss          string `json:"miss"`
	// Pasted is the pasted lines' count ("pasted: 1 of 2") when the
	// counts above are the stored events'.
	Pasted string `json:"pasted,omitempty"`
}

// previewResult is what the editor reads from the fragment.
type previewResult struct {
	OK      bool                          `json:"ok"`
	Message string                        `json:"message,omitempty"`
	Errors  []extraction.FieldError       `json:"errors"`
	Fields  map[string]previewFieldResult `json:"fields"`
	Sample  struct {
		To       string `json:"to"`
		Window   string `json:"window"`
		Count    int    `json:"count"`
		Repinned bool   `json:"repinned"`
	} `json:"sample"`
	Stored  int `json:"stored"`
	Pasted  int `json:"pasted"`
	Changed int `json:"changed"`
	Missed  int `json:"missed"`
}

type extractPreviewView struct {
	Result       string
	Fields       []string
	Rows         []previewRow
	SamplesError string
	Empty        string
	TooLarge     int
	PastedNotes  []string
	Stored       int
	Pasted       int
	Changed      int
	Missed       int
	// Rest is how many stored events the default view folds away.
	Rest     int
	ReadOnly bool
}

func cellValue(field, value string) string {
	if field == "timestamp" {
		if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
			return t.UTC().Format("15:04:05.000")
		}
	}
	return value
}

func missCell(field string) string {
	switch field {
	case "timestamp":
		return "ingest time (fallback)"
	case "level":
		return "info (fallback)"
	}
	return "empty"
}

func (s *Server) handleExtractPreview(w http.ResponseWriter, r *http.Request) {
	if !s.extractOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	r.Body = http.MaxBytesReader(w, r.Body, maxExtractPreviewForm)
	if err := r.ParseForm(); err != nil {
		if formTooLarge(err) {
			formError(w, http.StatusRequestEntityTooLarge, "The pasted events are too large to preview.")
		} else {
			formError(w, http.StatusBadRequest, "The form was not readable. Reload the page.")
		}
		return
	}
	fields, err := rulesForm(r)
	if err != nil {
		formError(w, http.StatusBadRequest, "The form was incomplete. Reload the page.")
		return
	}
	opts := extraction.PreviewOptions{Fields: fields}
	badVersion := false
	if v := r.PostFormValue("version"); v != "" {
		n, err := strconv.Atoi(v)
		// A version that isn't a number is answered as one that is no
		// longer kept, never as a preview of the current rules.
		badVersion = err != nil || n <= 0
		opts.Version, opts.Fields = n, nil
	}
	// lineOf is each pasted line's line in the textarea, which differs
	// from its position when the paste has blank lines.
	var lineOf []int
	for i, line := range strings.Split(r.PostFormValue("events"), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			opts.Lines = append(opts.Lines, line)
			lineOf = append(lineOf, i+1)
		}
	}
	if win := r.PostFormValue("sample_window"); win != "" {
		to, _ := time.Parse(time.RFC3339Nano, r.PostFormValue("sample_to"))
		opts.Pin = extraction.SamplePin{To: to, Window: win}
	}
	view := extractPreviewView{Fields: extraction.Fields, ReadOnly: opts.Version != 0}
	out := previewResult{Errors: []extraction.FieldError{}, Fields: map[string]previewFieldResult{}}
	var res extraction.PreviewResult
	if badVersion {
		err = extraction.ErrVersionNotFound
	} else {
		res, err = s.extraction.Preview(r.Context(), s.extractSampler, source, opts)
	}
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		var inv *extraction.InvalidError
		if errors.As(err, &inv) {
			// The editor shows each error under its input and keeps
			// the last preview.
			out.Errors = inv.Errors
		} else {
			status, msg := extractErrorMessage(err)
			if status == http.StatusInternalServerError {
				s.logger.Warn("ui: extraction rules preview", "source", source)
			}
			out.Message = msg
		}
		b, _ := json.Marshal(out)
		view.Result = string(b)
		s.renderHTML(w, "fragments/sources_extract_preview.html", view, http.StatusOK)
		return
	}
	out.OK = true
	if !res.Sample.To.IsZero() {
		out.Sample.To = res.Sample.To.UTC().Format(time.RFC3339Nano)
	}
	out.Sample.Window, out.Sample.Count, out.Sample.Repinned = res.Sample.Window, res.Sample.Count, res.Sample.Repinned
	for _, f := range res.Fields {
		// The counts are the stored events', so they compare with
		// "before"; the pasted lines' are their own line. With no
		// stored events the pasted lines are the sample.
		matched, total := f.Matched-f.PastedMatched, f.Total-f.PastedTotal
		pasted := ""
		if total == 0 {
			matched, total = f.PastedMatched, f.PastedTotal
		} else if f.PastedTotal > 0 {
			pasted = fmt.Sprintf("pasted: %d of %d", f.PastedMatched, f.PastedTotal)
		}
		fr := previewFieldResult{Matched: matched, Total: total, MatchedBefore: f.MatchedBefore, TotalBefore: f.TotalBefore, Pasted: pasted, Hits: []int{}}
		for _, p := range f.Paths {
			for len(fr.Hits) <= p.Stored {
				fr.Hits = append(fr.Hits, 0)
			}
			fr.Hits[p.Stored] = p.Hits
		}
		if miss := total - matched; miss > 0 {
			fr.Miss = missWords(f.Field, miss)
		}
		out.Fields[f.Field] = fr
	}
	view.SamplesError, view.TooLarge = res.SamplesError, res.TooLarge
	shown := 0
	for i, e := range res.Events {
		row := previewRow{N: i + 1, Pasted: e.Pasted, Error: e.Error, Changed: e.Changed, Missed: e.Missed}
		if e.Pasted {
			view.Pasted++
			row.Label = fmt.Sprintf("pasted %d", view.Pasted)
			if e.Error != "" {
				view.PastedNotes = append(view.PastedNotes, fmt.Sprintf("Line %d isn't a JSON object, so ingest would skip it.", lineOf[view.Pasted-1]))
			}
		} else {
			view.Stored++
			row.Label = fmt.Sprintf("%d · %s", view.Stored, e.Timestamp.UTC().Format("15:04:05"))
			if e.Changed {
				view.Changed++
			}
			if e.Missed {
				view.Missed++
			}
			if e.Changed || e.Missed || e.Error != "" {
				shown++
			}
		}
		picked := map[string]string{}
		for _, v := range e.Fields {
			cell := previewCell{Field: v.Field, Value: cellValue(v.Field, v.After), Path: v.Path, Changed: v.Changed}
			if v.Path == "" {
				cell.Miss = missCell(v.Field)
			} else {
				picked[v.Path] = v.Field
			}
			if v.Changed {
				cell.Old = cellValue(v.Field, v.Before)
				if v.PathBefore == "" {
					cell.Old = missCell(v.Field)
				}
			}
			row.Cells = append(row.Cells, cell)
		}
		if e.Error == "" {
			row.Tree = jsonTree(e.Raw, picked, !view.ReadOnly)
		}
		view.Rows = append(view.Rows, row)
	}
	view.Rest = view.Stored - shown
	if view.Stored == 0 && res.SamplesError == "" {
		view.Empty = "No events from this source in the last 7 days. Send some, then Refresh. Events stamped in the future or older than 7 days aren't sampled; paste lines below to try the rules on them."
	}
	out.Stored, out.Pasted, out.Changed, out.Missed = view.Stored, view.Pasted, view.Changed, view.Missed
	b, _ := json.Marshal(out)
	view.Result = string(b)
	s.renderHTML(w, "fragments/sources_extract_preview.html", view, http.StatusOK)
}

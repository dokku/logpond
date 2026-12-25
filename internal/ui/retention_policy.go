package ui

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/retention"
)

// #158: the Retention policy section of the Admin Overview tab. A
// settings table edited one row at a time: Edit opens a row, Review
// shows what the change does at the next pass, and the save asks for a
// confirm by degree. Reset to config is the one action over all rows.

func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/ui/admin/retention/policy", s.handleRetentionPolicy)
		r.Get("/ui/admin/retention/policy/preview", s.handleRetentionPolicyPreview)
		r.Put("/ui/admin/retention/policy/{field}", s.handleRetentionPolicySave)
		r.Delete("/ui/admin/retention/policy/{field}", s.handleRetentionPolicyRemove)
		r.Delete("/ui/admin/retention/policy", s.handleRetentionPolicyReset)
	})
	registerIcons(map[string]template.HTML{
		"lock":  lucide(`<rect width="18" height="11" x="3" y="11" rx="2" ry="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/>`),
		"check": lucide(`<path d="M20 6 9 17l-5-5"/>`),
	})
}

// retentionReviewLimit is how many of a review's actions the table
// shows; the API returns all of them.
const retentionReviewLimit = 50

// retentionPolicyView is the data of fragments/retention_policy.html.
type retentionPolicyView struct {
	Rows []retentionRowView
	// Editable is false when the server has no policy manager.
	Editable bool
	// CanReset shows Reset to config: some value is stored here.
	CanReset bool
	// Locked disables every Edit: a review is open.
	Locked  bool
	NoLimit bool
	// Saved shows the saved line; Refused the reason nothing was saved.
	Saved   bool
	Refused string
	// Unchanged shows that a reviewed value was already in effect.
	Unchanged bool
	Review    *retentionReviewView
	// ChangedBy is "" when the policy was never changed here.
	ChangedBy string
	Changed   relTime
	Interval  string
	Base      string
	// Focus names what takes focus after the swap: "review", "message",
	// "edit:<field>" for that row's Edit, or "".
	Focus string
}

type retentionUnit struct {
	Value, Label string
	Selected     bool
}

// retentionRowView is one row of the settings table.
type retentionRowView struct {
	Field string
	Label string
	// Value is the value in force as shown: "30d", "No limit", "yes".
	Value  string
	Source string // ui | default | file | env
	// ConfigKey is the key in config, EnvVar the env var that set it.
	ConfigKey  string
	EnvVar     string
	ConfigPath string
	// Ignored is true when a value stored here loses to config;
	// UIValue is that value as shown.
	Ignored bool
	UIValue string
	// CanEdit is true when config does not set the field.
	CanEdit bool
	// The editor's prefill.
	IsBool  bool
	Number  string
	Units   []retentionUnit
	NoLimit bool
	Checked bool
	// Review is set while this row's change is in review.
	Review *retentionRowReview
}

type retentionRowReview struct {
	From, To string
	// Changed is false when the value in force stays as it is.
	Changed bool
	// SourceFrom and SourceTo are set when the source changes.
	SourceFrom, SourceTo string
}

type retentionTile struct {
	Count string
	Sub   string
	Extra string
	Zero  bool
	Bad   bool
}

type retentionReviewAction struct {
	SegmentID string
	Window    string
	Size      string
	Action    string
}

// retentionReviewView is the data of fragments/retention_review.html.
type retentionReviewView struct {
	Reset   bool
	Field   string
	Heading string
	Lead    string
	// Again is true when a save came back for another review.
	Again bool

	Leaves, Archived, Lost retentionTile
	Nothing                bool
	Oldest                 string
	Anyway                 string
	Protected              string
	Actions                []retentionReviewAction
	More                   string
	EstimateAt             string
	Within                 string

	// What the save sends back.
	Value       string
	NoLimit     bool
	Degree      string
	Base        string
	GeneratedAt string

	SaveLabel    string
	ConfirmTitle string
	ConfirmText  string
	// CheckLabel is the checkbox of the acknowledge degree.
	CheckLabel  string
	DangerLabel string
}

// retentionPolicyState is what a handler adds to the plain section.
type retentionPolicyState struct {
	Saved   bool
	Refused string
	// Unchanged: a review was asked for a value already in effect.
	Unchanged bool
	Review    *retentionReviewState
}

// retentionReviewState is one change in review.
type retentionReviewState struct {
	Change  retention.Change
	Field   string // "" for a reset
	Reset   bool
	Preview retention.Preview
	Again   bool
}

func retentionShow(field, value string) string {
	switch {
	case field == retention.FieldArchiveBeforeDelete && value == "true":
		return "yes"
	case field == retention.FieldArchiveBeforeDelete:
		return "no"
	case value == "":
		return "No limit"
	}
	return value
}

func retentionSourceLabel(src retention.Source) string {
	switch src {
	case retention.SourceUI:
		return "set here"
	case retention.SourceFile:
		return "set in config file"
	case retention.SourceEnv:
		return "set in env var"
	}
	return "default"
}

func retentionSourcePlace(src retention.Source) string {
	if src == retention.SourceEnv {
		return "an env var"
	}
	return "the config file"
}

// splitRetentionValue splits "29d" into "29" and "d".
func splitRetentionValue(v string) (string, string) {
	i := 0
	for i < len(v) && v[i] >= '0' && v[i] <= '9' {
		i++
	}
	return v[:i], v[i:]
}

func retentionUnits(field, selected string) []retentionUnit {
	units := []retentionUnit{{Value: "h", Label: "hours"}, {Value: "d", Label: "days"}}
	if field == retention.FieldMaxSize {
		units = []retentionUnit{{Value: "MB", Label: "MB"}, {Value: "GB", Label: "GB"}}
	}
	found := false
	for i := range units {
		units[i].Selected = units[i].Value == selected
		found = found || units[i].Selected
	}
	if !found {
		units[len(units)-1].Selected = true
	}
	return units
}

func retentionSegments(n int) string { return plural(n, "segment", "segments") }

func retentionCount(c retention.Count) string {
	return fmt.Sprintf("%s (%s)", retentionSegments(c.Segments), humanBytes(c.Bytes))
}

// buildRetentionPolicy shapes the section from the merged policy.
func (s *Server) buildRetentionPolicy(st retentionPolicyState) retentionPolicyView {
	view := s.retentionNow()
	out := retentionPolicyView{
		Editable:  s.retentionPolicy != nil,
		NoLimit:   view.NoLimit,
		Saved:     st.Saved,
		Unchanged: st.Unchanged,
		Refused:   st.Refused,
		Interval:  retention.FormatInterval(view.Interval),
		Base:      view.Base,
	}
	if view.Interval <= 0 {
		out.Interval = retention.FormatInterval(retention.DefaultEvaluationInterval)
	}
	if !view.ChangedAt.IsZero() {
		out.ChangedBy = view.ChangedBy
		if out.ChangedBy == "" {
			out.ChangedBy = "unknown"
		}
		now := s.now().UTC()
		out.Changed = relativeTime(view.ChangedAt, now)
		if now.Sub(view.ChangedAt) < time.Minute {
			out.Changed.Text = "just now"
		}
	}
	changes := map[string]retention.FieldChange{}
	if st.Review != nil {
		out.Locked = true
		for _, c := range st.Review.Preview.Changes {
			changes[c.Field] = c
		}
	}
	for _, f := range view.Fields {
		row := retentionRowView{
			Field:      f.Field,
			Label:      retention.FieldLabel(f.Field),
			Value:      retentionShow(f.Field, f.Value),
			Source:     string(f.Source),
			ConfigKey:  "retention." + f.Field,
			EnvVar:     f.EnvVar,
			ConfigPath: view.ConfigPath,
			Ignored:    f.Ignored,
			IsBool:     f.Field == retention.FieldArchiveBeforeDelete,
			CanEdit:    out.Editable && (f.Source == retention.SourceUI || f.Source == retention.SourceDefault),
		}
		if f.UIValue != nil {
			out.CanReset = out.Editable
			row.UIValue = retentionShow(f.Field, *f.UIValue)
		}
		if row.IsBool {
			row.Checked = f.Value == "true"
		} else {
			unit := ""
			if f.Source == retention.SourceUI {
				row.Number, unit = splitRetentionValue(f.Value)
			}
			row.NoLimit = f.Value == ""
			row.Units = retentionUnits(f.Field, unit)
		}
		if c, ok := changes[f.Field]; ok {
			rr := &retentionRowReview{From: retentionShow(f.Field, c.From), To: retentionShow(f.Field, c.To), Changed: c.Effective}
			if c.Effective {
				to := retention.SourceDefault
				if c.UITo != nil {
					to = retention.SourceUI
				}
				if to != f.Source {
					rr.SourceFrom, rr.SourceTo = retentionSourceLabel(f.Source), retentionSourceLabel(to)
				}
			}
			row.Review = rr
		}
		out.Rows = append(out.Rows, row)
	}
	if st.Review != nil {
		out.Review = s.buildRetentionReview(view, st.Review)
		out.Focus = "review"
	} else if st.Saved || st.Unchanged || st.Refused != "" {
		out.Focus = "message"
	}
	return out
}

// buildRetentionReview shapes the panel under the table.
func (s *Server) buildRetentionReview(view retention.View, st *retentionReviewState) *retentionReviewView {
	p := st.Preview
	within := retention.FormatInterval(view.Interval)
	rv := &retentionReviewView{
		Reset:       st.Reset,
		Field:       st.Field,
		Again:       st.Again,
		Heading:     "What changes at the next pass",
		SaveLabel:   "Save policy",
		EstimateAt:  p.GeneratedAt.UTC().Format("15:04:05Z"),
		Within:      within,
		Degree:      p.Confirmation,
		Base:        p.Base,
		GeneratedAt: p.GeneratedAt.UTC().Format(time.RFC3339Nano),
	}
	if st.Reset {
		rv.Heading = "Reset to config: what changes at the next pass"
		rv.SaveLabel = "Reset to config"
		stored := 0
		var stays []string
		for _, f := range view.Fields {
			if f.UIValue != nil {
				stored++
			}
			if f.Source == retention.SourceFile || f.Source == retention.SourceEnv {
				stays = append(stays, fmt.Sprintf("%s stays %s from %s.", retention.FieldLabel(f.Field), retentionShow(f.Field, f.Value), retentionSourcePlace(f.Source)))
			}
		}
		rv.Lead = fmt.Sprintf("Removes the %s set here.", plural(stored, "value", "values"))
		if len(stays) > 0 {
			rv.Lead += " " + strings.Join(stays, " ")
		}
	} else {
		val := st.Change[st.Field]
		if val == nil {
			rv.NoLimit = true
		} else {
			rv.Value = *val
		}
		f := view.Field(st.Field)
		if f.Ignored && val == nil {
			rv.Lead = fmt.Sprintf("Removes the value %s set here, which is ignored. %s stays %s from %s.",
				retentionShow(f.Field, *f.UIValue), retention.FieldLabel(f.Field), retentionShow(f.Field, f.Value), retentionSourcePlace(f.Source))
		}
	}

	t := p.Totals
	rv.Leaves = retentionTile{Count: strconv.Itoa(t.Segments), Sub: "segments", Zero: t.Segments == 0}
	if t.Segments > 0 {
		rv.Leaves.Sub = "segments · " + humanBytes(t.Bytes)
	}
	rv.Archived = retentionTile{Count: strconv.Itoa(t.ArchivedFirst.Segments), Sub: "segments", Zero: t.ArchivedFirst.Segments == 0}
	if t.ArchivedFirst.Segments > 0 {
		rv.Archived.Sub = humanBytes(t.ArchivedFirst.Bytes)
	}
	if t.AlreadyArchived.Segments > 0 {
		rv.Archived.Extra = fmt.Sprintf("+ %d already archived", t.AlreadyArchived.Segments)
	}
	rv.Lost = retentionTile{Count: strconv.Itoa(t.NoArchiveCopy.Segments), Sub: "segments", Zero: t.NoArchiveCopy.Segments == 0, Bad: t.NoArchiveCopy.Segments > 0}
	if t.NoArchiveCopy.Segments > 0 {
		rv.Lost.Sub = humanBytes(t.NoArchiveCopy.Bytes)
	}

	later := p.ProtectedLater
	rv.Nothing = t.Segments == 0 && later.Segments == 0
	const stamp = "Jan 2 15:04"
	switch {
	case t.Segments == 0 || p.OldestLocalBefore == nil:
	case p.OldestLocalAfter == nil:
		rv.Oldest = "No sealed data is left on local disk."
	case !p.OldestLocalAfter.Equal(*p.OldestLocalBefore):
		rv.Oldest = fmt.Sprintf("Oldest data on local disk moves from %s to %s UTC.",
			p.OldestLocalBefore.UTC().Format(stamp), p.OldestLocalAfter.UTC().Format(stamp))
	}
	switch {
	case p.AlreadyPlanned > 0 && p.AlreadyPlanned < t.Segments:
		rv.Anyway = fmt.Sprintf("%d of these would be removed by the current policy at its next pass anyway.", p.AlreadyPlanned)
	case t.Segments > 0 && p.AlreadyPlanned == t.Segments && later.Segments == 0:
		rv.Anyway = "This change adds nothing to what the current policy removes."
	}
	if later.Segments > 0 {
		rv.Protected = fmt.Sprintf("%d more %s (%s) sealed in the last hour %s once their hour is up",
			later.Segments, pluralWord(later.Segments, "segment", "segments"), humanBytes(later.Bytes), pluralWord(later.Segments, "follows", "follow"))
		if later.NoArchiveCopy.Segments > 0 {
			rv.Protected += fmt.Sprintf(", %d with no archive copy", later.NoArchiveCopy.Segments)
		}
		rv.Protected += "."
	}

	window := s.segmentWindow
	if window <= 0 {
		window = time.Hour
	}
	for i, a := range p.Actions {
		if i == retentionReviewLimit {
			rv.More = fmt.Sprintf("Showing the %d oldest of %d. The API returns all of them.", retentionReviewLimit, len(p.Actions))
			break
		}
		end := a.WindowEnd.UTC()
		action := "delete"
		if a.Action == retention.ActionArchiveThenDelete {
			action = "archive, then delete"
		}
		rv.Actions = append(rv.Actions, retentionReviewAction{
			SegmentID: a.SegmentID,
			Window:    end.Add(-window).Format("Jan 2 15:04") + "-" + end.Format("15:04"),
			Size:      humanBytes(a.SizeBytes),
			Action:    action,
		})
	}

	// The confirm block, by degree.
	forGood := retention.Count{
		Segments: t.NoArchiveCopy.Segments + later.NoArchiveCopy.Segments,
		Bytes:    t.NoArchiveCopy.Bytes + later.NoArchiveCopy.Bytes,
	}
	when := fmt.Sprintf("At the next retention pass, within %s, Logpond", within)
	switch p.Confirmation {
	case retention.ConfirmConfirm:
		rv.ConfirmTitle = "Save this policy?"
		rv.DangerLabel = "Save policy"
		var parts []string
		if t.ArchivedFirst.Segments > 0 {
			to := ""
			if kind := s.ArchiveInfo().Kind; kind != "" && kind != "none" {
				to = " to " + kind
			}
			parts = append(parts, fmt.Sprintf("archives %s%s and then deletes them from local disk", retentionCount(t.ArchivedFirst), to))
		}
		if t.AlreadyArchived.Segments > 0 {
			parts = append(parts, fmt.Sprintf("deletes the local copy of %s that are already archived", retentionCount(t.AlreadyArchived)))
		}
		if len(parts) > 0 {
			rv.ConfirmText = when + " " + strings.Join(parts, ", and ") + "."
		}
		if later.Segments > 0 {
			rv.ConfirmText = strings.TrimSpace(rv.ConfirmText + " " + rv.Protected)
		}
		rv.ConfirmText += " You can rehydrate them later."
	case retention.ConfirmAcknowledge:
		rv.ConfirmTitle = "Save this policy and delete data for good?"
		rv.DangerLabel = "Delete and save policy"
		turningOff := false
		for _, c := range p.Changes {
			if c.Field == retention.FieldArchiveBeforeDelete && c.Effective && c.To == "false" {
				turningOff = true
			}
		}
		why := "Nothing is archived first."
		switch {
		case turningOff:
			why = "Archive before delete is being turned off, so later passes also delete without archiving."
		case !view.ArchiveBeforeDelete():
			why = "Archive before delete is off, so nothing is archived first."
		case s.ArchiveInfo().Kind == "" || s.ArchiveInfo().Kind == "none":
			why = "No archive backend is configured, so nothing is archived first."
		}
		switch {
		case forGood.Segments == 0:
			rv.ConfirmText = "Archive before delete is being turned off, so later passes delete segments without archiving them. This can't be undone."
			rv.CheckLabel = "I understand later passes delete segments without archiving them"
		case t.NoArchiveCopy.Segments == 0:
			rv.ConfirmText = fmt.Sprintf("Once their hour is up, Logpond deletes %s sealed in the last hour with no archive copy. %s This can't be undone.", retentionCount(forGood), why)
		default:
			rv.ConfirmText = fmt.Sprintf("%s deletes %s with no archive copy. %s This can't be undone.", when, retentionCount(t.NoArchiveCopy), why)
			if later.NoArchiveCopy.Segments > 0 {
				rv.ConfirmText = fmt.Sprintf("%s deletes %s with no archive copy, and %d more follow once their hour is up. %s This can't be undone.",
					when, retentionCount(t.NoArchiveCopy), later.NoArchiveCopy.Segments, why)
			}
		}
		if forGood.Segments > 0 {
			verb := "will be deleted for good"
			rv.CheckLabel = fmt.Sprintf("I understand %s %s", retentionCount(forGood), verb)
		}
	}
	return rv
}

// pluralWord picks the word alone, where plural prefixes the count.
func pluralWord(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func (s *Server) renderRetentionPolicy(w http.ResponseWriter, st retentionPolicyState) {
	s.renderHTML(w, "fragments/retention_policy.html", s.buildRetentionPolicy(st), http.StatusOK)
}

func (s *Server) retentionPolicyReady(w http.ResponseWriter) bool {
	if s.retentionPolicy == nil {
		http.Error(w, "The retention policy can't be changed here.", http.StatusServiceUnavailable)
		return false
	}
	return true
}

func retentionFieldKnown(field string) bool {
	for _, f := range retention.Fields {
		if f == field {
			return true
		}
	}
	return false
}

// retentionFormChange reads one field's proposed value from the form:
// no_limit removes the stored value; otherwise value and unit join
// into the config syntax ("29" and "d"; a full "29d" with no unit also
// works). archive_before_delete is its checkbox: absent means false.
func retentionFormChange(r *http.Request, field string) retention.Change {
	if r.FormValue("no_limit") != "" {
		return retention.Change{field: nil}
	}
	val := strings.TrimSpace(r.FormValue("value")) + r.FormValue("unit")
	if field == retention.FieldArchiveBeforeDelete && val == "" {
		val = "false"
	}
	return retention.Change{field: &val}
}

// retentionRefusal is the sentence after "Nothing was saved." for a
// field config now sets.
func retentionRefusal(c *retention.ConflictError) string {
	return fmt.Sprintf("%s is now set in %s, so it can't be changed here.", retention.FieldLabel(c.Field), retentionSourcePlace(c.Source))
}

// handleRetentionPolicy renders the plain section: Back and Cancel
// from a review. focus names the row whose Edit takes focus.
func (s *Server) handleRetentionPolicy(w http.ResponseWriter, r *http.Request) {
	view := s.buildRetentionPolicy(retentionPolicyState{})
	if f := r.URL.Query().Get("focus"); retentionFieldKnown(f) {
		view.Focus = "edit:" + f
	}
	s.renderHTML(w, "fragments/retention_policy.html", view, http.StatusOK)
}

// handleRetentionPolicyPreview renders the section with one change in
// review. A value the row's own check missed answers 400 with its
// sentence, which the section's error line shows.
func (s *Server) handleRetentionPolicyPreview(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.retentionPolicyReady(w) {
		return
	}
	st := &retentionReviewState{}
	if r.FormValue("reset") != "" {
		st.Reset = true
		st.Change = retention.ResetChange()
	} else {
		st.Field = r.FormValue("field")
		if !retentionFieldKnown(st.Field) {
			http.Error(w, "Unknown retention field.", http.StatusBadRequest)
			return
		}
		st.Change = retentionFormChange(r, st.Field)
	}
	p, err := s.retentionPolicy.Preview(r.Context(), st.Change)
	if err != nil {
		s.retentionPolicyFailed(w, r, err, st)
		return
	}
	if len(p.Changes) == 0 {
		// The value is the one already in effect: there is nothing to
		// review or save.
		s.renderRetentionPolicy(w, retentionPolicyState{Unchanged: true})
		return
	}
	st.Preview = p
	s.renderRetentionPolicy(w, retentionPolicyState{Review: st})
}

// retentionPolicyFailed answers a Preview or Apply error. A conflict
// and a review that no longer holds answer 200 with the refreshed
// section, since the section's error line would show any 4xx body as
// text; both are marked as failures in the audit log with the API's
// error code.
func (s *Server) retentionPolicyFailed(w http.ResponseWriter, r *http.Request, err error, st *retentionReviewState) {
	var invalid *retention.InvalidValueError
	var conflict *retention.ConflictError
	var confirm *retention.ConfirmationRequiredError
	switch {
	case errors.As(err, &invalid):
		http.Error(w, invalid.Message, http.StatusBadRequest)
	case errors.As(err, &conflict):
		audit.Fail(r.Context(), "retention_conflict")
		s.renderRetentionPolicy(w, retentionPolicyState{Refused: retentionRefusal(conflict)})
	case errors.As(err, &confirm):
		audit.Fail(r.Context(), "confirmation_required")
		st.Preview = confirm.Preview
		st.Again = confirm.Stale
		s.renderRetentionPolicy(w, retentionPolicyState{Review: st})
	default:
		s.logger.Error("retention policy", "err", err)
		http.Error(w, "Couldn't save the policy. Try again.", http.StatusInternalServerError)
	}
}

// retentionReviewed reads what the review form says was reviewed. A
// save can't go through without all three, so confirm alone never
// saves.
func retentionReviewed(r *http.Request) (retention.Reviewed, bool) {
	rv := retention.Reviewed{Degree: r.FormValue("degree"), Base: r.FormValue("base")}
	if !retention.ValidDegree(rv.Degree) || rv.Base == "" {
		return rv, false
	}
	at, err := time.Parse(time.RFC3339Nano, r.FormValue("generated_at"))
	if err != nil {
		return rv, false
	}
	rv.At = at
	return rv, true
}

const retentionReviewMissing = "Review the change before saving it."

func (s *Server) applyRetentionPolicy(w http.ResponseWriter, r *http.Request, st *retentionReviewState, confirm bool, reviewed retention.Reviewed) {
	ctx := r.Context()
	saved, err := s.retentionPolicy.Apply(ctx, st.Change, confirm, reviewed, audit.ActorFrom(ctx).Name)
	if err != nil {
		s.retentionPolicyFailed(w, r, err, st)
		return
	}
	p := saved.Preview
	if len(saved.Written) == 0 {
		// No stored row changed, so there is nothing to record.
		audit.Skip(ctx)
	}
	audit.SetChange(ctx, retention.AuditPolicy(saved.Before), retention.AuditPolicy(saved.After))
	details := map[string]any{"preview": retention.AuditPreview(p), "reviewed_degree": reviewed.Degree}
	if confirm {
		details["confirmed"] = true
	}
	audit.Annotate(ctx, "", audit.Target{}, details)
	s.renderRetentionPolicy(w, retentionPolicyState{Saved: true})
}

func (s *Server) handleRetentionPolicySave(w http.ResponseWriter, r *http.Request) {
	field := chi.URLParam(r, "field")
	audit.Annotate(r.Context(), "retention.policy.update", audit.Target{Type: "retention_policy", ID: field}, nil)
	if !s.retentionPolicyReady(w) {
		return
	}
	if !retentionFieldKnown(field) {
		http.Error(w, "Unknown retention field.", http.StatusBadRequest)
		return
	}
	reviewed, ok := retentionReviewed(r)
	if !ok {
		http.Error(w, retentionReviewMissing, http.StatusBadRequest)
		return
	}
	st := &retentionReviewState{Field: field, Change: retentionFormChange(r, field)}
	s.applyRetentionPolicy(w, r, st, r.FormValue("confirm") == "true", reviewed)
}

// handleRetentionPolicyRemove removes a stored value config overrides.
// It can only loosen what is stored, so the handler sets the reviewed
// degree to none itself; a base that moved shows the review instead.
func (s *Server) handleRetentionPolicyRemove(w http.ResponseWriter, r *http.Request) {
	field := chi.URLParam(r, "field")
	audit.Annotate(r.Context(), "retention.policy.update", audit.Target{Type: "retention_policy", ID: field}, nil)
	if !s.retentionPolicyReady(w) {
		return
	}
	if !retentionFieldKnown(field) {
		http.Error(w, "Unknown retention field.", http.StatusBadRequest)
		return
	}
	base := r.FormValue("base")
	if base == "" {
		http.Error(w, retentionReviewMissing, http.StatusBadRequest)
		return
	}
	st := &retentionReviewState{Field: field, Change: retention.Change{field: nil}}
	s.applyRetentionPolicy(w, r, st, false, retention.Reviewed{Degree: retention.ConfirmNone, Base: base})
}

func (s *Server) handleRetentionPolicyReset(w http.ResponseWriter, r *http.Request) {
	audit.Annotate(r.Context(), "retention.policy.reset", audit.Target{Type: "retention_policy"}, nil)
	if !s.retentionPolicyReady(w) {
		return
	}
	reviewed, ok := retentionReviewed(r)
	if !ok {
		http.Error(w, retentionReviewMissing, http.StatusBadRequest)
		return
	}
	st := &retentionReviewState{Reset: true, Change: retention.ResetChange()}
	s.applyRetentionPolicy(w, r, st, r.FormValue("confirm") == "true", reviewed)
}

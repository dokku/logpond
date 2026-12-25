package retention

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
)

// #158: the retention policy has two sources. max_age, max_size and
// archive_before_delete can be set in config or stored in the catalog
// from the Admin page and the API; config wins per field. The Manager
// owns that merge, hands the effective policy to the Evaluator, and
// previews what a change would archive and delete.

// Fields of the policy the Admin page and the API can set.
const (
	FieldMaxAge              = catalog.RetentionFieldMaxAge
	FieldMaxSize             = catalog.RetentionFieldMaxSize
	FieldArchiveBeforeDelete = catalog.RetentionFieldArchiveBeforeDelete
)

// Fields lists the policy fields in display order.
var Fields = []string{FieldMaxAge, FieldMaxSize, FieldArchiveBeforeDelete}

// Source says where a field's effective value comes from.
type Source string

const (
	SourceFile    Source = "file"
	SourceEnv     Source = "env"
	SourceUI      Source = "ui"
	SourceDefault Source = "default"
)

// Confirmation degrees a save can need, in rising order.
const (
	ConfirmNone        = "none"
	ConfirmConfirm     = "confirm"
	ConfirmAcknowledge = "acknowledge"
)

// ReviewMaxAge is how old a reviewed preview may be when it is saved
// from the Admin page; an older one is reviewed again.
const ReviewMaxAge = 10 * time.Minute

// Limits on values set from the Admin page and the API. Config keeps
// its own, wider syntax.
const (
	MinMaxAge  = time.Hour
	MaxMaxAge  = 3650 * 24 * time.Hour
	MinMaxSize = int64(100) << 20
	maxSizeGB  = 999999
)

// NoLimitWarning is logged at startup, and returned by a reload, when
// an archive backend is active, archive_before_delete is on and no
// limit is set anywhere. It replaces the startup error config had.
const NoLimitWarning = "retention: no max_age or max_size is set in config or from the Admin page; nothing is archived or deleted"

var (
	ageRe  = regexp.MustCompile(`^[1-9][0-9]{0,5}(h|d)$`)
	sizeRe = regexp.MustCompile(`^[1-9][0-9]{0,5}(MB|GB)$`)
	// Past six digits a value gets the cap's message, and a plain zero
	// the floor's, each only with the field's own units.
	ageDigitsRe  = regexp.MustCompile(`^[1-9][0-9]{6,}(h|d)$`)
	sizeDigitsRe = regexp.MustCompile(`^[1-9][0-9]{6,}(MB|GB)$`)
	ageZeroRe    = regexp.MustCompile(`^0(h|d)$`)
	sizeZeroRe   = regexp.MustCompile(`^0(MB|GB)$`)
)

const (
	ageFloorMessage  = "Max age must be at least 1 hour. To keep data until the disk size limit, choose No limit."
	sizeFloorMessage = "Max disk size must be at least 100MB."
)

// InvalidValueError is a value the Admin page and the API don't take.
type InvalidValueError struct {
	Field   string
	Message string
}

func (e *InvalidValueError) Error() string { return e.Message }

// ConflictError is a write to a field config sets.
type ConflictError struct {
	Field  string
	Source Source
	EnvVar string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("%s is set in %s, so it can't be changed here", FieldLabel(e.Field), sourcePlace(e.Source))
}

// ConfirmationRequiredError is a save that needs a confirmation it did
// not carry, or whose review no longer holds. Preview is current.
type ConfirmationRequiredError struct {
	Preview Preview
	// Stale is true when the save was reviewed and the review no longer
	// holds: the policy changed, the degree rose or the review is old.
	Stale bool
}

func (e *ConfirmationRequiredError) Error() string {
	return "this change archives or deletes segments, or turns archiving off; confirm it"
}

// FieldLabel is the field's name on the Admin page.
func FieldLabel(field string) string {
	switch field {
	case FieldMaxAge:
		return "Max age"
	case FieldMaxSize:
		return "Max disk size"
	case FieldArchiveBeforeDelete:
		return "Archive before delete"
	}
	return field
}

func sourcePlace(s Source) string {
	if s == SourceEnv {
		return "an env var"
	}
	return "the config file"
}

// EnvVar is the env var that sets field.
func EnvVar(field string) string {
	switch field {
	case FieldMaxAge:
		return config.EnvRetentionMaxAge
	case FieldMaxSize:
		return config.EnvRetentionMaxSize
	case FieldArchiveBeforeDelete:
		return config.EnvRetentionArchiveBeforeDelete
	}
	return ""
}

// ValidateValue checks a value for field as the Admin page and the API
// take it: whole hours or days, whole MB or GB, or true/false, inside
// the floors and caps.
func ValidateValue(field, value string) error {
	bad := func(msg string) error { return &InvalidValueError{Field: field, Message: msg} }
	switch field {
	case FieldMaxAge:
		if ageDigitsRe.MatchString(value) {
			return bad("Max age must be at most 3650 days.")
		}
		if ageZeroRe.MatchString(value) {
			return bad(ageFloorMessage)
		}
		if !ageRe.MatchString(value) {
			return bad("Max age must be a whole number of hours or days, such as 12h or 30d.")
		}
		d, err := config.ParseDuration(value)
		if err != nil {
			return bad("Max age must be a whole number of hours or days, such as 12h or 30d.")
		}
		if d < MinMaxAge {
			return bad(ageFloorMessage)
		}
		if d > MaxMaxAge {
			return bad("Max age must be at most 3650 days.")
		}
	case FieldMaxSize:
		if sizeDigitsRe.MatchString(value) {
			return bad("Max disk size must be at most 999999GB.")
		}
		if sizeZeroRe.MatchString(value) {
			return bad(sizeFloorMessage)
		}
		if !sizeRe.MatchString(value) {
			return bad("Max disk size must be a whole number of MB or GB, such as 500MB or 20GB.")
		}
		n, err := config.ParseSize(value)
		if err != nil {
			return bad("Max disk size must be a whole number of MB or GB, such as 500MB or 20GB.")
		}
		if n < MinMaxSize {
			return bad(sizeFloorMessage)
		}
		if n > int64(maxSizeGB)<<30 {
			return bad("Max disk size must be at most 999999GB.")
		}
	case FieldArchiveBeforeDelete:
		if value != "true" && value != "false" {
			return bad("Archive before delete must be true or false.")
		}
	default:
		return bad("Unknown retention field " + strconv.Quote(field) + ".")
	}
	return nil
}

// ConfigLayer is the config side of the merge.
type ConfigLayer struct {
	// MaxAge and MaxSize are in config syntax, "" when unset.
	MaxAge, MaxSize     string
	ArchiveBeforeDelete bool
	// The sources are SourceFile, SourceEnv or "" when config does not
	// set the field.
	MaxAgeSource, MaxSizeSource, ArchiveBeforeDeleteSource Source
	// Interval is how often scheduled passes run; config only.
	Interval time.Duration
	// Path is the config file loaded, "" when none.
	Path string
}

func (l ConfigLayer) source(field string) Source {
	switch field {
	case FieldMaxAge:
		return l.MaxAgeSource
	case FieldMaxSize:
		return l.MaxSizeSource
	case FieldArchiveBeforeDelete:
		return l.ArchiveBeforeDeleteSource
	}
	return ""
}

func (l ConfigLayer) value(field string) string {
	switch field {
	case FieldMaxAge:
		return l.MaxAge
	case FieldMaxSize:
		return l.MaxSize
	case FieldArchiveBeforeDelete:
		return strconv.FormatBool(l.ArchiveBeforeDelete)
	}
	return ""
}

// FieldView is one field of the merged policy.
type FieldView struct {
	Field string
	// Value is the effective value in config syntax: "" is no limit,
	// and archive_before_delete is "true" or "false". A config value
	// keeps the config's own string.
	Value  string
	Source Source
	// UIValue is the stored value, nil when none.
	UIValue *string
	// Ignored is true when a value is stored and config wins.
	Ignored bool
	// EnvVar names the env var when Source is SourceEnv.
	EnvVar string
}

// View is the merged policy as the Admin page and the API show it.
type View struct {
	Fields     []FieldView
	Interval   time.Duration
	ConfigPath string
	// ChangedBy and ChangedAt are the last change made from the Admin
	// page or the API; ChangedAt is zero when there was none.
	ChangedBy string
	ChangedAt time.Time
	// NoLimit is true when neither limit is set anywhere.
	NoLimit bool
	// Base identifies the effective values and their sources; a review
	// is saved only against the Base it was made on.
	Base string
}

// Field returns the view of one field.
func (v View) Field(name string) FieldView {
	for _, f := range v.Fields {
		if f.Field == name {
			return f
		}
	}
	return FieldView{Field: name}
}

// ArchiveBeforeDelete is the effective archive_before_delete.
func (v View) ArchiveBeforeDelete() bool { return v.Field(FieldArchiveBeforeDelete).Value == "true" }

// Change sets or removes stored values: field -> new value, nil
// removes it. A field not in the map is left as stored.
type Change map[string]*string

// ResetChange removes every stored value.
func ResetChange() Change {
	return Change{FieldMaxAge: nil, FieldMaxSize: nil, FieldArchiveBeforeDelete: nil}
}

// Reviewed is what the Admin page reviewed before a save. The zero
// value means nothing was reviewed, as for the API.
type Reviewed struct {
	Degree string
	Base   string
	At     time.Time
}

// Count is a number of segments and their bytes.
type Count struct {
	Segments int   `json:"segments"`
	Bytes    int64 `json:"bytes"`
}

func (c *Count) add(a Action) {
	c.Segments++
	c.Bytes += a.SizeBytes
}

// Totals splits a set of actions by what becomes of the data.
type Totals struct {
	Count
	// ArchivedFirst is archive_then_delete.
	ArchivedFirst Count `json:"archived_first"`
	// AlreadyArchived is a delete that leaves an archive copy.
	AlreadyArchived Count `json:"already_archived"`
	// NoArchiveCopy is a delete that leaves nothing.
	NoArchiveCopy Count `json:"no_archive_copy"`
}

func (t *Totals) add(a Action) {
	t.Count.add(a)
	switch {
	case a.Action == ActionArchiveThenDelete:
		t.ArchivedFirst.add(a)
	case lost(a):
		t.NoArchiveCopy.add(a)
	default:
		t.AlreadyArchived.add(a)
	}
}

// ProtectedLater counts segments sealed in the last hour that follow
// once their hour is up.
type ProtectedLater struct {
	Count
	NoArchiveCopy Count `json:"no_archive_copy"`
}

// FieldChange is one field a change touches.
type FieldChange struct {
	Field string `json:"field"`
	// From and To are effective values.
	From string `json:"from"`
	To   string `json:"to"`
	// Effective is false when only a stored value is set or removed
	// and the effective value stays.
	Effective bool `json:"effective"`
	// UIFrom and UITo are the stored values, nil when none.
	UIFrom *string `json:"ui_from"`
	UITo   *string `json:"ui_to"`
}

// Preview is what a change would do, from the catalog alone.
type Preview struct {
	Changes   []FieldChange `json:"changes"`
	Evaluated int           `json:"evaluated"`
	// Totals is the proposed policy's whole next pass.
	Totals Totals `json:"totals"`
	// Added is the part of it the current policy would not do.
	Added Totals `json:"added"`
	// AlreadyPlanned is how many of the actions the current policy
	// takes too.
	AlreadyPlanned int            `json:"already_planned"`
	ProtectedLater ProtectedLater `json:"protected_later"`
	// OldestLocalBefore and OldestLocalAfter are the earliest window on
	// local disk now and after the next pass; nil when there is none.
	OldestLocalBefore *time.Time `json:"oldest_local_before"`
	OldestLocalAfter  *time.Time `json:"oldest_local_after"`
	Confirmation      string     `json:"confirmation"`
	Base              string     `json:"base"`
	Actions           []Action   `json:"actions"`
	GeneratedAt       time.Time  `json:"generated_at"`
}

func lost(a Action) bool { return a.Action == ActionDelete && a.NextState == catalog.StateLost }

// worse reports whether action b is worse for the data than a: a plain
// delete where a archived first.
func worse(a, b Action) bool {
	return a.Action == ActionArchiveThenDelete && b.Action == ActionDelete
}

func degreeRank(d string) int {
	switch d {
	case ConfirmConfirm:
		return 1
	case ConfirmAcknowledge:
		return 2
	}
	return 0
}

// ValidDegree reports whether d names a degree.
func ValidDegree(d string) bool {
	return d == ConfirmNone || d == ConfirmConfirm || d == ConfirmAcknowledge
}

// stored is one field's row as held in memory.
type stored struct {
	value *string
	at    time.Time
	by    string
}

// mstate is everything the manager derives a view from.
type mstate struct {
	cfg    ConfigLayer
	rows   map[string]stored
	view   View
	policy Policy
}

// ManagerOptions configures BuildManager.
type ManagerOptions struct {
	Catalog *catalog.Catalog
	Config  ConfigLayer
}

// Manager owns the merged retention policy.
type Manager struct {
	cat  *catalog.Catalog
	eval *Evaluator

	// mu serialises SetConfig and Apply across the catalog write and
	// the policy swap. Callers that also hold the reloader's lock take
	// it first; the manager never takes the reloader's.
	mu    sync.Mutex
	state atomic.Pointer[mstate]
	// invalid lists stored values dropped at startup, for the log.
	invalid []string
}

// BuildManager loads the stored values, merges them with config and
// builds the evaluator from the merged policy, so the evaluator never
// runs with a config-only policy. evalOpts' policy fields are replaced.
func BuildManager(ctx context.Context, opts ManagerOptions, evalOpts Options) (*Manager, *Evaluator, error) {
	if opts.Catalog == nil {
		return nil, nil, errors.New("retention: Catalog is required")
	}
	m := &Manager{cat: opts.Catalog}
	list, err := opts.Catalog.ListRetentionSettings(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows := map[string]stored{}
	for _, r := range list {
		row := stored{at: r.UpdatedAt, by: r.UpdatedBy}
		if r.Value.Valid {
			if err := ValidateValue(r.Field, r.Value.String); err != nil {
				// Never a startup error: the value reads as absent.
				m.invalid = append(m.invalid, fmt.Sprintf("retention: ignoring the stored %s value %q from the Admin page: %v", r.Field, r.Value.String, err))
			} else {
				v := r.Value.String
				row.value = &v
			}
		}
		rows[r.Field] = row
	}
	st := merge(opts.Config, rows)
	m.state.Store(st)
	evalOpts.Catalog = opts.Catalog
	evalOpts.MaxAge = st.policy.MaxAge
	evalOpts.MaxSize = st.policy.MaxSize
	evalOpts.ArchiveBeforeDelete = st.policy.ArchiveBeforeDelete
	evalOpts.EvaluationInterval = st.policy.Interval
	eval, err := New(evalOpts)
	if err != nil {
		return nil, nil, err
	}
	m.eval = eval
	return m, eval, nil
}

// merge builds the view and the policy from config and the stored rows.
func merge(cfg ConfigLayer, rows map[string]stored) *mstate {
	st := &mstate{cfg: cfg, rows: rows}
	v := View{Interval: cfg.Interval, ConfigPath: cfg.Path}
	for _, field := range Fields {
		fv := FieldView{Field: field}
		row := rows[field]
		if row.value != nil {
			val := *row.value
			fv.UIValue = &val
		}
		switch src := cfg.source(field); {
		case src != "":
			fv.Value, fv.Source = cfg.value(field), src
			fv.Ignored = fv.UIValue != nil
			if src == SourceEnv {
				fv.EnvVar = EnvVar(field)
			}
		case fv.UIValue != nil:
			fv.Value, fv.Source = *fv.UIValue, SourceUI
		default:
			fv.Source = SourceDefault
			if field == FieldArchiveBeforeDelete {
				fv.Value = "true"
			}
		}
		v.Fields = append(v.Fields, fv)
		if row.at.After(v.ChangedAt) {
			v.ChangedAt, v.ChangedBy = row.at, row.by
		}
	}
	p := Policy{Interval: cfg.Interval}
	// The strings were validated when they were loaded or stored; one
	// that does not parse reads as unset.
	if d, err := config.ParseDuration(v.Field(FieldMaxAge).Value); err == nil && d > 0 {
		p.MaxAge = d
	}
	if n, err := config.ParseSize(v.Field(FieldMaxSize).Value); err == nil && n > 0 {
		p.MaxSize = n
	}
	p.ArchiveBeforeDelete = v.ArchiveBeforeDelete()
	v.NoLimit = !p.Configured()
	h := sha256.New()
	for _, f := range v.Fields {
		fmt.Fprintf(h, "%s=%s|%s;", f.Field, f.Value, f.Source)
	}
	v.Base = hex.EncodeToString(h.Sum(nil))[:16]
	st.view, st.policy = v, p.normalized()
	return st
}

// View returns the merged policy.
func (m *Manager) View() View { return m.state.Load().view }

// SetConfig replaces the config side, on a reload. It merges from the
// stored values held in memory, so it cannot fail.
func (m *Manager) SetConfig(cfg ConfigLayer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := merge(cfg, m.state.Load().rows)
	m.state.Store(st)
	m.eval.SetPolicy(st.policy)
}

// noLimitWarns reports whether st is the case NoLimitWarning is for.
func (m *Manager) noLimitWarns(st *mstate) bool {
	return m.eval.BackendActive() && st.policy.ArchiveBeforeDelete && !st.policy.Configured()
}

// Describe says what a reload to cfg would change about where values
// come from, without changing anything: a stored value that starts to
// apply because config no longer sets its field, one that stops
// applying, and the policy ending up with no limit.
func (m *Manager) Describe(cfg ConfigLayer) []string {
	cur := m.state.Load()
	next := merge(cfg, cur.rows)
	var out []string
	for _, field := range Fields {
		row := cur.rows[field]
		if row.value == nil {
			continue
		}
		was, is := cur.cfg.source(field) != "", cfg.source(field) != ""
		switch {
		case was && !is:
			out = append(out, fmt.Sprintf("retention.%s is no longer set in config; the value %s set from the Admin page applies from the next pass", field, *row.value))
		case !was && is:
			out = append(out, fmt.Sprintf("retention.%s is now set in config; the value set from the Admin page is ignored", field))
		}
	}
	if m.noLimitWarns(next) && !m.noLimitWarns(cur) {
		out = append(out, NoLimitWarning)
	}
	return out
}

// StartupLines are the lines logged once at startup: the effective
// policy with each field's source, and a warning for each stored value
// that is invalid or ignored and for a policy with no limit.
func (m *Manager) StartupLines() (info string, warnings []string) {
	st := m.state.Load()
	var parts []string
	for _, f := range st.view.Fields {
		val := f.Value
		if val == "" {
			val = "no limit"
		}
		parts = append(parts, fmt.Sprintf("%s=%s (%s)", f.Field, val, f.Source))
	}
	info = "retention policy: " + strings.Join(parts, ", ")
	warnings = append(warnings, m.invalid...)
	for _, f := range st.view.Fields {
		if f.Ignored {
			warnings = append(warnings, fmt.Sprintf("retention.%s is set in config; the value %s set from the Admin page is ignored", f.Field, *f.UIValue))
		}
	}
	if m.noLimitWarns(st) {
		warnings = append(warnings, NoLimitWarning)
	}
	return info, warnings
}

// propose validates ch against st and returns the rows it would leave.
func propose(st *mstate, ch Change) (map[string]stored, error) {
	rows := make(map[string]stored, len(st.rows))
	for k, v := range st.rows {
		rows[k] = v
	}
	for _, field := range Fields {
		val, ok := ch[field]
		if !ok {
			continue
		}
		if val != nil {
			if err := ValidateValue(field, *val); err != nil {
				return nil, err
			}
			// Sending back a stored value config overrides changes
			// nothing, so a whole-set write may carry it.
			if src := st.cfg.source(field); src != "" && !sameValue(val, st.rows[field].value) {
				e := &ConflictError{Field: field, Source: src}
				if src == SourceEnv {
					e.EnvVar = EnvVar(field)
				}
				return nil, e
			}
		}
		row := rows[field]
		row.value = val
		rows[field] = row
	}
	for field := range ch {
		if field != FieldMaxAge && field != FieldMaxSize && field != FieldArchiveBeforeDelete {
			return nil, &InvalidValueError{Field: field, Message: "Unknown retention field " + strconv.Quote(field) + "."}
		}
	}
	return rows, nil
}

func sameValue(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// Preview computes what ch would do, changing nothing.
func (m *Manager) Preview(ctx context.Context, ch Change) (Preview, error) {
	st := m.state.Load()
	rows, err := propose(st, ch)
	if err != nil {
		return Preview{}, err
	}
	return m.preview(ctx, st, merge(st.cfg, rows))
}

func (m *Manager) preview(ctx context.Context, cur, next *mstate) (Preview, error) {
	segs, now, err := m.eval.ListForPlan(ctx)
	if err != nil {
		return Preview{}, err
	}
	p := Preview{Base: cur.view.Base, GeneratedAt: now, Confirmation: ConfirmNone, Changes: []FieldChange{}, Actions: []Action{}}
	for _, field := range Fields {
		a, b := cur.view.Field(field), next.view.Field(field)
		if a.Value == b.Value && sameValue(a.UIValue, b.UIValue) {
			continue
		}
		p.Changes = append(p.Changes, FieldChange{Field: field, From: a.Value, To: b.Value, Effective: a.Value != b.Value, UIFrom: a.UIValue, UITo: b.UIValue})
	}

	// Four plans from one read (#158): each policy's next pass, and
	// what follows it once the protected hour is up, planned over what
	// that pass leaves.
	ids := func(r Result) map[string]bool {
		out := make(map[string]bool, len(r.Actions))
		for _, a := range r.Actions {
			out[a.SegmentID] = true
		}
		return out
	}
	byID := func(rs ...Result) map[string]Action {
		out := map[string]Action{}
		for _, r := range rs {
			for _, a := range r.Actions {
				out[a.SegmentID] = a
			}
		}
		return out
	}
	curNext := m.eval.PlanSegments(segs, now, cur.policy, PlanOptions{})
	nextNext := m.eval.PlanSegments(segs, now, next.policy, PlanOptions{})
	curLater := m.eval.PlanSegments(segs, now, cur.policy, PlanOptions{IgnoreProtected: true, Exclude: ids(curNext)})
	nextLater := m.eval.PlanSegments(segs, now, next.policy, PlanOptions{IgnoreProtected: true, Exclude: ids(nextNext)})

	p.Evaluated = nextNext.Evaluated
	p.Actions = append(p.Actions, nextNext.Actions...)
	curNextBy := byID(curNext)
	needAck, needConfirm := false, false
	for _, a := range nextNext.Actions {
		p.Totals.add(a)
		c, planned := curNextBy[a.SegmentID]
		if planned && c.Action == a.Action {
			p.AlreadyPlanned++
		}
		if planned && !worse(c, a) {
			continue
		}
		p.Added.add(a)
		needConfirm = true
		needAck = needAck || lost(a)
	}
	curAny := byID(curNext, curLater)
	for _, a := range nextLater.Actions {
		if c, planned := curAny[a.SegmentID]; planned && !worse(c, a) {
			continue
		}
		p.ProtectedLater.Count.add(a)
		needConfirm = true
		if lost(a) {
			p.ProtectedLater.NoArchiveCopy.add(a)
			needAck = true
		}
	}
	if cur.policy.ArchiveBeforeDelete && !next.policy.ArchiveBeforeDelete && m.eval.BackendActive() {
		needAck = true
	}
	switch {
	case needAck:
		p.Confirmation = ConfirmAcknowledge
	case needConfirm:
		p.Confirmation = ConfirmConfirm
	}

	going := ids(nextNext)
	for i := range segs {
		ws := segs[i].WindowStart
		if p.OldestLocalBefore == nil || ws.Before(*p.OldestLocalBefore) {
			t := ws
			p.OldestLocalBefore = &t
		}
		if going[segs[i].ID] {
			continue
		}
		if p.OldestLocalAfter == nil || ws.Before(*p.OldestLocalAfter) {
			t := ws
			p.OldestLocalAfter = &t
		}
	}
	return p, nil
}

// Saved is what Apply did.
type Saved struct {
	// Preview is the change as of the save.
	Preview Preview
	// Before is the view the save replaced and After the one it left,
	// both read under the manager's lock.
	Before, After View
	// Written lists the fields whose stored row changed. It can hold a
	// field Preview.Changes does not: a stored value dropped as invalid
	// at startup reads as absent until a save writes over it.
	Written []string
}

// Apply stores ch and swaps the policy in. A change that archives or
// deletes, or turns archiving off with an active backend, needs
// confirm; a reviewed save is also checked against what was reviewed.
// On an error Saved holds the preview, when there is one, and the
// current view as both Before and After.
func (m *Manager) Apply(ctx context.Context, ch Change, confirm bool, reviewed Reviewed, actor string) (Saved, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.state.Load()
	out := Saved{Before: cur.view, After: cur.view}
	rows, err := propose(cur, ch)
	if err != nil {
		return out, err
	}
	next := merge(cur.cfg, rows)
	p, err := m.preview(ctx, cur, next)
	if err != nil {
		return out, err
	}
	out.Preview = p
	stale := (reviewed.Base != "" && reviewed.Base != cur.view.Base) ||
		(reviewed.Degree != "" && degreeRank(p.Confirmation) > degreeRank(reviewed.Degree)) ||
		(!reviewed.At.IsZero() && m.eval.Now().Sub(reviewed.At) > ReviewMaxAge)
	if stale {
		return out, &ConfirmationRequiredError{Preview: p, Stale: true}
	}
	if p.Confirmation != ConfirmNone && !confirm {
		return out, &ConfirmationRequiredError{Preview: p}
	}

	at := m.eval.Now()
	var settings []catalog.RetentionSetting
	for _, field := range Fields {
		val, ok := ch[field]
		if !ok {
			continue
		}
		s := catalog.RetentionSetting{Field: field, UpdatedAt: at, UpdatedBy: actor}
		if val != nil {
			s.Value = sql.NullString{String: *val, Valid: true}
		}
		settings = append(settings, s)
	}
	written, err := m.cat.SetRetentionSettings(ctx, settings)
	if err != nil {
		return out, err
	}
	// Only now does memory follow the catalog. Rows the write left
	// alone keep who and when.
	for field := range rows {
		rows[field] = stored{value: rows[field].value, at: cur.rows[field].at, by: cur.rows[field].by}
	}
	for _, field := range written {
		rows[field] = stored{value: rows[field].value, at: at, by: actor}
	}
	next = merge(cur.cfg, rows)
	m.state.Store(next)
	m.eval.SetPolicy(next.policy)
	out.After = next.view
	out.Written = written
	return out, nil
}

// AuditPolicy is a view as the audit log's before and after hold it:
// per field the effective value, its source and the stored value.
func AuditPolicy(v View) map[string]any {
	out := map[string]any{}
	for _, f := range v.Fields {
		entry := map[string]any{"value": f.Value, "source": string(f.Source)}
		if f.UIValue != nil {
			entry["ui_value"] = *f.UIValue
		}
		out[f.Field] = entry
	}
	return out
}

// AuditPreview is a preview's numbers for the audit log.
func AuditPreview(p Preview) map[string]any {
	return map[string]any{
		"totals":          p.Totals,
		"added":           p.Added,
		"protected_later": p.ProtectedLater,
		"confirmation":    p.Confirmation,
	}
}

// PolicyManager is what the API and the UI need of a Manager. Leave an
// option of this type unset when there is no manager: a nil *Manager
// stored in it is not a nil interface.
type PolicyManager interface {
	View() View
	Preview(ctx context.Context, ch Change) (Preview, error)
	Apply(ctx context.Context, ch Change, confirm bool, reviewed Reviewed, actor string) (Saved, error)
}

// DefaultView is the policy with nothing set anywhere, for a server
// built without a manager.
func DefaultView() View { return merge(ConfigLayer{}, nil).view }

// FormatInterval prints a duration as config writes it: "5m", "24h",
// "1h30m".
func FormatInterval(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

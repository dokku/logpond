package extraction

import (
	"sort"
	"time"
)

// InvalidPath is a stored UI path that no longer validates. Index is
// its position in the stored list.
type InvalidPath struct {
	Index   int    `json:"index"`
	Message string `json:"message"`
}

// FieldView is one field of a source's rules.
type FieldView struct {
	Field string
	// Paths are the paths in effect, in order.
	Paths  []string
	Origin string
	// ConfigOrigin is "file" or "sources_json" when the config sets the
	// field, else "".
	ConfigOrigin string
	// HasUI says a UI rule is stored for the field; UIPaths is its list
	// as stored (possibly empty).
	HasUI   bool
	UIPaths []string
	// Ignored: a UI rule is stored and the config sets the field, so
	// the rule has no effect.
	Ignored bool
	Invalid []InvalidPath
	// Stored maps each path in Paths to its position in UIPaths when
	// Origin is "ui"; the two differ only when a stored path is invalid.
	Stored []int
	// HasDefault says the built-in source has paths for the field, and
	// Defaults is that list: what the field takes when its UI rule is
	// removed.
	HasDefault bool
	Defaults   []string
}

// View is a source's extraction rules as the API and the tab show them.
type View struct {
	Source     string
	Configured bool
	// ConfigOrigin is where a configured source comes from: "file" or
	// "sources_json".
	ConfigOrigin string
	Revision     int
	UpdatedAt    time.Time // zero when nothing was ever saved
	// UpdatedByID is the saver's user id ("" with sign-in off) and
	// UpdatedBy the name.
	UpdatedByID string
	UpdatedBy   string
	Conflicts   int
	Fields      []FieldView // in Fields order
}

// Field returns one field's view.
func (v View) Field(name string) FieldView {
	for _, f := range v.Fields {
		if f.Field == name {
			return f
		}
	}
	return FieldView{Field: name, Origin: OriginNone}
}

// HasUI reports whether any UI rule is stored.
func (v View) HasUI() bool {
	for _, f := range v.Fields {
		if f.HasUI {
			return true
		}
	}
	return false
}

func buildView(source string, configured bool, base Base, vs []stored) View {
	v := View{Source: source, Configured: configured}
	if configured {
		v.ConfigOrigin = base.ConfigOrigin
	}
	ui := map[string][]string{}
	if len(vs) > 0 {
		ui = vs[0].fields
		v.Revision, v.UpdatedAt = vs[0].Revision, vs[0].CreatedAt
		v.UpdatedByID, v.UpdatedBy = vs[0].CreatedBy, vs[0].CreatedByName
	}
	paths, origins := base.Effective(ui)
	for _, f := range Fields {
		fv := FieldView{Field: f, Origin: OriginNone, Paths: []string{}}
		if configured {
			fv.Origin = origins[f]
			for _, p := range paths[f] {
				fv.Paths = append(fv.Paths, p.Path)
				fv.Stored = append(fv.Stored, p.Stored)
			}
			if fv.Origin == OriginConfig {
				fv.ConfigOrigin = base.ConfigOrigin
			}
			if list, ok := base.Defaults[f]; ok {
				fv.HasDefault, fv.Defaults = true, append([]string{}, list...)
			}
		}
		if list, ok := ui[f]; ok {
			fv.HasUI = true
			fv.UIPaths = append([]string{}, list...)
			for i, p := range list {
				if msg := pathError(p); msg != "" {
					fv.Invalid = append(fv.Invalid, InvalidPath{Index: i, Message: msg})
				}
			}
			if configured && fv.Origin == OriginConfig {
				fv.Ignored = true
				v.Conflicts++
			}
		}
		v.Fields = append(v.Fields, fv)
	}
	return v
}

// View returns a source's rules. ok is false when the source is not in
// the config and has no stored rules.
func (r *Registry) View(source string) (View, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.configured[source]; ok {
		return buildView(source, true, r.sources[i].base, r.versions[source]), true
	}
	if vs := r.versions[source]; len(vs) > 0 {
		return buildView(source, false, Base{Source: source}, vs), true
	}
	return View{}, false
}

// Orphans lists the sources that have stored rules and are not in the
// config, sorted.
func (r *Registry) Orphans() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for name, vs := range r.versions {
		if _, ok := r.configured[name]; !ok && len(vs) > 0 {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// FieldChange is one field's UI rule before and after a version. Had
// and Has say whether a rule existed on each side.
type FieldChange struct {
	Field  string
	Before []string
	After  []string
	Had    bool
	Has    bool
}

// VersionView is one saved version.
type VersionView struct {
	Revision     int
	Action       string
	RestoredFrom int
	CreatedAt    time.Time
	CreatedByID  string
	CreatedBy    string
	Fields       map[string][]string
	// Changes are against the version before it (the empty set for a
	// source's first).
	Changes []FieldChange
	Current bool
}

func changesBetween(before, after map[string][]string) []FieldChange {
	b, a := diff(before, after)
	var out []FieldChange
	for _, f := range Fields {
		x, had := b[f]
		y, has := a[f]
		if !had && !has {
			continue
		}
		out = append(out, FieldChange{Field: f, Before: x, After: y, Had: had, Has: has})
	}
	return out
}

// Versions returns the newest Keep versions, newest first. ok is false
// for a source that is not in the config and has no stored rules.
func (r *Registry) Versions(source string) ([]VersionView, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	vs := r.versions[source]
	if _, ok := r.configured[source]; !ok && len(vs) == 0 {
		return nil, false
	}
	out := []VersionView{}
	for i, v := range shown(vs) {
		prev := map[string][]string{}
		if i+1 < len(vs) {
			prev = vs[i+1].fields
		}
		out = append(out, VersionView{Revision: v.Revision, Action: v.Action, RestoredFrom: v.RestoredFrom,
			CreatedAt: v.CreatedAt, CreatedByID: v.CreatedBy, CreatedBy: v.CreatedByName, Fields: cloneFields(v.fields),
			Changes: changesBetween(prev, v.fields), Current: i == 0})
	}
	return out, true
}

// PreviewInput is a copy of what a preview needs, taken under the lock
// so the preview itself runs without it.
type PreviewInput struct {
	Base     Base
	Revision int
	// UI is the rule set in effect.
	UI map[string][]string
	// Version is the chosen version's rule set, when one was asked for.
	Version map[string][]string
}

// Snapshot copies a configured source's rules for a preview. version 0
// asks for no stored version.
func (r *Registry) Snapshot(source string, version int) (PreviewInput, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cs, err := r.configuredSource(source)
	if err != nil {
		return PreviewInput{}, err
	}
	ui, rev := r.current(source)
	in := PreviewInput{Base: Base{Source: cs.base.Source, ConfigOrigin: cs.base.ConfigOrigin}, Revision: rev, UI: cloneFields(ui)}
	if cs.base.Config != nil {
		in.Base.Config = cloneFields(cs.base.Config)
	}
	if cs.base.Defaults != nil {
		in.Base.Defaults = cloneFields(cs.base.Defaults)
	}
	if version != 0 {
		for _, v := range shown(r.versions[source]) {
			if v.Revision == version {
				in.Version = cloneFields(v.fields)
				return in, nil
			}
		}
		return PreviewInput{}, ErrVersionNotFound
	}
	return in, nil
}

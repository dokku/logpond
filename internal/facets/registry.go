// Package facets implements the in-memory facet registry that backs
// the sidebar and the search-suggest endpoint. Reference sections:
// PRD §7.4 (Facets), §13.16-§13.19 (Facet CRUD).
package facets

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/query"
)

// Kind classifies a facet by where its definition came from.
type Kind string

const (
	// KindBuiltin is the four-facet set guaranteed by §7.4.1.
	KindBuiltin Kind = "builtin"
	// KindCustom covers config-defined and UI-defined facets.
	KindCustom Kind = "custom"
)

// Source records the lifecycle origin of a custom facet. Built-in
// facets carry an empty Source.
type Source string

const (
	SourceConfig Source = "config"
	SourceUI     Source = "ui"
)

// CapSource says where a built-in facet's effective cap comes from
// (#155). Custom facets leave it empty.
type CapSource string

const (
	CapSourceDefault CapSource = "default"
	CapSourceConfig  CapSource = "config"
	CapSourceUI      CapSource = "ui"
)

// MaxBuiltinCap is the largest cap any facet takes, built-in or custom,
// from the UI, the API or config (#155, #185). A larger built-in cap in
// config, or a larger custom cap stored before #185, is used as this.
const MaxBuiltinCap = 1000

// Definition is the resolved, post-conflict view of a single facet.
type Definition struct {
	Name           string
	Field          string
	DisplayLabel   string
	CardinalityCap int
	ValueType      string
	Kind           Kind
	Source         Source
	CreatedAt      time.Time
	UpdatedAt      time.Time

	// Built-in facets only (#155): where the effective cap comes from,
	// the cap set from the UI or API (0 for none), the cap set in config
	// (0 for none, at most MaxBuiltinCap) and the default.
	CapSource  CapSource
	UICap      int
	ConfigCap  int
	DefaultCap int

	// Config custom facets only (#185): the UI facet of the same name
	// that this one hides, if any.
	HiddenUI *HiddenUIFacet
}

// HiddenUIFacet is a UI facet hidden by a config facet of the same name
// (#185). CardinalityCap is its effective cap.
type HiddenUIFacet struct {
	Field          string
	DisplayLabel   string
	CardinalityCap int
	ValueType      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// UIHidden reports whether this config facet hides a UI facet (#185).
func (d Definition) UIHidden() bool { return d.HiddenUI != nil }

// hiddenDefinition is the hidden UI facet as a definition of its own,
// as it would be listed without the config facet.
func (d Definition) hiddenDefinition() Definition {
	h := d.HiddenUI
	return Definition{
		Name:           d.Name,
		Field:          h.Field,
		DisplayLabel:   h.DisplayLabel,
		CardinalityCap: h.CardinalityCap,
		ValueType:      h.ValueType,
		Kind:           KindCustom,
		Source:         SourceUI,
		CreatedAt:      h.CreatedAt,
		UpdatedAt:      h.UpdatedAt,
	}
}

// hiddenUIWarning and overCapWarning are the load warnings for a UI
// facet that another definition hides and for a stored cap over the
// maximum. DeleteUI and UpdateUI remove them by value, so they are built
// here only.
func hiddenUIWarning(name string, by Kind) string {
	return fmt.Sprintf("ui facet %q hidden by %s definition", name, by)
}

// unsupportedField reports whether field can't be a facet: message and
// raw, whose every value is distinct (#173).
func unsupportedField(field string) bool {
	return field == "message" || field == "raw"
}

// unsupportedMessage is the refusal of a facet on message or raw.
const unsupportedMessage = "message and raw can't be used as facets"

// fieldProblem is why field can't be searched, or "": a facet's field
// is a core column or an attributes path the query engine reads
// (query.FacetFieldValid), such as
// attributes.label."com.dokku.process-type" (#224).
func fieldProblem(field string) string {
	if query.FacetFieldValid(field) {
		return ""
	}
	path, ok := strings.CutPrefix(field, query.AttributePrefix)
	if !ok {
		return fmt.Sprintf("field must be a core column (%s) or attributes.<path>; got %q", coreFieldList, field)
	}
	if _, err := fieldpath.ParseQuery(path); err != nil {
		var fe *fieldpath.Error
		if errors.As(err, &fe) {
			return "field " + fe.Error()
		}
		return "field: " + err.Error()
	}
	return "field can't be searched"
}

const coreFieldList = "timestamp, service, level, host or source"

// canonicalField is field with an attributes path in its canonical form,
// or field as it is when it doesn't parse.
func canonicalField(field string) string {
	if canon, err := query.CanonicalField(field); err == nil {
		return canon
	}
	return field
}

// loadField checks a stored or config facet's field as it loads: an
// attributes path is canonicalized, and one that can't be searched is
// kept, with a warning, and shown as unavailable (#224), as message and
// raw are (#173).
func loadField(name, field string, warnings *[]string) string {
	if unsupportedField(field) {
		*warnings = append(*warnings, unsupportedWarning(name, field))
		return field
	}
	if msg := fieldProblem(field); msg != "" {
		*warnings = append(*warnings, invalidFieldWarning(name, msg))
		return field
	}
	return canonicalField(field)
}

func invalidFieldWarning(name, msg string) string {
	return fmt.Sprintf("facet %q can't be searched (%s); it is shown as unavailable", name, msg)
}

func unsupportedWarning(name, field string) string {
	return fmt.Sprintf("facet %q is on %s, which can't be used as a facet; it is shown as unavailable", name, field)
}

func overCapWarning(name string, stored int64) string {
	return fmt.Sprintf("ui facet %q cap %d is over %d; using %d", name, stored, MaxBuiltinCap, MaxBuiltinCap)
}

// Conflict reports whether config sets a built-in facet's cap while a
// UI cap is stored too (the UI cap is ignored).
func (d Definition) Conflict() bool {
	return d.Kind == KindBuiltin && d.ConfigCap > 0 && d.UICap > 0
}

// Registry holds the active facet set in memory. It merges built-in
// facets, the static config block, and the catalog-persisted UI rows;
// callers refresh after edits via the CreateUI/UpdateUI/DeleteUI
// helpers, which keep the in-memory state aligned with the database.
//
// writeMu serializes Load and every write across their catalog I/O, so
// a reload can't drop a write that lands between its catalog read and
// its swap (#155). mu guards the in-memory state for readers.
type Registry struct {
	writeMu sync.Mutex
	// afterLoadRead, when set (tests only), runs in Load between its
	// catalog reads and the swap.
	afterLoadRead func()
	mu            sync.RWMutex
	defs          map[string]Definition
	order         []string // preserves builtin → config → UI ordering for List()
	warnings      []string

	// configCaps and uiCaps hold the built-in caps set in config (at
	// most MaxBuiltinCap) and from the UI; defaultCap is the custom
	// facets' default cap.
	configCaps map[string]int
	uiCaps     map[string]int
	// overCaps holds the stored cap of each UI facet loaded with a cap
	// over MaxBuiltinCap (#185), so its warning can be dropped once the
	// facet is deleted or its cap set again.
	overCaps   map[string]int64
	defaultCap int

	catalog *catalog.Catalog
	logger  *slog.Logger
}

// Options configures a Registry.
type Options struct {
	Catalog *catalog.Catalog
	Logger  *slog.Logger
}

// builtinSpec captures the §7.4.1 four-facet contract: name, source
// column, default cap, default label.
type builtinSpec struct {
	name, field, label string
	cap                int
}

var builtinSpecs = []builtinSpec{
	{name: "service", field: "service", label: "Service", cap: 100},
	{name: "level", field: "level", label: "Level", cap: 10},
	{name: "host", field: "host", label: "Host", cap: 50},
	{name: "source", field: "source", label: "Source", cap: 50},
}

// New constructs an empty Registry. Call Load to populate it from
// config + catalog before serving traffic.
func New(opts Options) *Registry {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Registry{
		defs:       map[string]Definition{},
		configCaps: map[string]int{},
		uiCaps:     map[string]int{},
		defaultCap: 50,
		catalog:    opts.Catalog,
		logger:     opts.Logger,
	}
}

// Load resets the registry from the given config and catalog state.
// Safe to call repeatedly (after SIGHUP or admin reload).
func (r *Registry) Load(ctx context.Context, cfg *config.Config) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	uiRows, err := r.loadUIRows(ctx)
	if err != nil {
		return err
	}
	capRows, err := r.loadBuiltinCaps(ctx)
	if err != nil {
		return err
	}
	if r.afterLoadRead != nil {
		r.afterLoadRead()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rebuildLocked(cfg, uiRows, capRows)
	return nil
}

func (r *Registry) loadBuiltinCaps(ctx context.Context) ([]catalog.BuiltinFacetCap, error) {
	if r.catalog == nil {
		return nil, nil
	}
	rows, err := r.catalog.ListBuiltinFacetCaps(ctx)
	if err != nil {
		return nil, fmt.Errorf("loading built-in facet caps: %w", err)
	}
	return rows, nil
}

func builtinSpecFor(name string) (builtinSpec, bool) {
	for _, b := range builtinSpecs {
		if b.name == name {
			return b, true
		}
	}
	return builtinSpec{}, false
}

// builtinDefLocked resolves a built-in facet from the cap maps: config
// wins, then the UI cap, then the default.
func (r *Registry) builtinDefLocked(b builtinSpec) Definition {
	d := Definition{
		Name:           b.name,
		Field:          b.field,
		DisplayLabel:   b.label,
		CardinalityCap: b.cap,
		ValueType:      "string",
		Kind:           KindBuiltin,
		CapSource:      CapSourceDefault,
		UICap:          r.uiCaps[b.name],
		ConfigCap:      r.configCaps[b.name],
		DefaultCap:     b.cap,
	}
	switch {
	case d.ConfigCap > 0:
		d.CardinalityCap = d.ConfigCap
		d.CapSource = CapSourceConfig
	case d.UICap > 0:
		d.CardinalityCap = d.UICap
		d.CapSource = CapSourceUI
	}
	return d
}

func (r *Registry) loadUIRows(ctx context.Context) ([]catalog.CustomFacet, error) {
	if r.catalog == nil {
		return nil, nil
	}
	all, err := r.catalog.ListCustomFacets(ctx)
	if err != nil {
		return nil, fmt.Errorf("loading custom facets: %w", err)
	}
	out := all[:0]
	for _, f := range all {
		if f.Source == catalog.CustomFacetSourceUI {
			out = append(out, f)
		}
	}
	return out, nil
}

func (r *Registry) rebuildLocked(cfg *config.Config, uiRows []catalog.CustomFacet, capRows []catalog.BuiltinFacetCap) {
	defs := make(map[string]Definition, len(builtinSpecs)+8)
	order := make([]string, 0, len(builtinSpecs)+8)
	warnings := []string{}

	// 1. Builtins always present. Their caps come from config, else the
	// UI, else the default (#155); field and label are fixed.
	configCaps := map[string]int{}
	if cfg != nil {
		for _, b := range builtinSpecs {
			c := overrideForBuiltin(b.name, cfg)
			if c == nil || c.Cap <= 0 {
				continue
			}
			v := c.Cap
			if v > MaxBuiltinCap {
				warnings = append(warnings, fmt.Sprintf("facets.builtin.%s.cap %d is over %d; using %d", b.name, v, MaxBuiltinCap, MaxBuiltinCap))
				v = MaxBuiltinCap
			}
			configCaps[b.name] = v
		}
	}
	uiCaps := map[string]int{}
	for _, row := range capRows {
		if _, ok := builtinSpecFor(row.Name); !ok {
			warnings = append(warnings, fmt.Sprintf("builtin_facet_caps row %q is not a built-in facet; ignored", row.Name))
			continue
		}
		uiCaps[row.Name] = row.Cap
	}
	r.configCaps = configCaps
	r.uiCaps = uiCaps
	for _, b := range builtinSpecs {
		d := r.builtinDefLocked(b)
		if d.Conflict() {
			warnings = append(warnings, fmt.Sprintf("built-in facet %q: config cap %d wins over UI cap %d", d.Name, d.ConfigCap, d.UICap))
		}
		defs[d.Name] = d
		order = append(order, d.Name)
	}

	defaultCap := 50
	if cfg != nil && cfg.Facets.DefaultCardinalityCap > 0 {
		defaultCap = cfg.Facets.DefaultCardinalityCap
	}
	r.defaultCap = defaultCap

	// 2. Config-declared customs (§7.4.2). Conflicts with builtins
	// are dropped with a warning; config replaces any same-named UI row.
	if cfg != nil {
		for _, cf := range cfg.Facets.Custom {
			if _, ok := defs[cf.Name]; ok {
				warnings = append(warnings, fmt.Sprintf("config facet %q conflicts with built-in; ignored", cf.Name))
				continue
			}
			d := Definition{
				Name:           cf.Name,
				Field:          cf.Field,
				DisplayLabel:   resolveLabel(cf.DisplayLabel, cf.Name),
				CardinalityCap: cf.CardinalityCap,
				ValueType:      resolveValueType(cf.ValueType),
				Kind:           KindCustom,
				Source:         SourceConfig,
			}
			if d.CardinalityCap <= 0 {
				d.CardinalityCap = defaultCap
			}
			d.Field = loadField(d.Name, d.Field, &warnings)
			defs[d.Name] = d
			order = append(order, d.Name)
		}
	}

	// 3. UI-managed customs. Skip names already claimed by builtin/config;
	// a config facet records the UI facet it hides (#185). A stored cap
	// over MaxBuiltinCap is used as MaxBuiltinCap (#185).
	overCaps := map[string]int64{}
	noteOverCap := func(row catalog.CustomFacet) {
		if row.CardinalityCap.Valid && row.CardinalityCap.Int64 > MaxBuiltinCap {
			warnings = append(warnings, overCapWarning(row.Name, row.CardinalityCap.Int64))
			overCaps[row.Name] = row.CardinalityCap.Int64
		}
	}
	for _, row := range uiRows {
		if existing, ok := defs[row.Name]; ok {
			warnings = append(warnings, hiddenUIWarning(row.Name, existing.Kind))
			if existing.Kind == KindCustom && existing.Source == SourceConfig {
				existing.HiddenUI = &HiddenUIFacet{
					Field:          row.Field,
					DisplayLabel:   resolveLabel(row.DisplayLabel.String, row.Name),
					CardinalityCap: r.capOrDefaultLocked(row.CardinalityCap),
					ValueType:      resolveValueType(row.ValueType),
					CreatedAt:      row.CreatedAt,
					UpdatedAt:      row.UpdatedAt,
				}
				noteOverCap(row)
				defs[row.Name] = existing
			}
			continue
		}
		noteOverCap(row)
		d := Definition{
			Name:           row.Name,
			Field:          row.Field,
			DisplayLabel:   resolveLabel(row.DisplayLabel.String, row.Name),
			CardinalityCap: r.capOrDefaultLocked(row.CardinalityCap),
			ValueType:      resolveValueType(row.ValueType),
			Kind:           KindCustom,
			Source:         SourceUI,
			CreatedAt:      row.CreatedAt,
			UpdatedAt:      row.UpdatedAt,
		}
		d.Field = loadField(d.Name, d.Field, &warnings)
		defs[d.Name] = d
		order = append(order, d.Name)
	}

	r.defs = defs
	r.order = order
	r.warnings = warnings
	r.overCaps = overCaps
}

func overrideForBuiltin(name string, cfg *config.Config) *config.BuiltinFacet {
	switch name {
	case "service":
		return &cfg.Facets.Builtin.Service
	case "level":
		return &cfg.Facets.Builtin.Level
	case "host":
		return &cfg.Facets.Builtin.Host
	case "source":
		return &cfg.Facets.Builtin.Source
	}
	return nil
}

func resolveLabel(label, name string) string {
	if strings.TrimSpace(label) != "" {
		return label
	}
	return titleCase(name)
}

func resolveValueType(v string) string {
	switch v {
	case "string", "number", "bool":
		return v
	}
	return "string"
}

// titleCase converts a snake_case name into a Title Case label.
func titleCase(s string) string {
	parts := strings.FieldsFunc(s, func(r rune) bool { return r == '_' || r == '-' || r == '.' })
	for i, p := range parts {
		if len(p) == 0 {
			continue
		}
		parts[i] = strings.ToUpper(p[:1]) + p[1:]
	}
	return strings.Join(parts, " ")
}

// List returns the active facet definitions in their registration order:
// builtin → config → UI (each group preserving insertion order).
func (r *Registry) List() []Definition {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Definition, 0, len(r.order))
	for _, n := range r.order {
		out = append(out, r.defs[n])
	}
	return out
}

// Get returns the definition for name, if present.
func (r *Registry) Get(name string) (Definition, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.defs[name]
	return d, ok
}

// Warnings returns the list of conflict messages produced by the most
// recent load. Useful for the admin UI to surface ignored definitions.
func (r *Registry) Warnings() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, len(r.warnings))
	copy(out, r.warnings)
	return out
}

// CreateInput captures the operator-supplied fields of a new UI facet.
type CreateInput struct {
	Name           string
	Field          string
	DisplayLabel   string
	CardinalityCap int
	ValueType      string
}

// ErrConflict signals that a write operation would clash with an
// existing definition (§13.17 / §13.18 / §13.19's 409 cases).
var ErrConflict = errors.New("facet_conflict")

// ErrNotFound signals that a UI-targeted operation found no such facet.
var ErrNotFound = errors.New("not_found")

// ErrInvalid signals an input that fails validation.
var ErrInvalid = errors.New("invalid_facet")

// CreateUI persists a new UI-sourced facet through the catalog and
// adds it to the in-memory registry. Returns ErrConflict when the name
// is already used by any facet (builtin/config/ui).
func (r *Registry) CreateUI(ctx context.Context, in CreateInput) (Definition, error) {
	if r.catalog == nil {
		return Definition{}, fmt.Errorf("registry has no catalog")
	}
	if err := validateCreate(in); err != nil {
		return Definition{}, err
	}
	in.Field = canonicalField(in.Field)

	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.defs[in.Name]; ok {
		return Definition{}, ErrConflict
	}
	cap := sql.NullInt64{}
	if in.CardinalityCap > 0 {
		cap = sql.NullInt64{Int64: int64(in.CardinalityCap), Valid: true}
	}
	label := sql.NullString{}
	if in.DisplayLabel != "" {
		label = sql.NullString{String: in.DisplayLabel, Valid: true}
	}
	row := catalog.CustomFacet{
		Name:           in.Name,
		Field:          in.Field,
		DisplayLabel:   label,
		CardinalityCap: cap,
		ValueType:      resolveValueType(in.ValueType),
		Source:         catalog.CustomFacetSourceUI,
	}
	if err := r.catalog.InsertCustomFacet(ctx, row); err != nil {
		return Definition{}, err
	}
	stored, err := r.catalog.GetCustomFacet(ctx, in.Name)
	if err != nil {
		return Definition{}, err
	}
	def := Definition{
		Name:           stored.Name,
		Field:          stored.Field,
		DisplayLabel:   resolveLabel(stored.DisplayLabel.String, stored.Name),
		CardinalityCap: r.capOrDefaultLocked(stored.CardinalityCap),
		ValueType:      resolveValueType(stored.ValueType),
		Kind:           KindCustom,
		Source:         SourceUI,
		CreatedAt:      stored.CreatedAt,
		UpdatedAt:      stored.UpdatedAt,
	}
	r.defs[def.Name] = def
	r.order = append(r.order, def.Name)
	return def, nil
}

// PatchInput describes the partial fields a PATCH on §13.18 accepts.
type PatchInput struct {
	DisplayLabel   *string
	CardinalityCap *int
}

// UpdateUI mutates a UI-sourced facet. Returns ErrConflict if the
// target is builtin or config-defined, and ErrNotFound if missing.
//
// A built-in facet's patch goes to PatchBuiltin (#155): its cap can
// change, its label can't.
func (r *Registry) UpdateUI(ctx context.Context, name string, in PatchInput) (Definition, error) {
	if r.catalog == nil {
		return Definition{}, fmt.Errorf("registry has no catalog")
	}
	if d, ok := r.Get(name); ok && d.Kind == KindBuiltin {
		_, after, err := r.PatchBuiltin(ctx, name, in)
		return after, err
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	existing, ok := r.defs[name]
	if !ok {
		return Definition{}, ErrNotFound
	}
	if existing.Kind != KindCustom || existing.Source != SourceUI {
		return Definition{}, ErrConflict
	}
	if in.CardinalityCap != nil {
		if err := checkCustomCap(*in.CardinalityCap); err != nil {
			return Definition{}, err
		}
	}
	u := catalog.CustomFacetUpdate{}
	if in.DisplayLabel != nil {
		v := *in.DisplayLabel
		u.DisplayLabel = &v
	}
	if in.CardinalityCap != nil {
		v := int64(*in.CardinalityCap)
		u.CardinalityCap = &v
	}
	row, err := r.catalog.UpdateCustomFacet(ctx, name, u)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Definition{}, ErrNotFound
		}
		return Definition{}, err
	}
	existing.DisplayLabel = resolveLabel(row.DisplayLabel.String, row.Name)
	// A cap of 0 stores NULL, which means the default (#155 fixed the
	// in-memory cap keeping its old value until the next Load).
	existing.CardinalityCap = r.capOrDefaultLocked(row.CardinalityCap)
	existing.UpdatedAt = row.UpdatedAt
	if in.CardinalityCap != nil {
		r.dropOverCapWarningLocked(name)
	}
	r.defs[name] = existing
	return existing, nil
}

// DeleteUI removes a UI-sourced facet and returns it, for the audit.
// On a config facet that hides a UI facet of the same name, it deletes
// the hidden UI facet and leaves the config facet (#185). Returns
// ErrConflict for a built-in or a config facet that hides nothing, and
// ErrNotFound if missing.
func (r *Registry) DeleteUI(ctx context.Context, name string) (Definition, error) {
	if r.catalog == nil {
		return Definition{}, fmt.Errorf("registry has no catalog")
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	existing, ok := r.defs[name]
	if !ok {
		return Definition{}, ErrNotFound
	}
	hidden := existing.Kind == KindCustom && existing.Source == SourceConfig && existing.UIHidden()
	if !hidden && (existing.Kind != KindCustom || existing.Source != SourceUI) {
		return Definition{}, ErrConflict
	}
	deleted, err := r.catalog.DeleteCustomFacet(ctx, name)
	if err != nil {
		return Definition{}, err
	}
	if !deleted {
		return Definition{}, ErrNotFound
	}
	if hidden {
		gone := existing.hiddenDefinition()
		// A copy: earlier List() results share the old HiddenUI pointer.
		existing.HiddenUI = nil
		r.defs[name] = existing
		r.dropWarningLocked(hiddenUIWarning(name, KindCustom))
		r.dropOverCapWarningLocked(name)
		return gone, nil
	}
	delete(r.defs, name)
	for i, n := range r.order {
		if n == name {
			r.order = append(r.order[:i], r.order[i+1:]...)
			break
		}
	}
	r.dropOverCapWarningLocked(name)
	r.dropWarningLocked(unsupportedWarning(name, existing.Field))
	if msg := fieldProblem(existing.Field); msg != "" {
		r.dropWarningLocked(invalidFieldWarning(name, msg))
	}
	return existing, nil
}

// dropWarningLocked removes a load warning that no longer holds.
func (r *Registry) dropWarningLocked(w string) {
	r.warnings = slices.DeleteFunc(r.warnings, func(x string) bool { return x == w })
}

// dropOverCapWarningLocked removes the over-cap warning of a UI facet
// that was deleted or had its cap set again (#185).
func (r *Registry) dropOverCapWarningLocked(name string) {
	if stored, ok := r.overCaps[name]; ok {
		r.dropWarningLocked(overCapWarning(name, stored))
		delete(r.overCaps, name)
	}
}

// capOrDefaultLocked is a custom facet's effective cap: the stored cap,
// at most MaxBuiltinCap (#185), or the configured default when none is
// stored. Load, create and update all resolve caps through it.
func (r *Registry) capOrDefaultLocked(stored sql.NullInt64) int {
	if stored.Valid && stored.Int64 > 0 {
		return int(min(stored.Int64, MaxBuiltinCap))
	}
	return r.defaultCap
}

// nameRE bounds facet names to the same character class we accept for
// search-bar tokens, so the value can round-trip through `@name:value`
// without quoting.
var nameValidChars = func() map[rune]bool {
	m := map[rune]bool{}
	for r := 'a'; r <= 'z'; r++ {
		m[r] = true
	}
	for r := 'A'; r <= 'Z'; r++ {
		m[r] = true
	}
	for r := '0'; r <= '9'; r++ {
		m[r] = true
	}
	m['_'] = true
	m['-'] = true
	m['.'] = true
	return m
}()

func validateCreate(in CreateInput) error {
	if in.Name == "" {
		return fmt.Errorf("%w: name is required", ErrInvalid)
	}
	if in.Field == "" {
		return fmt.Errorf("%w: field is required", ErrInvalid)
	}
	if unsupportedField(in.Field) {
		return &FieldError{Field: "field", Err: ErrInvalid, Message: unsupportedMessage}
	}
	if msg := fieldProblem(in.Field); msg != "" {
		return &FieldError{Field: "field", Err: ErrInvalid, Message: msg}
	}
	for _, r := range in.Name {
		if !nameValidChars[r] {
			return fmt.Errorf("%w: name contains invalid character %q", ErrInvalid, r)
		}
	}
	return checkCustomCap(in.CardinalityCap)
}

// customCapRange is the message for a custom facet cap outside 0-1000.
var customCapRange = fmt.Sprintf("cardinality_cap must be from 1 to %d, or 0 for the default", MaxBuiltinCap)

// checkCustomCap refuses a custom facet cap outside 0-MaxBuiltinCap
// (#185); 0 means the default cap.
func checkCustomCap(cap int) error {
	if cap < 0 || cap > MaxBuiltinCap {
		return &FieldError{Field: "cardinality_cap", Err: ErrInvalid, Message: customCapRange}
	}
	return nil
}

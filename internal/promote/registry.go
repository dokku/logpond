package promote

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// #154: promotions come from two sources, the config file and rows
// added through the UI or API (stored in the catalog). Registry merges
// them, config winning on a clash, and stores the merged list in the
// Set that sealing, queries and live tails read.

// Source says where a promotion was defined.
type Source string

const (
	SourceConfig Source = "config"
	SourceUI     Source = "ui"
)

// Status says whether a promotion is part of the effective list.
type Status string

const (
	// StatusApplied: the field is promoted.
	StatusApplied Status = "applied"
	// StatusConfigWins: a UI row whose field the config also promotes
	// (ignoring case). The config entry is used; the row is kept.
	StatusConfigWins Status = "config_wins"
	// StatusOverLimit: a UI row past the MaxFields limit. It is applied
	// again once there is room.
	StatusOverLimit Status = "over_limit"
)

// Entry is one promotion from either source, with its merge status.
type Entry struct {
	Field  Field
	Source Source
	Status Status
	// ConfigType is the config's type for a config_wins row.
	ConfigType Type
	// CreatedAt and UpdatedAt are set for UI rows only.
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Errors returned by Registry writes. Use errors.Is; the concrete
// *InvalidError and *ConflictError carry details.
var (
	ErrInvalid  = errors.New("invalid promoted attribute")
	ErrConflict = errors.New("promoted attribute conflict")
	ErrNotFound = errors.New("promoted attribute not found")
	ErrLimit    = errors.New("promoted attribute limit reached")
)

// InvalidError is an ErrInvalid naming the input ("field" or "type").
type InvalidError struct {
	Input   string
	Message string
}

func (e *InvalidError) Error() string        { return e.Input + ": " + e.Message }
func (e *InvalidError) Is(target error) bool { return target == ErrInvalid }

// ConflictError is an ErrConflict. On Create it names the existing
// promotion; on Update and Delete ConfigOnly is true (the field is
// promoted only by the config file, which the API can't change).
type ConflictError struct {
	Source     Source
	Existing   string
	ConfigOnly bool
}

func (e *ConflictError) Error() string {
	if e.ConfigOnly {
		return fmt.Sprintf("%s is promoted in the config file; edit the config file to change it", e.Existing)
	}
	return fmt.Sprintf("%s is already promoted (%s)", e.Existing, e.Source)
}
func (e *ConflictError) Is(target error) bool { return target == ErrConflict }

// Merge combines the config list with the UI rows. Field names compare
// ignoring case. Every config entry is applied in config order. UI rows,
// in the order given (created_at), are config_wins when the config has
// the field, else applied while fewer than MaxFields are applied, else
// over_limit. effective is the applied fields, config first.
func Merge(config []Field, ui []catalog.PromotedAttribute) (entries []Entry, effective []Field) {
	entries = make([]Entry, 0, len(config)+len(ui))
	effective = make([]Field, 0, len(config)+len(ui))
	for _, f := range config {
		entries = append(entries, Entry{Field: f, Source: SourceConfig, Status: StatusApplied})
		effective = append(effective, f)
	}
	for _, row := range ui {
		e := Entry{
			Field:     Field{Name: row.Field, Type: Type(row.Type)},
			Source:    SourceUI,
			CreatedAt: row.CreatedAt,
			UpdatedAt: row.UpdatedAt,
		}
		if cf, ok := findField(config, row.Field); ok {
			e.Status = StatusConfigWins
			e.ConfigType = cf.Type
		} else if len(effective) < MaxFields {
			e.Status = StatusApplied
			effective = append(effective, e.Field)
		} else {
			e.Status = StatusOverLimit
		}
		entries = append(entries, e)
	}
	return entries, effective
}

func findField(list []Field, name string) (Field, bool) {
	for _, f := range list {
		if strings.EqualFold(f.Name, name) {
			return f, true
		}
	}
	return Field{}, false
}

// Registry owns the UI promotions and the merged list. Load reads the
// catalog once at startup; after that the in-memory rows are the source
// of truth for merging, and every write updates the catalog and memory
// under mu, so a reload (Apply) can't lose a concurrent write.
type Registry struct {
	mu      sync.Mutex
	set     *Set
	cat     *catalog.Catalog
	logger  *slog.Logger
	config  []Field
	ui      []catalog.PromotedAttribute
	entries []Entry
	used    int
	now     func() time.Time
}

// NewRegistry returns a registry that stores the merged list in set.
func NewRegistry(cat *catalog.Catalog, set *Set, logger *slog.Logger) *Registry {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Registry{set: set, cat: cat, logger: logger, now: time.Now}
}

// Set returns the Set the registry stores the merged list in.
func (r *Registry) Set() *Set { return r.set }

// Load reads the UI rows from the catalog and merges them with config.
// Call it once, at startup.
func (r *Registry) Load(ctx context.Context, config []Field) error {
	rows, err := r.cat.ListPromotedAttributes(ctx)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ui = rows
	r.config = append([]Field(nil), config...)
	r.mergeLocked(true)
	return nil
}

// Apply re-merges the in-memory UI rows with a new config list (a
// config reload). It does no I/O and can't fail.
func (r *Registry) Apply(config []Field) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.config = append([]Field(nil), config...)
	r.mergeLocked(true)
}

// mergeLocked recomputes entries and stores the effective list. With
// warn, it logs each UI row that isn't applied.
func (r *Registry) mergeLocked(warn bool) {
	entries, effective := Merge(r.config, r.ui)
	r.entries = entries
	r.used = len(effective)
	r.set.Store(effective)
	if !warn {
		return
	}
	for _, e := range entries {
		switch e.Status {
		case StatusConfigWins:
			r.logger.Warn("promoted attribute from the UI is also in the config file; config wins",
				"field", e.Field.Name, "ui_type", string(e.Field.Type), "config_type", string(e.ConfigType))
		case StatusOverLimit:
			r.logger.Warn("promoted attribute from the UI is over the limit and not applied",
				"field", e.Field.Name, "limit", MaxFields)
		}
	}
}

// Entries returns every promotion from both sources: config entries in
// config order, then UI rows by created_at. A nil Registry has none.
func (r *Registry) Entries() []Entry {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Entry(nil), r.entries...)
}

// Used reports how many fields are applied.
func (r *Registry) Used() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.used
}

// Known reports whether name is promoted by either source, in any
// status, ignoring case.
func (r *Registry) Known(name string) bool {
	if r == nil {
		return false
	}
	name = canonicalOr(name)
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.entries {
		if strings.EqualFold(e.Field.Name, name) {
			return true
		}
	}
	return false
}

// canonicalOr is name's canonical form (CanonicalName), or name itself
// when it isn't a valid name.
func canonicalOr(name string) string {
	if c, err := CanonicalName(name); err == nil {
		return c
	}
	return name
}

// Validate checks a field and type the way Create does.
func Validate(f Field) error {
	if err := ValidateName(f.Name); err != nil {
		return &InvalidError{Input: "field", Message: err.Error()}
	}
	if !f.Type.Valid() {
		return &InvalidError{Input: "type", Message: fmt.Sprintf("must be string, number or bool; got %q", string(f.Type))}
	}
	return nil
}

// Create adds a UI promotion. The field must not already be promoted by
// either source (ignoring case) and fewer than MaxFields may be applied.
func (r *Registry) Create(ctx context.Context, f Field) (Entry, error) {
	if err := Validate(f); err != nil {
		return Entry{}, err
	}
	f.Name = canonicalOr(f.Name)
	r.mu.Lock()
	defer r.mu.Unlock()
	if cf, ok := findField(r.config, f.Name); ok {
		return Entry{}, &ConflictError{Source: SourceConfig, Existing: cf.Name}
	}
	if i := r.uiIndexLocked(f.Name); i >= 0 {
		return Entry{}, &ConflictError{Source: SourceUI, Existing: r.ui[i].Field}
	}
	if r.used >= MaxFields {
		return Entry{}, ErrLimit
	}
	now := r.now().UTC()
	row := catalog.PromotedAttribute{Field: f.Name, Type: string(f.Type), CreatedAt: now, UpdatedAt: now}
	if err := r.cat.InsertPromotedAttribute(ctx, row); err != nil {
		if errors.Is(err, catalog.ErrPromotedAttributeExists) {
			return Entry{}, &ConflictError{Source: SourceUI, Existing: f.Name}
		}
		return Entry{}, err
	}
	r.ui = append(r.ui, row)
	sort.SliceStable(r.ui, func(i, j int) bool {
		if !r.ui[i].CreatedAt.Equal(r.ui[j].CreatedAt) {
			return r.ui[i].CreatedAt.Before(r.ui[j].CreatedAt)
		}
		return r.ui[i].Field < r.ui[j].Field
	})
	r.mergeLocked(false)
	return r.uiEntryLocked(f.Name), nil
}

// Update changes the type of a UI promotion. A config_wins or
// over_limit row can be changed; it takes effect once it applies.
func (r *Registry) Update(ctx context.Context, name string, t Type) (before, after Entry, err error) {
	if !t.Valid() {
		return Entry{}, Entry{}, &InvalidError{Input: "type", Message: fmt.Sprintf("must be string, number or bool; got %q", string(t))}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	i, err := r.findUILocked(name)
	if err != nil {
		return Entry{}, Entry{}, err
	}
	stored := r.ui[i].Field
	before = r.uiEntryLocked(stored)
	now := r.now().UTC()
	if err := r.cat.UpdatePromotedAttributeType(ctx, stored, string(t), now); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Entry{}, Entry{}, ErrNotFound
		}
		return Entry{}, Entry{}, err
	}
	r.ui[i].Type = string(t)
	r.ui[i].UpdatedAt = now
	r.mergeLocked(false)
	return before, r.uiEntryLocked(stored), nil
}

// Delete removes a UI promotion and returns it as it was. Deleting
// frees a slot, so the oldest over_limit row (if any) applies.
func (r *Registry) Delete(ctx context.Context, name string) (before Entry, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	i, err := r.findUILocked(name)
	if err != nil {
		return Entry{}, err
	}
	stored := r.ui[i].Field
	before = r.uiEntryLocked(stored)
	ok, err := r.cat.DeletePromotedAttribute(ctx, stored)
	if err != nil {
		return Entry{}, err
	}
	if !ok {
		return Entry{}, ErrNotFound
	}
	r.ui = append(r.ui[:i:i], r.ui[i+1:]...)
	r.mergeLocked(false)
	return before, nil
}

// findUILocked returns the index of the UI row for name, or
// ErrNotFound, or a config-only ConflictError.
func (r *Registry) findUILocked(name string) (int, error) {
	name = canonicalOr(name)
	if i := r.uiIndexLocked(name); i >= 0 {
		return i, nil
	}
	if cf, ok := findField(r.config, name); ok {
		return -1, &ConflictError{Source: SourceConfig, Existing: cf.Name, ConfigOnly: true}
	}
	return -1, ErrNotFound
}

func (r *Registry) uiIndexLocked(name string) int {
	for i, row := range r.ui {
		if strings.EqualFold(row.Field, name) {
			return i
		}
	}
	return -1
}

func (r *Registry) uiEntryLocked(name string) Entry {
	for _, e := range r.entries {
		if e.Source == SourceUI && strings.EqualFold(e.Field.Name, name) {
			return e
		}
	}
	return Entry{}
}

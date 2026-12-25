package extraction

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
)

// Errors the API and the UI map to codes. StaleError, ConfigFieldError
// and InvalidError carry what the answer needs.
var (
	ErrUnknownSource   = errors.New("unknown source")
	ErrVersionNotFound = errors.New("extraction rules version not found")
	ErrConfigured      = errors.New("the source is in the config; reset its rules instead")
)

// StaleError: the rules were saved by someone else since they were
// read. Current is the revision now in effect and By who saved it.
type StaleError struct {
	Current int
	By      string
}

func (e *StaleError) Error() string {
	return fmt.Sprintf("the extraction rules changed since they were read; the current revision is %d", e.Current)
}

// ConfigFieldError: the write names fields the config sets.
type ConfigFieldError struct {
	Fields []string
	// Origin is where the config's sources come from: "file" or
	// "sources_json".
	Origin string
}

func (e *ConfigFieldError) Error() string {
	return fmt.Sprintf("the config sets %v; config wins, so it can't be changed here", e.Fields)
}

// InvalidError: the rule set doesn't validate.
type InvalidError struct{ Errors []FieldError }

func (e *InvalidError) Error() string {
	if len(e.Errors) == 1 {
		return "invalid extraction rules: " + e.Errors[0].Field + ": " + e.Errors[0].Message
	}
	return fmt.Sprintf("invalid extraction rules: %d problems", len(e.Errors))
}

// stored is one kept version with its rule set parsed.
type stored struct {
	catalog.SourceExtractVersion
	fields map[string][]string
}

// cfgSource is one configured source's part of the config.
type cfgSource struct {
	name string
	base Base
}

// Registry holds every source's rules. Writes, reloads and reads take
// mu for short, in-memory work only; it is never held across a search,
// and ingest never takes it.
type Registry struct {
	mu         sync.Mutex
	cat        *catalog.Catalog
	logger     *slog.Logger
	now        func() time.Time
	cfg        *config.Config
	sources    []cfgSource
	configured map[string]int
	versions   map[string][]stored // newest first, at most Keep+1
	extractors map[string]*ingest.Extractor
	publish    func(*config.Config, map[string]*ingest.Extractor)
}

// NewRegistry returns an empty registry; Load fills it.
func NewRegistry(cat *catalog.Catalog, logger *slog.Logger) *Registry {
	if logger == nil {
		logger = slog.Default()
	}
	return &Registry{cat: cat, logger: logger, now: time.Now, configured: map[string]int{},
		versions: map[string][]stored{}, extractors: map[string]*ingest.Extractor{}}
}

// SetNow replaces the clock (tests).
func (r *Registry) SetNow(now func() time.Time) {
	r.mu.Lock()
	r.now = now
	r.mu.Unlock()
}

// SetPublish sets the function that receives the config in effect and
// its extractors after a reload or a rules write: the ingest token
// registry's ApplyConfig, which swaps extractors and tokens in one
// step. It is called with r's lock held, so the order is always this
// registry's lock and then that one's.
func (r *Registry) SetPublish(fn func(*config.Config, map[string]*ingest.Extractor)) {
	r.mu.Lock()
	r.publish = fn
	r.mu.Unlock()
}

// parseFields reads a stored rule set. Bad JSON gives an empty set, and
// unknown fields are dropped; neither stops Logpond from starting.
func parseFields(raw string) (fields map[string][]string, problem string) {
	var m map[string][]string
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return map[string][]string{}, "not valid JSON"
	}
	out := map[string][]string{}
	for k, v := range m {
		if !KnownField(k) {
			problem = "unknown field"
			continue
		}
		if v == nil {
			v = []string{}
		}
		out[k] = v
	}
	return out, problem
}

// Load reads the stored versions and builds every configured source's
// extractor. It fails only when the catalog can't be read, never on
// what a row holds.
func (r *Registry) Load(ctx context.Context, cfg *config.Config) error {
	rows, err := r.cat.ListSourceExtractVersions(ctx)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.versions = map[string][]stored{}
	for _, row := range rows {
		fields, problem := parseFields(row.FieldsJSON)
		if problem != "" {
			r.logger.Warn("stored extraction rules were not usable as written", "source", row.Source, "revision", row.Revision, "problem", problem)
		}
		for _, f := range Fields {
			for _, p := range fields[f] {
				if pathError(p) != "" {
					r.logger.Warn("a stored extraction path no longer validates and is ignored", "source", row.Source, "revision", row.Revision, "field", f)
					break
				}
			}
		}
		r.versions[row.Source] = append(r.versions[row.Source], stored{SourceExtractVersion: row, fields: fields})
	}
	r.setConfig(cfg)
	r.extractors = r.buildAll()
	return nil
}

func (r *Registry) setConfig(cfg *config.Config) {
	r.cfg = cfg
	r.sources = nil
	r.configured = map[string]int{}
	if cfg == nil {
		return
	}
	origin := "file"
	if cfg.SourcesFromJSON {
		origin = "sources_json"
	}
	for _, s := range cfg.Sources {
		b := Base{Source: s.Name, ConfigOrigin: origin}
		if cfg.SourcesBuiltin {
			b.Defaults = cloneFields(s.Extract)
		} else {
			b.Config = cloneFields(s.Extract)
		}
		r.configured[s.Name] = len(r.sources)
		r.sources = append(r.sources, cfgSource{name: s.Name, base: b})
	}
}

// current is the source's rule set in effect and its revision.
func (r *Registry) current(source string) (map[string][]string, int) {
	vs := r.versions[source]
	if len(vs) == 0 {
		return map[string][]string{}, 0
	}
	return vs[0].fields, vs[0].Revision
}

func (r *Registry) build(cs cfgSource) *ingest.Extractor {
	ui, _ := r.current(cs.name)
	paths, _ := cs.base.Effective(ui)
	return ingest.NewExtractor(ingest.SourceSpec{Name: cs.name, Extract: Spec(paths)})
}

func (r *Registry) buildAll() map[string]*ingest.Extractor {
	out := make(map[string]*ingest.Extractor, len(r.sources))
	for _, cs := range r.sources {
		out[cs.name] = r.build(cs)
	}
	return out
}

// Extractors returns the extractors as last built. The map is never
// changed after it is returned.
func (r *Registry) Extractors() map[string]*ingest.Extractor {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.extractors
}

// activeUI lists "source.field" for every UI rule in effect.
func (r *Registry) activeUI() map[string]bool {
	out := map[string]bool{}
	for _, cs := range r.sources {
		ui, _ := r.current(cs.name)
		_, origins := cs.base.Effective(ui)
		for f, o := range origins {
			if o == OriginUI {
				out[cs.name+"."+f] = true
			}
		}
	}
	return out
}

// ApplyConfig swaps in a reloaded config, rebuilds every extractor from
// memory and publishes. It does no catalog I/O and can't fail, so a
// reload applies it after every step that can fail (#207).
func (r *Registry) ApplyConfig(cfg *config.Config) {
	r.mu.Lock()
	defer r.mu.Unlock()
	before := r.activeUI()
	r.setConfig(cfg)
	r.extractors = r.buildAll()
	after := r.activeUI()
	var on, off []string
	for k := range after {
		if !before[k] {
			on = append(on, k)
		}
	}
	for k := range before {
		if !after[k] {
			off = append(off, k)
		}
	}
	if len(on)+len(off) > 0 {
		sort.Strings(on)
		sort.Strings(off)
		r.logger.Info("source extraction rules changed state", "active", on, "inactive", off)
	}
	if r.publish != nil {
		r.publish(r.cfg, r.extractors)
	}
}

// Change is what a write did, for the audit entry. Before and After
// hold only the fields whose UI rule changed; a field with no UI rule
// on a side is missing from that side.
type Change struct {
	Source       string
	Action       string // save, restore, reset, delete
	Revision     int    // the new revision; 0 for delete
	RestoredFrom int
	Before       map[string][]string
	After        map[string][]string
	// NoChange: the write asked for what is already stored; nothing was
	// written and nothing should be recorded.
	NoChange bool
}

func diff(before, after map[string][]string) (b, a map[string][]string) {
	b, a = map[string][]string{}, map[string][]string{}
	for _, f := range Fields {
		x, okx := before[f]
		y, oky := after[f]
		if okx == oky && slices.Equal(x, y) {
			continue
		}
		if okx {
			b[f] = x
		}
		if oky {
			a[f] = y
		}
	}
	return b, a
}

func (r *Registry) configuredSource(source string) (cfgSource, error) {
	i, ok := r.configured[source]
	if !ok {
		return cfgSource{}, ErrUnknownSource
	}
	return r.sources[i], nil
}

func (r *Registry) stale(source string) error {
	vs := r.versions[source]
	e := &StaleError{}
	if len(vs) > 0 {
		e.Current, e.By = vs[0].Revision, vs[0].CreatedByName
	}
	return e
}

// write stores next as the source's new version and publishes. Callers
// hold mu and have checked the source is configured.
func (r *Registry) write(ctx context.Context, cs cfgSource, by, action string, expect, restoredFrom int, next map[string][]string) (Change, error) {
	cur, rev := r.current(cs.name)
	if rev != expect {
		return Change{}, r.stale(cs.name)
	}
	ch := Change{Source: cs.name, Action: action, RestoredFrom: restoredFrom}
	if equalFields(cur, next) {
		ch.NoChange = true
		ch.Revision = rev
		return ch, nil
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return Change{}, err
	}
	row, err := r.cat.AppendSourceExtractVersion(ctx, catalog.SourceExtractVersion{Source: cs.name, FieldsJSON: string(raw),
		Action: action, RestoredFrom: restoredFrom, CreatedAt: r.now(), CreatedBy: by}, expect, Keep+1)
	if errors.Is(err, catalog.ErrExtractStale) {
		return Change{}, r.stale(cs.name)
	}
	if err != nil {
		return Change{}, err
	}
	row.CreatedByName = r.userName(ctx, by)
	vs := append([]stored{{SourceExtractVersion: row, fields: next}}, r.versions[cs.name]...)
	if len(vs) > Keep+1 {
		vs = vs[:Keep+1]
	}
	r.versions[cs.name] = vs
	ch.Revision = row.Revision
	ch.Before, ch.After = diff(cur, next)

	exs := make(map[string]*ingest.Extractor, len(r.extractors))
	for k, v := range r.extractors {
		exs[k] = v
	}
	exs[cs.name] = r.build(cs)
	r.extractors = exs
	if r.publish != nil {
		r.publish(r.cfg, exs)
	}
	return ch, nil
}

// userName looks up who saved, for the views; "" with sign-in off.
func (r *Registry) userName(ctx context.Context, id string) string {
	if id == "" {
		return ""
	}
	u, err := r.cat.GetUser(ctx, id)
	if err != nil {
		return "deleted user"
	}
	return u.Username
}

// Save replaces the UI rules of the fields named in fields and leaves
// the others as they are. A nil list is refused: removing a rule is
// ResetField. expect is the revision the caller read.
func (r *Registry) Save(ctx context.Context, by, source string, expect int, fields map[string][]string) (Change, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cs, err := r.configuredSource(source)
	if err != nil {
		return Change{}, err
	}
	var errs []FieldError
	for _, f := range Fields {
		if list, ok := fields[f]; ok && list == nil {
			errs = append(errs, FieldError{Field: f, Index: -1, Message: "Give a list of paths. To remove a rule, reset the field instead."})
		}
	}
	errs = append(errs, Validate(fields)...)
	if len(errs) > 0 {
		return Change{}, &InvalidError{Errors: errs}
	}
	var locked []string
	for _, f := range Fields {
		if _, ok := fields[f]; ok && cs.base.ConfigSets(f) {
			locked = append(locked, f)
		}
	}
	if len(locked) > 0 {
		return Change{}, &ConfigFieldError{Fields: locked, Origin: cs.base.ConfigOrigin}
	}
	cur, _ := r.current(source)
	next := cloneFields(cur)
	for f, list := range fields {
		next[f] = append([]string{}, list...)
	}
	return r.write(ctx, cs, by, "save", expect, 0, next)
}

// ResetField removes the field's UI rule, so the field goes back to the
// config's or the built-in paths. It is allowed for a field the config
// sets: that is how an ignored rule is deleted.
func (r *Registry) ResetField(ctx context.Context, by, source string, expect int, field string) (Change, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cs, err := r.configuredSource(source)
	if err != nil {
		return Change{}, err
	}
	if !KnownField(field) {
		return Change{}, &InvalidError{Errors: Validate(map[string][]string{field: {}})}
	}
	cur, _ := r.current(source)
	next := cloneFields(cur)
	delete(next, field)
	return r.write(ctx, cs, by, "reset", expect, 0, next)
}

// ResetAll removes every UI rule of a configured source.
func (r *Registry) ResetAll(ctx context.Context, by, source string, expect int) (Change, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cs, err := r.configuredSource(source)
	if err != nil {
		return Change{}, err
	}
	return r.write(ctx, cs, by, "reset", expect, 0, map[string][]string{})
}

// shown returns the versions that are listed and restorable: the
// newest Keep. The row after them is only a base to compare with.
func shown(vs []stored) []stored {
	if len(vs) > Keep {
		return vs[:Keep]
	}
	return vs
}

// Restore saves a copy of an earlier version's rule set as a new
// version. Fields in it that the config now sets are stored and
// ignored.
func (r *Registry) Restore(ctx context.Context, by, source string, expect, revision int) (Change, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cs, err := r.configuredSource(source)
	if err != nil {
		return Change{}, err
	}
	for _, v := range shown(r.versions[source]) {
		if v.Revision == revision {
			return r.write(ctx, cs, by, "restore", expect, revision, cloneFields(v.fields))
		}
	}
	return Change{}, ErrVersionNotFound
}

// Delete removes the stored rules of a source that is not in the
// config, history included.
func (r *Registry) Delete(ctx context.Context, source string) (Change, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.configured[source]; ok {
		return Change{}, ErrConfigured
	}
	if len(r.versions[source]) == 0 {
		return Change{}, ErrUnknownSource
	}
	cur, _ := r.current(source)
	if _, err := r.cat.DeleteSourceExtract(ctx, source); err != nil {
		return Change{}, err
	}
	delete(r.versions, source)
	before, _ := diff(cur, map[string][]string{})
	return Change{Source: source, Action: "delete", Before: before, After: map[string][]string{}}, nil
}

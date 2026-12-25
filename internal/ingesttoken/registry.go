package ingesttoken

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"

	"github.com/google/uuid"
)

// RestoreWindow is how long a revoked token can be restored before the
// writer deletes it.
const RestoreWindow = 7 * 24 * time.Hour

// Errors the API and the UI map to codes.
var (
	ErrUnknownSource = errors.New("unknown source")
	ErrNotFound      = errors.New("ingest token not found")
	ErrInvalidLabel  = errors.New("label must be 1-200 characters with no control characters")
	ErrConflict      = errors.New("an active token of this source already has that label")
	ErrLimit         = fmt.Errorf("a source can have at most %d active tokens", catalog.MaxActiveIngestTokens)
	ErrActive        = errors.New("the token is active; revoke it first")
	ErrRevoked       = errors.New("the token is revoked; restore it first")
)

type usageKey struct {
	source string
	hash   [32]byte
}

type sourceFP struct{ source, fp string }

// row is a catalog token with its hash decoded.
type row struct {
	catalog.IngestToken
	hash [32]byte
}

// configSource is one configured source: its name and config tokens in
// order, with their origins.
type configSource struct {
	name   string
	tokens []config.TokenOrigin
	hashes [][32]byte
}

// Registry holds every source's ingest tokens and publishes the
// snapshot ingest checks requests against. Writes, reloads and reads
// take mu; ingest never does.
type Registry struct {
	mu         sync.Mutex
	cat        *catalog.Catalog
	logger     *slog.Logger
	now        func() time.Time
	sink       func(*Published)
	audit      func(context.Context, audit.Event)
	cfg        []configSource
	configured map[string]int // name -> index in cfg
	rows       map[string]*row
	settings   map[string]bool
	stored     map[sourceFP]time.Time // ingest_token_usage
	usage      map[usageKey]*Usage
	referenced map[usageKey]bool
	extractors map[string]*ingest.Extractor
	snap       *Snapshot
	lastPurge  time.Time
	lastWarn   time.Time

	// FlushEvery and PurgeEvery pace Run; tests shorten them.
	FlushEvery time.Duration
	PurgeEvery time.Duration
}

// New returns an empty registry. sink receives every snapshot it
// publishes (the API server's SetSources); it may be nil.
func NewRegistry(cat *catalog.Catalog, logger *slog.Logger, sink func(*Published)) *Registry {
	if logger == nil {
		logger = slog.Default()
	}
	return &Registry{
		cat:        cat,
		logger:     logger,
		now:        time.Now,
		sink:       sink,
		rows:       map[string]*row{},
		settings:   map[string]bool{},
		stored:     map[sourceFP]time.Time{},
		usage:      map[usageKey]*Usage{},
		configured: map[string]int{},
		FlushEvery: time.Minute,
		PurgeEvery: time.Hour,
	}
}

// SetNow replaces the clock (tests).
func (r *Registry) SetNow(now func() time.Time) {
	r.mu.Lock()
	r.now = now
	r.mu.Unlock()
}

// SetAudit sets the writer for the purge's audit entries. The recorder
// is built after the registry loads, so it is set later, before Run.
func (r *Registry) SetAudit(fn func(context.Context, audit.Event)) {
	r.mu.Lock()
	r.audit = fn
	r.mu.Unlock()
}

// SetSink sets the function that receives published snapshots.
func (r *Registry) SetSink(sink func(*Published)) {
	r.mu.Lock()
	r.sink = sink
	r.mu.Unlock()
}

// Load reads the catalog and publishes the first snapshot.
func (r *Registry) Load(ctx context.Context, cfg *config.Config, extractors map[string]*ingest.Extractor) error {
	toks, err := r.cat.ListIngestTokens(ctx)
	if err != nil {
		return err
	}
	settings, err := r.cat.ListIngestSourceSettings(ctx)
	if err != nil {
		return err
	}
	usage, err := r.cat.ListIngestTokenUsage(ctx)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows = map[string]*row{}
	for _, t := range toks {
		rw, err := newRow(t)
		if err != nil {
			return err
		}
		r.rows[t.ID] = rw
	}
	r.settings = settings
	r.stored = map[sourceFP]time.Time{}
	for _, u := range usage {
		r.stored[sourceFP{u.Source, u.Fingerprint}] = u.LastUsedAt
	}
	r.setConfig(cfg, extractors)
	r.publish()
	return nil
}

func newRow(t catalog.IngestToken) (*row, error) {
	b, err := hex.DecodeString(t.TokenHash)
	if err != nil || len(b) != 32 {
		return nil, fmt.Errorf("ingest token %s: bad stored hash", t.ID)
	}
	rw := &row{IngestToken: t}
	copy(rw.hash[:], b)
	return rw, nil
}

// ApplyConfig swaps in a reloaded config and publishes. It does no
// catalog I/O and can't fail, so a reload applies it after every step
// that can fail (#207).
func (r *Registry) ApplyConfig(cfg *config.Config, extractors map[string]*ingest.Extractor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	before := map[string]bool{}
	for name := range r.configured {
		before[name] = r.snap.Source(name).required()
	}
	r.setConfig(cfg, extractors)
	r.publish()
	for name, was := range before {
		if _, ok := r.configured[name]; ok && was && !r.snap.Source(name).required() {
			r.logger.Info("ingest source no longer requires a token", "source", name)
		}
	}
}

func (a *SourceAuth) required() bool { return a != nil && a.Required }

func (r *Registry) setConfig(cfg *config.Config, extractors map[string]*ingest.Extractor) {
	r.extractors = extractors
	r.cfg = nil
	r.configured = map[string]int{}
	if cfg == nil {
		return
	}
	for _, s := range cfg.Sources {
		cs := configSource{name: s.Name, tokens: cfg.IngestTokenOrigins(s.Name)}
		for _, t := range cs.tokens {
			cs.hashes = append(cs.hashes, Hash(t.Token))
		}
		r.configured[s.Name] = len(r.cfg)
		r.cfg = append(r.cfg, cs)
	}
}

// usageFor returns the (source, hash) entry, creating it with the
// stored last use.
func (r *Registry) usageFor(source string, h [32]byte) *Usage {
	k := usageKey{source, h}
	u, ok := r.usage[k]
	if !ok {
		u = &Usage{source: source, fp: fingerprintOf(h)}
		r.usage[k] = u
	}
	return u
}

func maxUnix(u *Usage, t time.Time) {
	if !t.IsZero() && t.Unix() > u.last.Load() {
		u.last.Store(t.Unix())
	}
}

// publish rebuilds the snapshot from cfg, rows, settings and usage and
// hands it to the sink. Callers hold mu.
func (r *Registry) publish() {
	snap := &Snapshot{sources: map[string]*SourceAuth{}}
	r.referenced = map[usageKey]bool{}
	for _, cs := range r.cfg {
		sa := &SourceAuth{tokens: map[[32]byte]*Usage{}}
		for _, h := range cs.hashes {
			u := r.usageFor(cs.name, h)
			if !u.config {
				u.config = true
				maxUnix(u, r.stored[sourceFP{cs.name, u.fp}])
			}
			sa.tokens[h] = u
			r.referenced[usageKey{cs.name, h}] = true
		}
		sa.Required = len(cs.hashes) > 0 || r.settings[cs.name]
		snap.sources[cs.name] = sa
	}
	for _, rw := range r.rows {
		sa, ok := snap.sources[rw.Source]
		if !ok || !rw.Active() {
			continue
		}
		u := r.usageFor(rw.Source, rw.hash)
		if u.id == "" {
			u.id = rw.ID
			if rw.LastUsedAt.Valid {
				maxUnix(u, rw.LastUsedAt.Time)
			}
		}
		sa.tokens[rw.hash] = u
		r.referenced[usageKey{rw.Source, rw.hash}] = true
	}
	r.prune()
	r.snap = snap
	if r.sink != nil {
		r.sink(&Published{Extractors: r.extractors, Auth: snap})
	}
}

// prune drops usage entries no snapshot points at once they are
// flushed. Callers hold mu.
func (r *Registry) prune() {
	for k, u := range r.usage {
		if !r.referenced[k] && !u.dirty.Load() {
			delete(r.usage, k)
		}
	}
}

// Snapshot returns the published snapshot.
func (r *Registry) Snapshot() *Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snap
}

// Published returns the extractors and the snapshot as last published.
func (r *Registry) Published() *Published {
	r.mu.Lock()
	defer r.mu.Unlock()
	return &Published{Extractors: r.extractors, Auth: r.snap}
}

// Configured reports whether the source is in the config.
func (r *Registry) Configured(source string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.configured[source]
	return ok
}

// tokenOf returns the source's token with the id. Callers hold mu.
func (r *Registry) tokenOf(source, id string) (*row, error) {
	rw, ok := r.rows[id]
	if !ok || rw.Source != source {
		return nil, ErrNotFound
	}
	return rw, nil
}

func mapCatalogErr(err error) error {
	switch {
	case errors.Is(err, catalog.ErrTokenConflict):
		return ErrConflict
	case errors.Is(err, catalog.ErrTokenLimit):
		return ErrLimit
	case errors.Is(err, catalog.ErrIngestTokenNotFound):
		return ErrNotFound
	}
	return err
}

// Created is what Create returns: the secret, shown once, the token,
// and whether creating it turned the source's Require a token setting
// on (the source was locked on by config tokens).
type Created struct {
	Secret string
	Token  TokenView
	AutoOn bool
}

// Create makes a token for a configured source.
func (r *Registry) Create(ctx context.Context, by, source, label string) (Created, error) {
	label, ok := auth.ValidTokenName(label)
	if !ok {
		return Created{}, ErrInvalidLabel
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	idx, ok := r.configured[source]
	if !ok {
		return Created{}, ErrUnknownSource
	}
	secret, hashHex, prefix, err := New()
	if err != nil {
		return Created{}, err
	}
	now := r.now()
	t := catalog.IngestToken{ID: uuid.NewString(), Source: source, Label: label, TokenHash: hashHex, Prefix: prefix,
		CreatedAt: now, CreatedBy: by}
	if err := r.cat.CreateIngestToken(ctx, t, catalog.MaxActiveIngestTokens); err != nil {
		return Created{}, mapCatalogErr(err)
	}
	// Stored as the catalog stores it: whole seconds, UTC.
	t.CreatedAt = time.Unix(now.Unix(), 0).UTC()
	stored, err := r.cat.GetIngestToken(ctx, t.ID)
	if err == nil {
		t = stored
	}
	rw, err := newRow(t)
	if err != nil {
		return Created{}, err
	}
	r.rows[t.ID] = rw
	autoOn := false
	if len(r.cfg[idx].hashes) > 0 && !r.settings[source] {
		if err := r.cat.SetIngestSourceRequire(ctx, source, true, now, by); err != nil {
			// Without the stored switch, removing the config tokens later
			// would open the source, so the create fails as a whole.
			r.rollbackCreate(ctx, rw, by, now)
			return Created{}, fmt.Errorf("storing require_token: %w", err)
		}
		r.settings[source] = true
		autoOn = true
	}
	r.publish()
	return Created{Secret: secret, Token: r.tokenView(rw), AutoOn: autoOn}, nil
}

// rollbackCreate undoes a create whose require_token store failed. It
// runs on its own short context: the request's is often the reason the
// store failed. The row leaves r.rows only once the catalog delete
// succeeds; if the delete fails too, the token is revoked instead, so
// it shows under Revoked and the purge removes it, rather than staying
// active in the catalog with a secret nobody was given.
func (r *Registry) rollbackCreate(ctx context.Context, rw *row, by string, now time.Time) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	derr := r.cat.DeleteIngestToken(ctx, rw.ID)
	if derr == nil {
		delete(r.rows, rw.ID)
		return
	}
	r.logger.Warn("removing an ingest token after a failed create; revoking it instead", "source", rw.Source, "error", derr)
	if err := r.cat.RevokeIngestToken(ctx, rw.ID, now, by); err != nil {
		r.logger.Warn("revoking an ingest token after a failed create", "source", rw.Source, "error", err)
	}
	// Revoked in memory either way: it is never published as active.
	rw.RevokedAt.Time, rw.RevokedAt.Valid, rw.RevokedBy = time.Unix(now.Unix(), 0).UTC(), true, by
	r.publish()
}

// Rename sets an active token's label.
func (r *Registry) Rename(ctx context.Context, source, id, label string) (before, after TokenView, err error) {
	label, ok := auth.ValidTokenName(label)
	if !ok {
		return TokenView{}, TokenView{}, ErrInvalidLabel
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rw, err := r.tokenOf(source, id)
	if err != nil {
		return TokenView{}, TokenView{}, err
	}
	if !rw.Active() {
		return TokenView{}, TokenView{}, ErrRevoked
	}
	before = r.tokenView(rw)
	if label == rw.Label {
		return before, before, nil
	}
	if err := r.cat.RenameIngestToken(ctx, id, label); err != nil {
		return TokenView{}, TokenView{}, mapCatalogErr(err)
	}
	rw.Label = label
	r.publish()
	return before, r.tokenView(rw), nil
}

// Revoke revokes an active token. Senders using it get 401 from the
// next request on, if the source requires a token.
func (r *Registry) Revoke(ctx context.Context, by, source, id string) (TokenView, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rw, err := r.tokenOf(source, id)
	if err != nil {
		return TokenView{}, err
	}
	if !rw.Active() {
		return TokenView{}, ErrNotFound
	}
	now := r.now()
	if err := r.cat.RevokeIngestToken(ctx, id, now, by); err != nil {
		return TokenView{}, mapCatalogErr(err)
	}
	if t, err := r.cat.GetIngestToken(ctx, id); err == nil {
		rw.IngestToken = t
	} else {
		rw.RevokedAt.Time, rw.RevokedAt.Valid, rw.RevokedBy = time.Unix(now.Unix(), 0).UTC(), true, by
	}
	r.publish()
	return r.tokenView(rw), nil
}

// Restore makes a revoked token active again.
func (r *Registry) Restore(ctx context.Context, source, id string) (TokenView, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rw, err := r.tokenOf(source, id)
	if err != nil {
		return TokenView{}, err
	}
	if rw.Active() {
		return TokenView{}, ErrNotFound
	}
	// Past the restore window the token is gone, even before the hourly
	// purge deletes its row.
	if !r.now().Before(rw.RevokedAt.Time.Add(RestoreWindow)) {
		return TokenView{}, ErrNotFound
	}
	if err := r.cat.RestoreIngestToken(ctx, id, catalog.MaxActiveIngestTokens); err != nil {
		return TokenView{}, mapCatalogErr(err)
	}
	rw.RevokedAt.Valid, rw.RevokedBy, rw.RevokedByName = false, "", ""
	r.publish()
	return r.tokenView(rw), nil
}

// Delete removes a revoked token, or any token of a source that is not
// in the config.
func (r *Registry) Delete(ctx context.Context, source, id string) (TokenView, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rw, err := r.tokenOf(source, id)
	if err != nil {
		return TokenView{}, err
	}
	if _, configured := r.configured[source]; configured && rw.Active() {
		return TokenView{}, ErrActive
	}
	view := r.tokenView(rw)
	if err := r.cat.DeleteIngestToken(ctx, id); err != nil {
		return TokenView{}, mapCatalogErr(err)
	}
	delete(r.rows, id)
	r.publish()
	return view, nil
}

// SetRequire stores a configured source's Require a token switch. It is
// stored even when config tokens lock the source on; the view says so.
// It returns the setting before the change.
func (r *Registry) SetRequire(ctx context.Context, by, source string, on bool) (bool, SourceView, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.configured[source]; !ok {
		return false, SourceView{}, ErrUnknownSource
	}
	was := r.settings[source]
	if was != on {
		if err := r.cat.SetIngestSourceRequire(ctx, source, on, r.now(), by); err != nil {
			return false, SourceView{}, err
		}
		r.settings[source] = on
		r.publish()
	}
	v, _ := r.sourceView(source)
	return was, v, nil
}

// Flush writes the dirty last-used times. A failed batch is marked
// dirty again so the next flush retries it.
func (r *Registry) Flush(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.flush(ctx)
}

func (r *Registry) flush(ctx context.Context) error {
	var (
		ui, cfgT []*Usage
		uiTouch  []catalog.IngestTokenTouch
		cfgTouch []catalog.IngestUsageTouch
		firstErr error
	)
	for _, u := range r.usage {
		// Clear before reading, so a touch during the flush stays dirty.
		if !u.dirty.Swap(false) {
			continue
		}
		at := time.Unix(u.last.Load(), 0).UTC()
		if u.id != "" {
			ui = append(ui, u)
			uiTouch = append(uiTouch, catalog.IngestTokenTouch{ID: u.id, At: at})
		}
		if u.config {
			cfgT = append(cfgT, u)
			cfgTouch = append(cfgTouch, catalog.IngestUsageTouch{Source: u.source, Fingerprint: u.fp, At: at})
		}
	}
	if err := r.cat.TouchIngestTokens(ctx, uiTouch); err != nil {
		firstErr = err
		for _, u := range ui {
			u.dirty.Store(true)
		}
	} else {
		for _, t := range uiTouch {
			if rw, ok := r.rows[t.ID]; ok && (!rw.LastUsedAt.Valid || t.At.After(rw.LastUsedAt.Time)) {
				rw.LastUsedAt.Time, rw.LastUsedAt.Valid = t.At, true
			}
		}
	}
	if err := r.cat.TouchIngestTokenUsage(ctx, cfgTouch); err != nil {
		if firstErr == nil {
			firstErr = err
		}
		for _, u := range cfgT {
			u.dirty.Store(true)
		}
	} else {
		for _, t := range cfgTouch {
			k := sourceFP{t.Source, t.Fingerprint}
			if t.At.After(r.stored[k]) {
				r.stored[k] = t.At
			}
		}
	}
	r.prune()
	return firstErr
}

// Purge deletes the tokens revoked more than RestoreWindow ago, with an
// audit entry each, and the usage rows of config tokens that are gone
// from the config and unused for RestoreWindow.
func (r *Registry) Purge(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.purge(ctx)
}

func (r *Registry) purge(ctx context.Context) error {
	cut := r.now().Add(-RestoreWindow)
	gone, err := r.cat.PurgeRevokedIngestTokens(ctx, cut)
	if err != nil {
		return err
	}
	for _, t := range gone {
		delete(r.rows, t.ID)
		if r.audit != nil {
			r.audit(ctx, audit.Event{
				Actor:   &audit.System,
				Action:  "ingest_token.delete",
				Target:  audit.Target{Type: "ingest_token", ID: t.ID, Name: t.Label},
				Details: map[string]any{"source": t.Source, "prefix": t.Prefix, "reason": "revoked 7 days ago"},
			})
		}
	}
	keep := map[sourceFP]bool{}
	for _, cs := range r.cfg {
		for _, h := range cs.hashes {
			keep[sourceFP{cs.name, fingerprintOf(h)}] = true
		}
	}
	if err := r.cat.PurgeIngestTokenUsage(ctx, func(s, fp string) bool { return keep[sourceFP{s, fp}] }, cut); err != nil {
		return err
	}
	for k, at := range r.stored {
		if !keep[k] && at.Before(cut) {
			delete(r.stored, k)
		}
	}
	return nil
}

// Run flushes last-used times every FlushEvery and purges every
// PurgeEvery until ctx ends. It does not flush on the way out: the
// caller's deferred Flush does, after the last requests finish.
func (r *Registry) Run(ctx context.Context) {
	t := time.NewTicker(r.FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.tick(ctx)
		}
	}
}

func (r *Registry) tick(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	if err := r.flush(ctx); err != nil && now.Sub(r.lastWarn) >= time.Minute {
		r.lastWarn = now
		r.logger.Warn("writing ingest token last-used times failed; will retry", "error", err)
	}
	if now.Sub(r.lastPurge) >= r.PurgeEvery {
		r.lastPurge = now
		if err := r.purge(ctx); err != nil {
			r.logger.Warn("purging revoked ingest tokens failed", "error", err)
		}
	}
}

// List returns every configured source in config order, then the
// sources not in the config that still have tokens, by name.
func (r *Registry) List() []SourceView {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]SourceView, 0, len(r.cfg))
	for _, cs := range r.cfg {
		v, _ := r.sourceView(cs.name)
		out = append(out, v)
	}
	var extra []string
	seen := map[string]bool{}
	for _, rw := range r.rows {
		if _, ok := r.configured[rw.Source]; !ok && !seen[rw.Source] {
			seen[rw.Source] = true
			extra = append(extra, rw.Source)
		}
	}
	sort.Strings(extra)
	for _, name := range extra {
		v, _ := r.sourceView(name)
		out = append(out, v)
	}
	return out
}

// Source returns one source's view; false when the source is neither
// configured nor has tokens.
func (r *Registry) Source(name string) (SourceView, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sourceView(name)
}

// TokenView is one UI token as the API and the tab show it.
type TokenView struct {
	ID           string
	Source       string
	Label        string
	Prefix       string
	CreatedAt    time.Time
	CreatedByID  string // "" when unknown (sign-in off)
	CreatedBy    string // the name, or "deleted user"
	LastUsedAt   *time.Time
	AlsoInConfig []string
	RevokedAt    *time.Time
	RevokedByID  string
	RevokedBy    string
	DeletesAt    *time.Time
}

// ConfigTokenView is one config or env token. The secret is never part
// of it.
type ConfigTokenView struct {
	Origins     []string
	EnvVar      string
	Fingerprint string
	LastUsedAt  *time.Time
}

// SourceView is one source as the API and the tab show it.
type SourceView struct {
	Name                string
	Configured          bool
	Endpoint            string
	RequireToken        bool
	RequireTokenSetting bool
	RequireLocked       bool
	Conflicts           int
	Tokens              []TokenView
	ConfigTokens        []ConfigTokenView
	Revoked             []TokenView
}

func timePtr(t time.Time) *time.Time { return &t }

// lastUsed is the later of the stored and the in-memory last use.
func lastUsed(stored time.Time, u *Usage) *time.Time {
	best := stored
	if u != nil {
		if s := u.last.Load(); s > 0 && (best.IsZero() || s > best.Unix()) {
			best = time.Unix(s, 0).UTC()
		}
	}
	if best.IsZero() {
		return nil
	}
	return timePtr(best)
}

// alsoInConfig lists the configured sources whose config tokens include
// the hash. Callers hold mu.
func (r *Registry) alsoInConfig(h [32]byte) []string {
	var out []string
	for _, cs := range r.cfg {
		for _, ch := range cs.hashes {
			if ch == h {
				out = append(out, cs.name)
				break
			}
		}
	}
	return out
}

func (r *Registry) tokenView(rw *row) TokenView {
	v := TokenView{ID: rw.ID, Source: rw.Source, Label: rw.Label, Prefix: rw.Prefix, CreatedAt: rw.CreatedAt.UTC(),
		CreatedByID: rw.CreatedBy, CreatedBy: rw.CreatedByName}
	var stored time.Time
	if rw.LastUsedAt.Valid {
		stored = rw.LastUsedAt.Time.UTC()
	}
	var u *Usage
	if rw.Active() {
		u = r.usage[usageKey{rw.Source, rw.hash}]
	}
	v.LastUsedAt = lastUsed(stored, u)
	v.AlsoInConfig = r.alsoInConfig(rw.hash)
	if rw.RevokedAt.Valid {
		at := rw.RevokedAt.Time.UTC()
		v.RevokedAt = timePtr(at)
		v.RevokedByID, v.RevokedBy = rw.RevokedBy, rw.RevokedByName
		v.DeletesAt = timePtr(at.Add(RestoreWindow))
	}
	return v
}

// sourceView builds one source's view. Callers hold mu.
func (r *Registry) sourceView(name string) (SourceView, bool) {
	idx, configured := r.configured[name]
	v := SourceView{Name: name, Configured: configured, Endpoint: "/ingest/" + name,
		RequireTokenSetting: r.settings[name], Tokens: []TokenView{}, ConfigTokens: []ConfigTokenView{}, Revoked: []TokenView{}}
	if configured {
		cs := r.cfg[idx]
		v.RequireLocked = len(cs.hashes) > 0
		v.RequireToken = v.RequireLocked || v.RequireTokenSetting
		for i, t := range cs.tokens {
			h := cs.hashes[i]
			fp := fingerprintOf(h)
			cv := ConfigTokenView{Origins: t.Origins, Fingerprint: fp,
				LastUsedAt: lastUsed(r.stored[sourceFP{name, fp}], r.usage[usageKey{name, h}])}
			for _, o := range t.Origins {
				if o == config.TokenOriginEnv {
					cv.EnvVar = config.EnvPrefix + "INGEST_TOKEN__" + name
				}
			}
			v.ConfigTokens = append(v.ConfigTokens, cv)
		}
	}
	var rows []*row
	for _, rw := range r.rows {
		if rw.Source == name {
			rows = append(rows, rw)
		}
	}
	if !configured && len(rows) == 0 {
		return SourceView{}, false
	}
	sort.Slice(rows, func(i, j int) bool {
		if !rows[i].CreatedAt.Equal(rows[j].CreatedAt) {
			return rows[i].CreatedAt.Before(rows[j].CreatedAt)
		}
		return rows[i].ID < rows[j].ID
	})
	for _, rw := range rows {
		tv := r.tokenView(rw)
		if rw.Active() {
			if len(tv.AlsoInConfig) > 0 {
				v.Conflicts++
			}
			v.Tokens = append(v.Tokens, tv)
		} else {
			v.Revoked = append(v.Revoked, tv)
		}
	}
	return v, true
}

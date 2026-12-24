package ingesttoken

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
)

func openCat(t *testing.T) *catalog.Catalog {
	t.Helper()
	c, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func cfgOf(sources ...config.Source) *config.Config { return &config.Config{Sources: sources} }

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newReg(t *testing.T, cat *catalog.Catalog, cfg *config.Config) (*Registry, *clock, *[]*Published) {
	t.Helper()
	var pubs []*Published
	r := NewRegistry(cat, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), func(p *Published) { pubs = append(pubs, p) })
	clk := &clock{t: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
	r.SetNow(clk.now)
	if err := r.Load(context.Background(), cfg, nil); err != nil {
		t.Fatal(err)
	}
	return r, clk, &pubs
}

func TestToken_NewFormat(t *testing.T) {
	tok, h, prefix, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(tok, "lpk_live_") || len(tok) != len("lpk_live_")+32 {
		t.Fatalf("token %q", tok)
	}
	if h != HashHex(tok) || len(h) != 64 || prefix != tok[:13] {
		t.Fatalf("hash %q prefix %q", h, prefix)
	}
	if fp := Fingerprint(tok); fp != h[:8] {
		t.Fatalf("fingerprint %q", fp)
	}
}

func TestRegistry_CreateMatchesAndRequire(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, _, pubs := newReg(t, cat, cfgOf(config.Source{Name: "default"}, config.Source{Name: "public"}))
	if r.Snapshot().Source("default").Required {
		t.Fatal("open source required")
	}
	c, err := r.Create(ctx, "", "default", "  fluent-bit ")
	if err != nil {
		t.Fatal(err)
	}
	if c.AutoOn || c.Token.Label != "fluent-bit" {
		t.Fatalf("created %+v", c)
	}
	sa := (*pubs)[len(*pubs)-1].Auth.Source("default")
	if sa.Required {
		t.Fatal("a UI token alone must not require")
	}
	if _, ok := sa.Match(c.Secret); !ok {
		t.Fatal("secret doesn't match")
	}
	if _, ok := r.Snapshot().Source("public").Match(c.Secret); ok {
		t.Fatal("matches another source")
	}
	if _, _, err := r.SetRequire(ctx, "", "default", true); err != nil {
		t.Fatal(err)
	}
	if !r.Snapshot().Source("default").Required {
		t.Fatal("setting ignored")
	}
	if _, err := r.Create(ctx, "", "nope", "x"); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("unknown source = %v", err)
	}
	if _, err := r.Create(ctx, "", "default", "fluent-bit"); !errors.Is(err, ErrConflict) {
		t.Fatalf("dup label = %v", err)
	}
	if _, err := r.Create(ctx, "", "default", "\x01"); !errors.Is(err, ErrInvalidLabel) {
		t.Fatalf("bad label = %v", err)
	}

	if _, err := r.Revoke(ctx, "", "default", c.Token.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Snapshot().Source("default").Match(c.Secret); ok {
		t.Fatal("revoked token matches")
	}
	if _, _, err := r.Rename(ctx, "default", c.Token.ID, "y"); !errors.Is(err, ErrRevoked) {
		t.Fatalf("rename revoked = %v", err)
	}
	if _, err := r.Restore(ctx, "default", c.Token.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Snapshot().Source("default").Match(c.Secret); !ok {
		t.Fatal("restored token doesn't match")
	}
	if _, err := r.Delete(ctx, "default", c.Token.ID); !errors.Is(err, ErrActive) {
		t.Fatalf("delete active = %v", err)
	}
	if _, err := r.Revoke(ctx, "", "public", c.Token.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("revoke via wrong source = %v", err)
	}
}

func TestRegistry_ConfigLocksAndAutoOn(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, _, _ := newReg(t, cat, cfgOf(config.Source{Name: "default", IngestTokens: []string{"cfg-secret"}}))
	if !r.Snapshot().Source("default").Required {
		t.Fatal("config tokens must require")
	}
	if _, ok := r.Snapshot().Source("default").Match("cfg-secret"); !ok {
		t.Fatal("config token doesn't match")
	}
	c, err := r.Create(ctx, "", "default", "ui")
	if err != nil || !c.AutoOn {
		t.Fatalf("auto-on = %v, %v", c.AutoOn, err)
	}
	set, _ := cat.ListIngestSourceSettings(ctx)
	if !set["default"] {
		t.Fatal("require_token not stored")
	}
	// Removing the config tokens keeps the source locked by the setting.
	r.ApplyConfig(cfgOf(config.Source{Name: "default"}), nil)
	if !r.Snapshot().Source("default").Required {
		t.Fatal("source opened when the config tokens went")
	}
	v, _ := r.Source("default")
	if v.RequireLocked || !v.RequireToken {
		t.Fatalf("view = %+v", v)
	}
}

func TestRegistry_ReloadLogsWhenSourceOpens(t *testing.T) {
	var buf bytes.Buffer
	cat := openCat(t)
	r := NewRegistry(cat, slog.New(slog.NewTextHandler(&buf, nil)), nil)
	if err := r.Load(context.Background(), cfgOf(config.Source{Name: "default", IngestTokens: []string{"a"}}), nil); err != nil {
		t.Fatal(err)
	}
	r.ApplyConfig(cfgOf(config.Source{Name: "default"}), nil)
	if !strings.Contains(buf.String(), "ingest source no longer requires a token") {
		t.Fatalf("log = %s", buf.String())
	}
}

func TestRegistry_NotInConfigAndDelete(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, _, _ := newReg(t, cat, cfgOf(config.Source{Name: "default"}, config.Source{Name: "staging"}))
	c, _ := r.Create(ctx, "", "staging", "ci")
	r.ApplyConfig(cfgOf(config.Source{Name: "default"}), nil)
	list := r.List()
	if len(list) != 2 || list[1].Name != "staging" || list[1].Configured {
		t.Fatalf("list = %+v", list)
	}
	if r.Snapshot().Source("staging") != nil {
		t.Fatal("removed source still in snapshot")
	}
	if _, err := r.Create(ctx, "", "staging", "x"); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("create on removed = %v", err)
	}
	if _, err := r.Delete(ctx, "staging", c.Token.ID); err != nil {
		t.Fatalf("delete active of removed source = %v", err)
	}
	if _, ok := r.Source("staging"); ok {
		t.Fatal("staging still listed")
	}
}

func TestRegistry_CrossSourceConflictAndUsage(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, clk, _ := newReg(t, cat, cfgOf(config.Source{Name: "a"}, config.Source{Name: "b"}))
	c, _ := r.Create(ctx, "", "a", "shared")
	// The same secret is now in b's config.
	r.ApplyConfig(cfgOf(config.Source{Name: "a"}, config.Source{Name: "b", IngestTokens: []string{c.Secret}}), nil)
	va, _ := r.Source("a")
	if va.Conflicts != 1 || len(va.Tokens[0].AlsoInConfig) != 1 || va.Tokens[0].AlsoInConfig[0] != "b" {
		t.Fatalf("a = %+v", va)
	}
	u, ok := r.Snapshot().Source("b").Match(c.Secret)
	if !ok {
		t.Fatal("b config token doesn't match")
	}
	u.Touch(clk.now().Unix())
	va, _ = r.Source("a")
	vb, _ := r.Source("b")
	if va.Tokens[0].LastUsedAt != nil {
		t.Fatal("an ingest on b moved a's last used")
	}
	if vb.ConfigTokens[0].LastUsedAt == nil {
		t.Fatal("b's last used not shown")
	}
}

func TestRegistry_FlushAndReload(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	cfg := cfgOf(config.Source{Name: "default", IngestTokens: []string{"cfg-secret"}})
	r, clk, _ := newReg(t, cat, cfg)
	c, _ := r.Create(ctx, "", "default", "ui")
	at := clk.now().Unix()
	u1, _ := r.Snapshot().Source("default").Match(c.Secret)
	u2, _ := r.Snapshot().Source("default").Match("cfg-secret")
	u1.Touch(at)
	u2.Touch(at)
	if err := r.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, _ := cat.GetIngestToken(ctx, c.Token.ID)
	if !got.LastUsedAt.Valid || got.LastUsedAt.Time.Unix() != at {
		t.Fatalf("ui last used = %v", got.LastUsedAt)
	}
	rows, _ := cat.ListIngestTokenUsage(ctx)
	if len(rows) != 1 || rows[0].Fingerprint != Fingerprint("cfg-secret") || rows[0].LastUsedAt.Unix() != at {
		t.Fatalf("usage = %+v", rows)
	}
	// A restart reads both back.
	r2, _, _ := newReg(t, cat, cfg)
	v, _ := r2.Source("default")
	if v.Tokens[0].LastUsedAt == nil || v.ConfigTokens[0].LastUsedAt == nil {
		t.Fatalf("after restart = %+v", v)
	}
}

func TestRegistry_FailedFlushRetries(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, clk, _ := newReg(t, cat, cfgOf(config.Source{Name: "default", IngestTokens: []string{"s"}}))
	u, _ := r.Snapshot().Source("default").Match("s")
	u.Touch(clk.now().Unix())
	if _, err := cat.DB().ExecContext(ctx, `ALTER TABLE ingest_token_usage RENAME TO usage_away`); err != nil {
		t.Fatal(err)
	}
	if err := r.Flush(ctx); err == nil {
		t.Fatal("flush should fail")
	}
	if !u.dirty.Load() {
		t.Fatal("failed batch not marked dirty")
	}
	if _, err := cat.DB().ExecContext(ctx, `ALTER TABLE usage_away RENAME TO ingest_token_usage`); err != nil {
		t.Fatal(err)
	}
	if err := r.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	rows, _ := cat.ListIngestTokenUsage(ctx)
	if len(rows) != 1 {
		t.Fatalf("retry wrote %d rows", len(rows))
	}
}

func TestRegistry_FailedUIFlushRetries(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, clk, _ := newReg(t, cat, cfgOf(config.Source{Name: "default"}))
	c, _ := r.Create(ctx, "", "default", "ui")
	u, ok := r.Snapshot().Source("default").Match(c.Secret)
	if !ok {
		t.Fatal("no match")
	}
	u.Touch(clk.now().Unix())
	if _, err := cat.DB().ExecContext(ctx, `CREATE TRIGGER fail_touch BEFORE UPDATE OF last_used_at ON ingest_tokens BEGIN SELECT RAISE(FAIL, 'x'); END`); err != nil {
		t.Fatal(err)
	}
	if err := r.Flush(ctx); err == nil {
		t.Fatal("flush should fail")
	}
	if !u.dirty.Load() {
		t.Fatal("failed UI batch not marked dirty")
	}
	if _, err := cat.DB().ExecContext(ctx, `DROP TRIGGER fail_touch`); err != nil {
		t.Fatal(err)
	}
	if err := r.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, _ := cat.GetIngestToken(ctx, c.Token.ID)
	if !got.LastUsedAt.Valid || got.LastUsedAt.Time.Unix() != clk.now().Unix() {
		t.Fatalf("retry last used = %v", got.LastUsedAt)
	}
}

func TestRegistry_FailedAutoOnFailsTheCreate(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, _, _ := newReg(t, cat, cfgOf(config.Source{Name: "default", IngestTokens: []string{"cfg"}}))
	if _, err := cat.DB().ExecContext(ctx, `CREATE TRIGGER fail_require BEFORE INSERT ON ingest_source_settings BEGIN SELECT RAISE(FAIL, 'x'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Create(ctx, "", "default", "ui"); err == nil {
		t.Fatal("create succeeded without storing require_token")
	}
	if v, _ := r.Source("default"); len(v.Tokens) != 0 {
		t.Fatalf("token kept after a failed create: %+v", v.Tokens)
	}
	if rows, _ := cat.ListIngestTokens(ctx); len(rows) != 0 {
		t.Fatalf("catalog kept %d tokens", len(rows))
	}
	if _, err := cat.DB().ExecContext(ctx, `DROP TRIGGER fail_require`); err != nil {
		t.Fatal(err)
	}
	if c, err := r.Create(ctx, "", "default", "ui"); err != nil || !c.AutoOn {
		t.Fatalf("create after = %+v, %v", c, err)
	}
}

// When the rollback's delete fails too, the token is revoked rather
// than left active and unseen in the catalog.
func TestRegistry_FailedAutoOnRollbackRevokesWhenDeleteFails(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, _, _ := newReg(t, cat, cfgOf(config.Source{Name: "default", IngestTokens: []string{"cfg"}}))
	for _, q := range []string{
		`CREATE TRIGGER fail_require BEFORE INSERT ON ingest_source_settings BEGIN SELECT RAISE(FAIL, 'x'); END`,
		`CREATE TRIGGER fail_delete BEFORE DELETE ON ingest_tokens BEGIN SELECT RAISE(FAIL, 'x'); END`,
	} {
		if _, err := cat.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Create(ctx, "", "default", "ui"); err == nil {
		t.Fatal("create succeeded without storing require_token")
	}
	v, _ := r.Source("default")
	if len(v.Tokens) != 0 || len(v.Revoked) != 1 || v.Revoked[0].Label != "ui" {
		t.Fatalf("after a failed rollback: tokens %+v, revoked %+v", v.Tokens, v.Revoked)
	}
	rows, _ := cat.ListIngestTokens(ctx)
	if len(rows) != 1 || !rows[0].RevokedAt.Valid {
		t.Fatalf("catalog rows = %+v", rows)
	}
	if r.Snapshot().Source("default").Required != true {
		t.Fatal("config-locked source not required")
	}
	// The label is free again for a new token.
	if _, err := cat.DB().ExecContext(ctx, `DROP TRIGGER fail_require`); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Create(ctx, "", "default", "ui"); err != nil {
		t.Fatalf("create after = %v", err)
	}
}

func TestRegistry_RestoreRefusedAfterWindow(t *testing.T) {
	ctx := context.Background()
	r, clk, _ := newReg(t, openCat(t), cfgOf(config.Source{Name: "default"}))
	c, _ := r.Create(ctx, "", "default", "old")
	_, _ = r.Revoke(ctx, "", "default", c.Token.ID)
	clk.add(RestoreWindow - time.Second)
	if _, err := r.Restore(ctx, "default", c.Token.ID); err != nil {
		t.Fatalf("restore inside the window = %v", err)
	}
	_, _ = r.Revoke(ctx, "", "default", c.Token.ID)
	clk.add(RestoreWindow)
	if _, err := r.Restore(ctx, "default", c.Token.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("restore after the window = %v", err)
	}
}

func TestRegistry_PurgeRevokedWithAudit(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r, clk, _ := newReg(t, cat, cfgOf(config.Source{Name: "default"}))
	var events []audit.Event
	r.SetAudit(func(_ context.Context, e audit.Event) { events = append(events, e) })
	c, _ := r.Create(ctx, "", "default", "old")
	_, _ = r.Revoke(ctx, "", "default", c.Token.ID)
	clk.add(6 * 24 * time.Hour)
	if err := r.Purge(ctx); err != nil || len(events) != 0 {
		t.Fatalf("early purge = %v, %d events", err, len(events))
	}
	clk.add(2 * 24 * time.Hour)
	if err := r.Purge(ctx); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Action != "ingest_token.delete" || events[0].Actor.Kind != audit.System.Kind {
		t.Fatalf("events = %+v", events)
	}
	if _, ok := r.Source("default"); !ok {
		t.Fatal("configured source vanished")
	}
	if v, _ := r.Source("default"); len(v.Revoked) != 0 {
		t.Fatal("purged token still shown")
	}
}

func TestUsage_TouchConcurrent(t *testing.T) {
	var u Usage
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := int64(0); i < 1000; i++ {
				u.Touch(100 + i/100)
			}
		}(g)
	}
	wg.Wait()
	// The last store can step back by a second (see Touch).
	if got := u.last.Load(); got < 108 || got > 109 || !u.dirty.Load() {
		t.Fatalf("last = %d", got)
	}
	u.dirty.Store(false)
	u.Touch(50)
	if u.dirty.Load() {
		t.Fatal("an older touch marked dirty")
	}
}

func TestRegistry_ConcurrentTouchAndWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cat := openCat(t)
	r := NewRegistry(cat, nil, nil)
	var mu sync.Mutex
	var snap *Published
	r.SetSink(func(p *Published) { mu.Lock(); snap = p; mu.Unlock() })
	_ = r.Load(ctx, cfgOf(config.Source{Name: "default", IngestTokens: []string{"s"}}), nil)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				mu.Lock()
				p := snap
				mu.Unlock()
				if u, ok := p.Auth.Source("default").Match("s"); ok {
					u.Touch(time.Now().Unix())
				}
			}
		}()
	}
	// Reloads race the writes and the readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			tokens := []string{"s"}
			if i%2 == 1 {
				tokens = append(tokens, "t")
			}
			r.ApplyConfig(cfgOf(config.Source{Name: "default", IngestTokens: tokens}, config.Source{Name: "other"}), nil)
		}
	}()
	for i := 0; i < 5; i++ {
		c, err := r.Create(ctx, "", "default", "l"+string(rune('a'+i)))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r.Revoke(ctx, "", "default", c.Token.ID)
		_ = r.Flush(ctx)
		_ = r.List()
	}
	wg.Wait()
}

func TestStaticPublished(t *testing.T) {
	p := StaticPublished(nil, map[string][]string{"a": {"x"}, "b": nil})
	if !p.Auth.Source("a").Required || p.Auth.Source("b") != nil {
		t.Fatal("static snapshot wrong")
	}
	if _, ok := p.Auth.Source("a").Match("x"); !ok {
		t.Fatal("no match")
	}
	var nilAuth *SourceAuth
	if _, ok := nilAuth.Match("x"); ok {
		t.Fatal("nil matched")
	}
}

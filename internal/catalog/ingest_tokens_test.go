package catalog

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func ingest160Token(id, source, label string) IngestToken {
	return IngestToken{ID: id, Source: source, Label: label, TokenHash: "hash-" + id, Prefix: "lpk_live_" + id,
		CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 600, time.UTC)}
}

func TestIngestTokensMigration_UpgradeFromV11(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.db")
	old, err := Open(ctx, path, CoreMigrations()[:11])
	if err != nil {
		t.Fatal(err)
	}
	old.Close()
	c, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	defer c.Close()
	if toks, err := c.ListIngestTokens(ctx); err != nil || len(toks) != 0 {
		t.Fatalf("ListIngestTokens = %v, %v", toks, err)
	}
}

func TestIngestTokens_CreateListAndJoinNames(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	u := auth157User(t, c, "u1", "alice", UserKindPerson, RoleAdmin)
	tok := ingest160Token("t1", "default", "fluent-bit")
	tok.CreatedBy = u.ID
	if err := c.CreateIngestToken(ctx, tok, MaxActiveIngestTokens); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateIngestToken(ctx, ingest160Token("t2", "default", "vector"), MaxActiveIngestTokens); err != nil {
		t.Fatal(err)
	}
	got, err := c.ListIngestTokens(ctx)
	if err != nil || len(got) != 2 {
		t.Fatalf("list = %v, %v", got, err)
	}
	if got[0].CreatedByName != "alice" || got[1].CreatedByName != "" {
		t.Fatalf("names = %q %q", got[0].CreatedByName, got[1].CreatedByName)
	}
	if !got[0].CreatedAt.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("created_at = %v, want whole seconds", got[0].CreatedAt)
	}
	if _, err := c.db.ExecContext(ctx, `DELETE FROM users WHERE id = 'u1'`); err != nil {
		t.Fatal(err)
	}
	one, err := c.GetIngestToken(ctx, "t1")
	if err != nil || one.CreatedByName != "deleted user" {
		t.Fatalf("after user delete = %q, %v", one.CreatedByName, err)
	}
	if _, err := c.GetIngestToken(ctx, "nope"); !errors.Is(err, ErrIngestTokenNotFound) {
		t.Fatalf("missing = %v", err)
	}
}

func TestIngestTokens_LabelConflictOnlyAmongActive(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	if err := c.CreateIngestToken(ctx, ingest160Token("t1", "default", "a"), 50); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateIngestToken(ctx, ingest160Token("t2", "default", "a"), 50); !errors.Is(err, ErrTokenConflict) {
		t.Fatalf("same label = %v", err)
	}
	if err := c.CreateIngestToken(ctx, ingest160Token("t3", "other", "a"), 50); err != nil {
		t.Fatalf("other source = %v", err)
	}
	if err := c.RevokeIngestToken(ctx, "t1", time.Now(), ""); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateIngestToken(ctx, ingest160Token("t4", "default", "a"), 50); err != nil {
		t.Fatalf("after revoke = %v", err)
	}
	if err := c.RestoreIngestToken(ctx, "t1", 50); !errors.Is(err, ErrTokenConflict) {
		t.Fatalf("restore over a taken label = %v", err)
	}
	if err := c.RenameIngestToken(ctx, "t3", "b"); err != nil {
		t.Fatal(err)
	}
	if err := c.RenameIngestToken(ctx, "t1", "z"); !errors.Is(err, ErrIngestTokenNotFound) {
		t.Fatalf("rename revoked = %v", err)
	}
	if err := c.CreateIngestToken(ctx, IngestToken{ID: "t5", Source: "x", Label: "y", TokenHash: "hash-t4", Prefix: "p", CreatedAt: time.Now()}, 50); err == nil || errors.Is(err, ErrTokenConflict) {
		t.Fatalf("hash collision = %v, want an internal error", err)
	}
}

func TestIngestTokens_LimitHoldsUnderConcurrency(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- c.CreateIngestToken(ctx, ingest160Token(fmt.Sprintf("t%d", i), "default", fmt.Sprintf("l%d", i)), 3)
		}(i)
	}
	wg.Wait()
	close(errs)
	ok := 0
	for err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, ErrTokenLimit):
		default:
			// SQLite may report a busy writer; that's not a limit breach.
			t.Logf("create: %v", err)
		}
	}
	got, _ := c.ListIngestTokens(ctx)
	if ok > 3 || len(got) > 3 {
		t.Fatalf("created %d (%d rows), limit 3", ok, len(got))
	}
}

func TestIngestTokens_RestoreChecksLimit(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	_ = c.CreateIngestToken(ctx, ingest160Token("t1", "default", "a"), 1)
	_ = c.RevokeIngestToken(ctx, "t1", time.Now(), "")
	_ = c.CreateIngestToken(ctx, ingest160Token("t2", "default", "b"), 1)
	if err := c.RestoreIngestToken(ctx, "t1", 1); !errors.Is(err, ErrTokenLimit) {
		t.Fatalf("restore at limit = %v", err)
	}
	if err := c.RestoreIngestToken(ctx, "t2", 1); !errors.Is(err, ErrIngestTokenNotFound) {
		t.Fatalf("restore active = %v", err)
	}
	if err := c.RevokeIngestToken(ctx, "t1", time.Now(), ""); !errors.Is(err, ErrIngestTokenNotFound) {
		t.Fatalf("revoke revoked = %v", err)
	}
}

func TestIngestTokens_PurgeRevoked(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	now := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, id := range []string{"old", "new", "live"} {
		_ = c.CreateIngestToken(ctx, ingest160Token(id, "default", id), 50)
	}
	_ = c.RevokeIngestToken(ctx, "old", now.Add(-8*24*time.Hour), "")
	_ = c.RevokeIngestToken(ctx, "new", now.Add(-6*24*time.Hour), "")
	gone, err := c.PurgeRevokedIngestTokens(ctx, now.Add(-7*24*time.Hour))
	if err != nil || len(gone) != 1 || gone[0].ID != "old" {
		t.Fatalf("purge = %v, %v", gone, err)
	}
	got, _ := c.ListIngestTokens(ctx)
	if len(got) != 2 {
		t.Fatalf("left %d rows", len(got))
	}
	if err := c.DeleteIngestToken(ctx, "live"); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteIngestToken(ctx, "live"); !errors.Is(err, ErrIngestTokenNotFound) {
		t.Fatalf("delete twice = %v", err)
	}
}

func TestIngestTokens_SourceSettings(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	if err := c.SetIngestSourceRequire(ctx, "default", true, time.Now(), ""); err != nil {
		t.Fatal(err)
	}
	_ = c.SetIngestSourceRequire(ctx, "public", true, time.Now(), "")
	_ = c.SetIngestSourceRequire(ctx, "public", false, time.Now(), "")
	got, err := c.ListIngestSourceSettings(ctx)
	if err != nil || !got["default"] || got["public"] || len(got) != 2 {
		t.Fatalf("settings = %v, %v", got, err)
	}
}

func TestIngestTokens_TouchNeverMovesBack(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	_ = c.CreateIngestToken(ctx, ingest160Token("t1", "default", "a"), 50)
	t1 := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	if err := c.TouchIngestTokens(ctx, []IngestTokenTouch{{ID: "t1", At: t1}}); err != nil {
		t.Fatal(err)
	}
	_ = c.TouchIngestTokens(ctx, []IngestTokenTouch{{ID: "t1", At: t1.Add(-time.Hour)}})
	got, _ := c.GetIngestToken(ctx, "t1")
	if !got.LastUsedAt.Valid || !got.LastUsedAt.Time.Equal(t1) {
		t.Fatalf("last_used_at = %v", got.LastUsedAt)
	}

	if err := c.TouchIngestTokenUsage(ctx, []IngestUsageTouch{{Source: "default", Fingerprint: "3e1a07c2", At: t1}}); err != nil {
		t.Fatal(err)
	}
	_ = c.TouchIngestTokenUsage(ctx, []IngestUsageTouch{{Source: "default", Fingerprint: "3e1a07c2", At: t1.Add(-time.Hour)}})
	_ = c.TouchIngestTokenUsage(ctx, []IngestUsageTouch{{Source: "public", Fingerprint: "3e1a07c2", At: t1.Add(-48 * time.Hour)}})
	rows, err := c.ListIngestTokenUsage(ctx)
	if err != nil || len(rows) != 2 {
		t.Fatalf("usage = %v, %v", rows, err)
	}
	for _, r := range rows {
		if r.Source == "default" && !r.LastUsedAt.Equal(t1) {
			t.Fatalf("usage moved back: %v", r.LastUsedAt)
		}
	}
	keep := func(source, fp string) bool { return source == "default" }
	if err := c.PurgeIngestTokenUsage(ctx, keep, t1.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	rows, _ = c.ListIngestTokenUsage(ctx)
	if len(rows) != 1 || rows[0].Source != "default" {
		t.Fatalf("after purge = %v", rows)
	}
}

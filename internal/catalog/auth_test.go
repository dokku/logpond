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

func auth157Open(t *testing.T) (*Catalog, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "catalog.db")
	c, err := Open(context.Background(), path, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, path
}

func auth157User(t *testing.T, c *Catalog, id, name, kind, role string) User {
	t.Helper()
	u := User{ID: id, Username: name, Kind: kind, Source: UserSourceBuiltin, Role: role, PasswordHash: "h", CreatedVia: CreatedViaAdmin}
	if kind == UserKindService {
		u.Source, u.PasswordHash = UserSourceService, ""
	}
	if err := c.CreateUser(context.Background(), u); err != nil {
		t.Fatalf("CreateUser %s: %v", name, err)
	}
	got, err := c.GetUser(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestAuthMigration_UpgradeKeepsContentWithNullCreators(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.db")
	old, err := Open(ctx, path, CoreMigrations()[:4])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.DB().ExecContext(ctx, `INSERT INTO saved_queries(id, name, query_json, created_at) VALUES ('sq', 'kept', '{}', ?)`, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	old.Close()
	c, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	defer c.Close()
	qs, err := c.ListSavedQueries(ctx)
	if err != nil || len(qs) != 1 || qs[0].CreatedBy != "" {
		t.Fatalf("ListSavedQueries = %+v, %v", qs, err)
	}
	for _, table := range []string{"users", "sessions", "api_tokens", "auth_secrets", "audit_events"} {
		if !hasTable(t, c, table) {
			t.Errorf("missing table %s", table)
		}
	}
}

func TestUsers_CaseInsensitiveNamesAndCreators(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	auth157User(t, c, "u1", "Kim", UserKindPerson, RoleAdmin)
	err := c.CreateUser(ctx, User{ID: "u2", Username: "kim", Kind: UserKindPerson, Source: UserSourceBuiltin, Role: RoleViewer, CreatedVia: CreatedViaAdmin})
	if !errors.Is(err, ErrUserConflict) {
		t.Fatalf("duplicate name: %v, want ErrUserConflict", err)
	}
	if u, err := c.GetUserByName(ctx, "KIM"); err != nil || u.ID != "u1" {
		t.Fatalf("GetUserByName = %+v, %v", u, err)
	}
	if err := c.InsertSavedQuery(ctx, SavedQuery{ID: "sq", Name: "q", QueryJSON: `{}`, CreatedBy: "u1"}); err != nil {
		t.Fatal(err)
	}
	if err := c.UpsertAlert(ctx, AlertRule{SavedQueryID: "sq", Enabled: true, Comparator: "above", Threshold: 1, Window: "5m", Delivery: "webhook", Target: "https://x", CreatedBy: "u1"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	// An edit by someone else keeps the original creator.
	if err := c.UpsertAlert(ctx, AlertRule{SavedQueryID: "sq", Enabled: true, Comparator: "above", Threshold: 2, Window: "5m", Delivery: "webhook", Target: "https://x", CreatedBy: "u9"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if a, _ := c.GetAlert(ctx, "sq"); a.CreatedBy != "u1" {
		t.Errorf("alert creator = %q, want u1", a.CreatedBy)
	}
	if err := c.InsertFacetSet(ctx, FacetSet{ID: "fs", Name: "f", FacetsJSON: `[]`, CreatedBy: "u1"}); err != nil {
		t.Fatal(err)
	}
	n, err := c.CountCreatedBy(ctx, "u1")
	if err != nil || n != (CreatedCounts{1, 1, 1}) {
		t.Fatalf("CountCreatedBy = %+v, %v", n, err)
	}
	names, err := c.UsernamesByID(ctx, []string{"u1", "gone", ""})
	if err != nil || names["u1"] != "Kim" || len(names) != 1 {
		t.Fatalf("UsernamesByID = %v, %v", names, err)
	}
}

func TestUsers_LastAdminGuards(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	auth157User(t, c, "a1", "admin", UserKindPerson, RoleAdmin)
	auth157User(t, c, "svc", "robot", UserKindService, RoleAdmin)
	if _, err := c.UpdateUserRole(ctx, "a1", RoleViewer); !errors.Is(err, ErrLastAdmin) {
		t.Errorf("demote last admin: %v", err)
	}
	if _, _, err := c.SetUserDisabled(ctx, "a1", true); !errors.Is(err, ErrLastAdmin) {
		t.Errorf("disable last admin: %v", err)
	}
	if _, _, _, err := c.DeleteUser(ctx, "a1"); !errors.Is(err, ErrLastAdmin) {
		t.Errorf("delete last admin: %v", err)
	}
	auth157User(t, c, "a2", "second", UserKindPerson, RoleAdmin)
	if _, err := c.UpdateUserRole(ctx, "a1", RoleViewer); err != nil {
		t.Errorf("demote with a second admin: %v", err)
	}
	if n, _ := c.CountEnabledAdmins(ctx); n != 1 {
		t.Errorf("CountEnabledAdmins = %d, want 1 (service admins don't count)", n)
	}
}

func TestUsers_DeleteCascadesAndKeepsContent(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	auth157User(t, c, "a1", "admin", UserKindPerson, RoleAdmin)
	auth157User(t, c, "v1", "viewer", UserKindPerson, RoleViewer)
	now := time.Now().UTC()
	if _, err := c.CreateSession(ctx, Session{IDHash: "s1", UserID: "v1", CreatedAt: now, LastSeenAt: now, ExpiresAt: now.Add(time.Hour), AbsoluteExpiresAt: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateAPIToken(ctx, APIToken{ID: "t1", UserID: "v1", Name: "x", TokenHash: "th", Prefix: "p"}); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertSavedQuery(ctx, SavedQuery{ID: "sq", Name: "q", QueryJSON: `{}`, CreatedBy: "v1"}); err != nil {
		t.Fatal(err)
	}
	_, hashes, tokens, err := c.DeleteUser(ctx, "v1")
	if err != nil || len(hashes) != 1 || len(tokens) != 1 {
		t.Fatalf("DeleteUser = %v %v %v", hashes, tokens, err)
	}
	if _, _, err := c.LookupSession(ctx, "s1"); !errors.Is(err, ErrUserNotFound) {
		t.Errorf("session survived: %v", err)
	}
	if _, _, err := c.LookupAPIToken(ctx, "th"); !errors.Is(err, ErrUserNotFound) {
		t.Errorf("token survived: %v", err)
	}
	qs, _ := c.ListSavedQueries(ctx)
	if len(qs) != 1 || qs[0].CreatedBy != "v1" {
		t.Errorf("content after delete = %+v", qs)
	}
}

func TestTokens_ConflictAndConcurrentLimit(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	auth157User(t, c, "u", "user", UserKindPerson, RoleViewer)
	if err := c.CreateAPIToken(ctx, APIToken{ID: "t0", UserID: "u", Name: "dup", TokenHash: "h0", Prefix: "p"}); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateAPIToken(ctx, APIToken{ID: "tx", UserID: "u", Name: "dup", TokenHash: "hx", Prefix: "p"}); !errors.Is(err, ErrTokenConflict) {
		t.Fatalf("duplicate name: %v", err)
	}
	for i := 1; i < MaxTokensPerUser-1; i++ {
		if err := c.CreateAPIToken(ctx, APIToken{ID: fmt.Sprintf("t%d", i), UserID: "u", Name: fmt.Sprintf("n%d", i), TokenHash: fmt.Sprintf("h%d", i), Prefix: "p"}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = c.CreateAPIToken(ctx, APIToken{ID: fmt.Sprintf("race%d", i), UserID: "u", Name: fmt.Sprintf("race%d", i), TokenHash: fmt.Sprintf("rh%d", i), Prefix: "p"})
		}(i)
	}
	wg.Wait()
	ok, limited := 0, 0
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, ErrTokenLimit):
			limited++
		default:
			t.Fatalf("unexpected: %v", err)
		}
	}
	if ok != 1 || limited != 1 {
		t.Fatalf("concurrent 50th: ok=%d limited=%d", ok, limited)
	}
	ts, _ := c.ListAPITokens(ctx, "u")
	if len(ts) != MaxTokensPerUser {
		t.Fatalf("tokens = %d", len(ts))
	}
}

func TestSessions_CapEvictsOldest(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	auth157User(t, c, "u", "user", UserKindPerson, RoleViewer)
	base := time.Now().UTC()
	for i := 0; i < MaxSessionsPerUser; i++ {
		at := base.Add(time.Duration(i) * time.Second)
		ev, err := c.CreateSession(ctx, Session{IDHash: fmt.Sprintf("s%02d", i), UserID: "u", CreatedAt: at, LastSeenAt: at, ExpiresAt: at.Add(time.Hour), AbsoluteExpiresAt: at.Add(time.Hour)})
		if err != nil || len(ev) != 0 {
			t.Fatalf("session %d: %v %v", i, ev, err)
		}
	}
	at := base.Add(time.Hour)
	ev, err := c.CreateSession(ctx, Session{IDHash: "new", UserID: "u", CreatedAt: at, LastSeenAt: at, ExpiresAt: at.Add(time.Hour), AbsoluteExpiresAt: at.Add(time.Hour)})
	if err != nil || len(ev) != 1 || ev[0] != "s00" {
		t.Fatalf("51st session evicted %v, %v; want [s00]", ev, err)
	}
	if n, _ := c.DeleteExpiredSessions(ctx, at.Add(30*time.Minute)); n != MaxSessionsPerUser-1 {
		t.Errorf("DeleteExpiredSessions = %d", n)
	}
}

func TestBootstrapAdmin_Paths(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	res, err := c.BootstrapAdmin(ctx, "b1", "boss", "hash")
	if err != nil || !res.Created || res.User.Role != RoleAdmin || !res.User.MustChangePassword {
		t.Fatalf("create: %+v %v", res, err)
	}
	if _, _, err := c.SetUserDisabled(ctx, "b1", true); !errors.Is(err, ErrLastAdmin) {
		t.Fatalf("disable: %v", err)
	}
	// Recovery of a disabled account revokes its tokens.
	if _, err := c.DB().ExecContext(ctx, `UPDATE users SET disabled = 1 WHERE id = 'b1'`); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateAPIToken(ctx, APIToken{ID: "t", UserID: "b1", Name: "n", TokenHash: "h", Prefix: "p"}); err != nil {
		t.Fatal(err)
	}
	res, err = c.BootstrapAdmin(ctx, "ignored", "BOSS", "hash2")
	if err != nil || !res.Recovered || res.RevokedTokens != 1 || res.User.Disabled {
		t.Fatalf("recover: %+v %v", res, err)
	}
	// A proxy user is converted; a service account is refused.
	if _, _, err := c.EnsureProxyUser(ctx, "p1", "proxied"); err != nil {
		t.Fatal(err)
	}
	res, err = c.BootstrapAdmin(ctx, "x", "proxied", "h")
	if err != nil || !res.Converted || res.User.Source != UserSourceBuiltin {
		t.Fatalf("convert: %+v %v", res, err)
	}
	auth157User(t, c, "svc", "robot", UserKindService, RoleViewer)
	if _, err := c.BootstrapAdmin(ctx, "y", "robot", "h"); !errors.Is(err, ErrServiceAccountName) {
		t.Fatalf("service: %v", err)
	}
}

func TestEnsureProxyUser_CreatesOnce(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	u, created, err := c.EnsureProxyUser(ctx, "p1", "alice@example.com")
	if err != nil || !created || u.Source != UserSourceProxy || u.Role != RoleViewer || u.CreatedVia != CreatedViaProxy {
		t.Fatalf("first: %+v %v %v", u, created, err)
	}
	u2, created, err := c.EnsureProxyUser(ctx, "p2", "Alice@example.com")
	if err != nil || created || u2.ID != "p1" {
		t.Fatalf("second: %+v %v %v", u2, created, err)
	}
}

func TestAudit_InsertListPurgeAndReader(t *testing.T) {
	ctx := context.Background()
	c, path := auth157Open(t)
	now := time.Now().UTC()
	var batch []AuditEvent
	for i := 0; i < 5; i++ {
		batch = append(batch, AuditEvent{At: now.Add(time.Duration(i) * time.Second), ActorName: "kim", ActorKind: "person", AuthMethod: "session", Action: "user.create", Outcome: "success"})
	}
	batch = append(batch, AuditEvent{At: now.Add(-100 * 24 * time.Hour), ActorName: "old", ActorKind: "system", AuthMethod: "none", Action: "retention.run", Outcome: "success"})
	if err := c.InsertAuditEvents(ctx, batch); err != nil {
		t.Fatal(err)
	}
	r, err := OpenReader(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	f := AuditFilter{From: now.Add(-time.Hour), To: now.Add(time.Hour)}
	page, err := r.ListAuditEvents(ctx, f, 0, 3)
	if err != nil || len(page) != 3 || page[0].ID < page[2].ID {
		t.Fatalf("page 1 = %+v, %v", page, err)
	}
	page2, err := r.ListAuditEvents(ctx, f, page[2].ID, 3)
	if err != nil || len(page2) != 2 {
		t.Fatalf("page 2 = %d, %v", len(page2), err)
	}
	vals, more, err := r.AuditFacet(ctx, f, "actor_name", 10)
	if err != nil || len(vals) != 1 || vals[0].Count != 5 || more != 0 {
		t.Fatalf("facet = %+v %d %v", vals, more, err)
	}
	if _, err := r.DB().ExecContext(ctx, `DELETE FROM audit_events`); err == nil {
		t.Fatal("reader accepted a write")
	}
	n, err := c.DeleteAuditEventsBefore(ctx, now.Add(-90*24*time.Hour), 2)
	if err != nil || n != 1 {
		t.Fatalf("purge = %d, %v", n, err)
	}
}

func TestSessionSecret_GeneratedOnce(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	calls := 0
	gen := func() ([]byte, error) {
		calls++
		return []byte(fmt.Sprintf("secret-%d-0123456789abcdef0123456789", calls)), nil
	}
	a, err := c.SessionSecret(ctx, gen)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := c.SessionSecret(ctx, gen)
	if string(a) != string(b) || calls != 1 {
		t.Fatalf("secret changed or regenerated: %q %q %d", a, b, calls)
	}
}

func TestListUsers_TokenAggregates(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	auth157User(t, c, "u", "user", UserKindPerson, RoleViewer)
	if err := c.CreateAPIToken(ctx, APIToken{ID: "t", UserID: "u", Name: "n", TokenHash: "h", Prefix: "p"}); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := c.TouchAPIToken(ctx, "t", "u", at); err != nil {
		t.Fatal(err)
	}
	us, err := c.ListUsers(ctx)
	if err != nil || len(us) != 1 || us[0].TokenCount != 1 || !us[0].TokensLastUsedAt.Valid || !us[0].TokensLastUsedAt.Time.Equal(at) {
		t.Fatalf("ListUsers = %+v, %v", us, err)
	}
}

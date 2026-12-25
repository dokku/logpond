package catalog

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func extract159Version(source, fields string) SourceExtractVersion {
	return SourceExtractVersion{Source: source, FieldsJSON: fields, Action: "save",
		CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 600, time.UTC)}
}

// The registered versions run from 1 to N with no number skipped. A
// migration registered above a missing number would make every catalog
// that ran it refuse the missing one later (ErrMigrationOutOfOrder).
// v5 was never used and is the one hole history already has.
func TestCoreMigrationsHaveNoGap(t *testing.T) {
	want := 1
	for _, m := range CoreMigrations() {
		if want == 5 {
			want++
		}
		if m.Version != want {
			t.Fatalf("v%d registered without v%d", m.Version, want)
		}
		want++
	}
}

func TestSourceExtractMigration_UpgradeFromPrevious(t *testing.T) {
	ctx := context.Background()
	all := CoreMigrations()
	at := -1
	for i, m := range all {
		if m.Version == sourceExtractMigration().Version {
			at = i
		}
	}
	if at < 1 {
		t.Fatal("source extract migration is not registered")
	}
	path := filepath.Join(t.TempDir(), "catalog.db")
	old, err := Open(ctx, path, all[:at])
	if err != nil {
		t.Fatal(err)
	}
	old.Close()
	c, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	defer c.Close()
	if vs, err := c.ListSourceExtractVersions(ctx); err != nil || len(vs) != 0 {
		t.Fatalf("ListSourceExtractVersions = %v, %v", vs, err)
	}
}

func TestSourceExtract_AppendListAndNames(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	u := auth157User(t, c, "u1", "alice", UserKindPerson, RoleAdmin)
	v := extract159Version("dokku", `{"service":["app"]}`)
	v.CreatedBy = u.ID
	got, err := c.AppendSourceExtractVersion(ctx, v, 0, 11)
	if err != nil || got.Revision != 1 {
		t.Fatalf("append = %+v, %v", got, err)
	}
	r := extract159Version("dokku", `{}`)
	r.Action, r.RestoredFrom = "restore", 1
	if got, err = c.AppendSourceExtractVersion(ctx, r, 1, 11); err != nil || got.Revision != 2 {
		t.Fatalf("append 2 = %+v, %v", got, err)
	}
	if _, err := c.AppendSourceExtractVersion(ctx, extract159Version("other", `{}`), 0, 11); err != nil {
		t.Fatal(err)
	}
	list, err := c.ListSourceExtractVersions(ctx)
	if err != nil || len(list) != 3 {
		t.Fatalf("list = %v, %v", list, err)
	}
	if list[0].Source != "dokku" || list[0].Revision != 2 || list[0].RestoredFrom != 1 || list[0].Action != "restore" || list[0].CreatedByName != "" {
		t.Fatalf("newest = %+v", list[0])
	}
	if list[1].Revision != 1 || list[1].CreatedByName != "alice" || list[1].RestoredFrom != 0 {
		t.Fatalf("oldest = %+v", list[1])
	}
	if !list[1].CreatedAt.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("created_at = %v, want whole seconds", list[1].CreatedAt)
	}
	if _, err := c.db.ExecContext(ctx, `DELETE FROM users WHERE id = 'u1'`); err != nil {
		t.Fatal(err)
	}
	list, _ = c.ListSourceExtractVersions(ctx)
	if list[1].CreatedByName != "deleted user" {
		t.Fatalf("name after delete = %q", list[1].CreatedByName)
	}
}

func TestSourceExtract_StaleAndKeep(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	if _, err := c.AppendSourceExtractVersion(ctx, extract159Version("s", `{}`), 1, 3); !errors.Is(err, ErrExtractStale) {
		t.Fatalf("append at wrong revision = %v, want ErrExtractStale", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := c.AppendSourceExtractVersion(ctx, extract159Version("s", `{}`), i, 3); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.AppendSourceExtractVersion(ctx, extract159Version("s", `{}`), 3, 3); !errors.Is(err, ErrExtractStale) {
		t.Fatalf("stale append = %v", err)
	}
	list, _ := c.ListSourceExtractVersions(ctx)
	if len(list) != 3 || list[0].Revision != 5 || list[2].Revision != 3 {
		t.Fatalf("kept = %+v", list)
	}
	n, err := c.DeleteSourceExtract(ctx, "s")
	if err != nil || n != 3 {
		t.Fatalf("delete = %d, %v", n, err)
	}
	// After a delete the revisions start again.
	if got, err := c.AppendSourceExtractVersion(ctx, extract159Version("s", `{}`), 0, 3); err != nil || got.Revision != 1 {
		t.Fatalf("append after delete = %+v, %v", got, err)
	}
}

func TestSourceExtract_ConcurrentAppendsOneWins(t *testing.T) {
	ctx := context.Background()
	c, _ := auth157Open(t)
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = c.AppendSourceExtractVersion(ctx, extract159Version("s", `{}`), 0, 11)
		}()
	}
	wg.Wait()
	won := 0
	for _, err := range errs {
		switch {
		case err == nil:
			won++
		case !errors.Is(err, ErrExtractStale):
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if won != 1 {
		t.Fatalf("%d appends won, want 1", won)
	}
}

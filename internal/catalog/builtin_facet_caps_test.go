package catalog

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// #155: the builtin_facet_caps migration applies on a fresh catalog and
// on one created before it.
func TestBuiltinFacetCapsMigration_FreshAndUpgraded(t *testing.T) {
	ctx := context.Background()
	fresh, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fresh.Close() })

	path := filepath.Join(t.TempDir(), "catalog.db")
	var before []Migration
	for _, m := range CoreMigrations() {
		if m.Version < 8 {
			before = append(before, m)
		}
	}
	old, err := Open(ctx, path, before)
	if err != nil {
		t.Fatal(err)
	}
	if hasTable(t, old, "builtin_facet_caps") {
		t.Fatal("pre-v8 catalog already has builtin_facet_caps")
	}
	_ = old.Close()
	upgraded, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upgraded.Close() })

	for name, cat := range map[string]*Catalog{"fresh": fresh, "upgraded": upgraded} {
		applied, err := cat.AppliedMigrations(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(applied, coreVersions()) {
			t.Errorf("%s: applied %v, want %v", name, applied, coreVersions())
		}
		if !hasTable(t, cat, "builtin_facet_caps") {
			t.Errorf("%s: builtin_facet_caps missing", name)
		}
	}
}

func TestBuiltinFacetCaps_SetListDelete(t *testing.T) {
	ctx := context.Background()
	cat, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })

	list, err := cat.ListBuiltinFacetCaps(ctx)
	if err != nil || len(list) != 0 {
		t.Fatalf("empty list: %v %v", list, err)
	}
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := cat.SetBuiltinFacetCap(ctx, "level", 25, t0); err != nil {
		t.Fatal(err)
	}
	if err := cat.SetBuiltinFacetCap(ctx, "host", 7, t0); err != nil {
		t.Fatal(err)
	}
	// Upsert replaces the value.
	if err := cat.SetBuiltinFacetCap(ctx, "level", 30, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	list, err = cat.ListBuiltinFacetCaps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Name != "host" || list[0].Cap != 7 || list[1].Name != "level" || list[1].Cap != 30 {
		t.Fatalf("list = %+v", list)
	}
	if !list[1].UpdatedAt.Equal(t0.Add(time.Hour)) {
		t.Errorf("updated_at = %v", list[1].UpdatedAt)
	}

	ok, err := cat.DeleteBuiltinFacetCap(ctx, "level")
	if err != nil || !ok {
		t.Fatalf("delete level: %v %v", ok, err)
	}
	ok, err = cat.DeleteBuiltinFacetCap(ctx, "level")
	if err != nil || ok {
		t.Fatalf("second delete: %v %v", ok, err)
	}
}

func TestBuiltinFacetCaps_CapMustBePositive(t *testing.T) {
	ctx := context.Background()
	cat, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	for _, c := range []int{0, -1} {
		if err := cat.SetBuiltinFacetCap(ctx, "level", c, time.Time{}); err == nil {
			t.Errorf("cap %d stored, want CHECK failure", c)
		}
	}
}

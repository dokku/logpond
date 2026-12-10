package catalog

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func hasTable(t *testing.T, c *Catalog, name string) bool {
	t.Helper()
	var n int
	if err := c.DB().QueryRow(`SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// #79: migration 3 creates facet_sets on a fresh catalog and on one
// created at migration 2, keeping the older rows.
func TestFacetSetsMigration_FreshAndUpgradedCatalogs(t *testing.T) {
	ctx := context.Background()

	fresh, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fresh.Close() })

	path := filepath.Join(t.TempDir(), "catalog.db")
	v2, err := Open(ctx, path, CoreMigrations()[:2])
	if err != nil {
		t.Fatalf("open at v2: %v", err)
	}
	if hasTable(t, v2, "facet_sets") {
		t.Fatal("v2 catalog already has facet_sets")
	}
	// A raw insert: InsertSavedQuery writes created_by, which v7 adds.
	if _, err := v2.DB().ExecContext(ctx, `INSERT INTO saved_queries(id, name, query_json, created_at) VALUES ('sq-1', 'kept', '{}', ?)`, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := v2.Close(); err != nil {
		t.Fatal(err)
	}
	upgraded, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("reopen with core migrations: %v", err)
	}
	t.Cleanup(func() { _ = upgraded.Close() })

	for name, cat := range map[string]*Catalog{"fresh": fresh, "upgraded": upgraded} {
		applied, err := cat.AppliedMigrations(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(applied, coreVersions()) || applied[len(applied)-1] < 3 {
			t.Errorf("%s: applied %v, want %v including 3", name, applied, coreVersions())
		}
		if !hasTable(t, cat, "facet_sets") {
			t.Fatalf("%s: facet_sets missing", name)
		}
		if err := cat.InsertFacetSet(ctx, FacetSet{ID: "fs-1", Name: "Incidents", FacetsJSON: `[]`}); err != nil {
			t.Errorf("%s: insert: %v", name, err)
		}
	}
	sq, err := upgraded.ListSavedQueries(ctx)
	if err != nil || len(sq) != 1 || sq[0].Name != "kept" {
		t.Errorf("upgraded saved queries = %+v, %v; want the v2 row kept", sq, err)
	}
}

func TestFacetSets_CRUD(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	created := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for _, s := range []FacetSet{
		{ID: "fs-2", Name: "incidents", FacetsJSON: `[{"name":"level","expanded":true}]`, CreatedAt: created},
		{ID: "fs-1", Name: "HTTP", FacetsJSON: `[{"name":"service","expanded":false}]`, CreatedAt: created},
	} {
		if err := c.InsertFacetSet(ctx, s); err != nil {
			t.Fatalf("insert %s: %v", s.Name, err)
		}
	}
	if err := c.InsertFacetSet(ctx, FacetSet{ID: "fs-3", Name: "HTTP", FacetsJSON: `[]`}); !errors.Is(err, ErrFacetSetNameTaken) {
		t.Fatalf("duplicate insert: err = %v, want ErrFacetSetNameTaken", err)
	}

	list, err := c.ListFacetSets(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Name != "HTTP" || list[1].Name != "incidents" {
		t.Fatalf("list = %+v, want HTTP then incidents", list)
	}
	if !list[0].CreatedAt.Equal(created) || !list[0].UpdatedAt.Equal(created) {
		t.Errorf("timestamps = %v/%v, want both %v", list[0].CreatedAt, list[0].UpdatedAt, created)
	}

	updated := created.Add(time.Hour)
	if err := c.UpdateFacetSet(ctx, FacetSet{ID: "fs-2", Name: "Incidents", FacetsJSON: `[{"name":"host","expanded":true}]`, UpdatedAt: updated}); err != nil {
		t.Fatalf("update: %v", err)
	}
	got, ok, err := c.GetFacetSet(ctx, "fs-2")
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if got.Name != "Incidents" || got.FacetsJSON != `[{"name":"host","expanded":true}]` || !got.UpdatedAt.Equal(updated) || !got.CreatedAt.Equal(created) {
		t.Errorf("after update = %+v", got)
	}
	if err := c.UpdateFacetSet(ctx, FacetSet{ID: "fs-2", Name: "HTTP", FacetsJSON: `[]`}); !errors.Is(err, ErrFacetSetNameTaken) {
		t.Errorf("rename onto taken name: err = %v", err)
	}
	if err := c.UpdateFacetSet(ctx, FacetSet{ID: "fs-9", Name: "x", FacetsJSON: `[]`}); !errors.Is(err, ErrFacetSetNotFound) {
		t.Errorf("update missing: err = %v", err)
	}
	if _, ok, _ := c.GetFacetSet(ctx, "fs-9"); ok {
		t.Error("get missing: ok = true")
	}

	ok, err = c.DeleteFacetSet(ctx, "fs-2")
	if err != nil || !ok {
		t.Fatalf("delete: ok=%v err=%v", ok, err)
	}
	ok, err = c.DeleteFacetSet(ctx, "fs-2")
	if err != nil || ok {
		t.Fatalf("delete again: ok=%v err=%v, want false", ok, err)
	}
}
